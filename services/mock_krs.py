"""Заглушка КРС — имитация контроллера задач приёма груза (llm/info_krs.md).

Класс FakeKrsClient хранит состояние задач КРС (статус роверов — в их
заглушках, services/mock_rover.py) и обрабатывает команды протокола:
- getStatus — снапшот: список задач (taskInput + taskProgress) и роверы;
- setTask — постановка задачи 1 «Приём груза в АСС»;
- finish — флаг в taskInputPayload команды setTask: снятие выполняемой
  задачи (валидация полей постановки не выполняется, поэтому команда
  остановки не выдаёт аварийного сообщения); задача снимается — состояние
  сбрасывается, и ответ на следующий getStatus содержит "tasks": [].

Имитируется задача 1 для ровера R001: шаги проходят последовательно с
интервалом STEP_INTERVAL_SEC, вариант последовательности выбирается по
полю task_id постановки (llm/info_krs_task1_mod.md):
- вариант 1 (task_id "01" и любой другой): вес и центр масс груза в зоне
  допуска — шаги 0-1-2-3-4-6-7-8-9-14, без ошибок;
- вариант 2 (task_id "02"): ровер не смог поднять груз — шаги
  0-1-2-3-5-13-14, после шага 5 в сокет выдаётся сообщение error;
- вариант 3 (task_id "03"): вес на весах в допуске, но отличается от
  заявленного — шаги как в варианте 1, после шага 8 сообщение error,
  weightedLoad != cargoWeight;
- вариант 4 (task_id "04"): центр масс груза не в норме — шаги
  0-1-2-3-4-6-7-10-11-12-13-14, после шага 10 сообщение error.
Аварии задачи (taskAlarms) и роверов (faults) не имитируются: ошибки
вариантов выдаются только сообщением error в сокет.

Статус роверов хранится в их заглушках (services/mock_rover.py): заглушка
КРС — единственный инициатор задачных полей ровера (navigation, lift,
loaded, state, task_id, taskNum, charge) — при каждом событии задачи она
записывает значения в объекты роверов, поэтому эндпоинты /api/v1/krs и
/api/v1/rovers/{id_rover} видят одинаковое состояние. Команда pause ровера,
исполняющего задачу, замораживает прогресс шагов и расход заряда
(отсчёт интервалов стоит), continue возобновляет с места остановки.

Завершённая (шаг 14) и снятая (команда finish) задача удаляется из
списка, и подписчикам автоматически рассылается снапшот как при команде
getStatus: сразу за пушем финального шага приходит снапшот с
"tasks": [].

Во время выполнения задачи заряд батареи ровера R001 уменьшается на 1%
каждые CHARGE_INTERVAL_SEC; в начале задачи заряд всегда 100%.

При изменении любого поля заглушка кладёт снапшот в очередь каждого
подписчика (соединения) — сервер пушит ответ getStatus клиенту. Экземпляр
живёт в глобальной переменной сервера и переживает переподключения клиента:
состояние задач привязано к заглушке, а не к соединению.
"""

import asyncio

from services.mock_rover import FakeRover

# Интервал перехода по шагам задачи, с
STEP_INTERVAL_SEC = 12.0
# Интервал уменьшения заряда батареи ровера при выполнении задачи, с
CHARGE_INTERVAL_SEC = 20.0

# Номер задачи 1 «Приём груза в АСС» — единственная, исполняемая заглушкой
TASK_NUM_RECEIVE = 1
# Общее количество шагов задачи (шаги 0-14)
TOTAL_STEPS = 15
# Шаг взвешивания: с него результат взвешивания weightedLoad не null
WEIGHT_STEP = 7
# Финальный шаг: задача окончена
FINAL_STEP = 14

# Последовательности шагов задачи 1 по вариантам (llm/info_krs_task1_mod.md)
SEQUENCE_OK: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 8, 9, 14)
SEQUENCE_LIFT_FAIL: tuple[int, ...] = (0, 1, 2, 3, 5, 13, 14)
SEQUENCE_WEIGHT_DIFF: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 8, 9, 14)
SEQUENCE_COM_FAIL: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 10, 11, 12, 13, 14)

# Параметры вариантов задачи 1: выбираются по полю task_id постановки.
# error_step — шаг, после которого в сокет выдаётся сообщение error
# (None — ошибок нет); weighted_differs — отличается ли вес на весах
# от заявленного (вариант 3)
KRS_VARIANTS: dict[str, dict] = {
    # вариант 1: вес и центр масс груза в допуске, ветки ошибок не проходят
    "01": {"sequence": SEQUENCE_OK, "error_step": None, "error_text": None,
           "weighted_differs": False},
    # вариант 2: ровер не смог поднять груз
    "02": {"sequence": SEQUENCE_LIFT_FAIL, "error_step": 5,
           "error_text": "Ровер не смог поднять груз", "weighted_differs": False},
    # вариант 3: вес в допуске, но отличается от заявленного
    "03": {"sequence": SEQUENCE_WEIGHT_DIFF, "error_step": 8,
           "error_text": "Вес груза отличается от заявленного", "weighted_differs": True},
    # вариант 4: центр масс груза не в норме
    "04": {"sequence": SEQUENCE_COM_FAIL, "error_step": 10,
           "error_text": "Центр масс груза не в допустимых пределах", "weighted_differs": False},
}
# Вариант по умолчанию для task_id вне KRS_VARIANTS (например, "uuid-12"):
# поведение как у варианта 1
VARIANT_DEFAULT: dict = KRS_VARIANTS["01"]

# Коэффициент веса на весах для варианта 3: вес в допустимых пределах
# (0-150 кг), но отличается от заявленного (90% заявленного)
WEIGHT_DIFF_FACTOR = 0.9

# Ровер, исполняющий задачу
ROVER_TASK = "R001"

# Период опроса флага паузы (freeze) в циклах ожидания, с
FREEZE_POLL_SEC = 0.2

# navigation ровера: 7 — в АСС, 32 — на ПВХ, 38 — движение ПВХ -> АСС,
# 33 — движение АСС -> ПВХ (llm/info_krs.md)
NAV_ASS = 7

# lift ровера: 0 — опущена, 1 — поднята
LIFT_DOWN = 0
LIFT_UP = 1

# loaded ровера: 0 — пустой, 2 — с полезной нагрузкой
LOADED_EMPTY = 0
LOADED_USEFUL = 2

# Заряд батареи в начале задачи, %
CHARGE_FULL = 100
# Допустимый вес груза в taskInputPayload, кг
CARGO_WEIGHT_MIN = 0.0
CARGO_WEIGHT_MAX = 150.0

# Описание шагов задачи 1 (llm/info_krs.md); шаги 5 и 10-13 — аварийные
# ветки, заглушкой не исполняются
STEP_DESC: dict[int, str] = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера в зону погрузки (ПВХ)",
    2: "Ровер в зоне погрузки. Поиск корзины",
    3: "Корзина найдена. Взятие груза и оценка веса",
    4: "Вес груза в норме. Перемещение ровера с грузом в АСС",
    5: "Вес груза слишком большой. Формирование сообщения об ошибке и передача его в СВП. "
       "Оставление груза на ПВХ. Перемещение ровера без груза в АСС",
    6: "Груз привезён в АСС. Установка груза на весы",
    7: "Взвешивание и проверка развесовки",
    8: "Вес и центр масс груза в допустимых пределах. Помещение груза в ячейку хранения",
    9: "Ровер в АСС. Груз принят",
    10: "Вес или центр масс груза не в допустимых пределах. Формирование сообщения об ошибке "
        "и передача его в СВП. Перемещение груза на площадку временного хранения (ПВХ)",
    11: "Разгрузка на площадку временного хранения (ПВХ)",
    12: "Перемещение ровера в АСС",
    13: "Ровер в АСС. Груз не принят",
    14: "Задача приёма груза в АСС окончена",
}

# Значения полей ровера (navigation, lift, loaded) по шагам задачи 1
# (таблица «Значение полей на разных этапах (шагах) задачи», llm/info_krs.md)
STEP_ROVER: dict[int, tuple[int, int, int]] = {
    0: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    1: (33, LIFT_DOWN, LOADED_EMPTY),
    2: (32, LIFT_DOWN, LOADED_EMPTY),
    3: (32, LIFT_UP, LOADED_USEFUL),
    4: (38, LIFT_UP, LOADED_USEFUL),
    5: (38, LIFT_DOWN, LOADED_EMPTY),
    6: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    7: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    8: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    9: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    10: (33, LIFT_UP, LOADED_USEFUL),
    11: (32, LIFT_UP, LOADED_USEFUL),
    12: (38, LIFT_DOWN, LOADED_EMPTY),
    13: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    14: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
}


class FakeKrsClient:
    """Имитация КРС: задача 1 «Приём груза в АСС», роверы R001/R002, пуши изменений."""

    def __init__(self, rovers: dict[str, FakeRover]) -> None:
        """
        :param rovers: заглушки роверов (services/mock_rover.py) — единое
                       хранилище статуса для эндпоинтов /api/v1/krs и
                       /api/v1/rovers/{id_rover}; заглушка КРС регистрируется
                       у них контроллером (инициатором задачных полей)
        """
        self.task_input: dict | None = None        # taskInputPayload поставленной задачи
        self.variant: dict = VARIANT_DEFAULT       # параметры варианта задачи (по task_id)
        self.current_step: int | None = None       # текущий шаг задачи
        self.weighted_load: float | None = None   # результат взвешивания на весах
        self.finished: bool = True                # задача не выполняется
        self._rovers: dict[str, FakeRover] = rovers  # заглушки роверов (единое состояние)
        self._frozen: bool = False                 # пауза ровера: шаги и заряд заморожены
        self._queues: list[asyncio.Queue] = []    # очереди пушей соединений
        self._steps_task: asyncio.Task | None = None  # фоновая задача перехода по шагам
        self._charge_task: asyncio.Task | None = None  # фоновая задача уменьшения заряда
        for rover in rovers.values():
            rover.set_controller(self)

    # --- подписки на изменения статуса ---
    def subscribe(self) -> asyncio.Queue:
        """Регистрирует очередь соединения для пушей статуса КРС.

        :return: очередь, в которую заглушка кладёт снапшот ответа getStatus
                 при изменении любого поля
        """
        queue: asyncio.Queue = asyncio.Queue()
        self._queues.append(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        """Отменяет пуш статуса в соединение (при отключении клиента)."""
        if queue in self._queues:
            self._queues.remove(queue)

    def _notify(self) -> None:
        """Кладёт снапшот ответа getStatus в очередь каждого подписчика."""
        snapshot = self.status()
        for queue in self._queues:
            queue.put_nowait(snapshot)

    def _notify_error(self, text: str) -> None:
        """Кладёт сообщение об ошибке варианта в очередь каждого подписчика.

        Эндпоинт отправит его клиенту как {"error": text} (в том же формате,
        что и ошибки приёмника команд), не разрывая соединения.

        :param text: текст сообщения об ошибке
        """
        for queue in self._queues:
            queue.put_nowait(("error", text))

    # --- статус КРС ---
    def status(self) -> dict:
        """Снапшот — формат ответа на getStatus (llm/info_krs.md)."""
        return {
            "tasks": [self._task_progress()] if self.task_input is not None else [],
            "rovers": [
                {"id": rover_id, "robotStatus": rover.status()}
                for rover_id, rover in self._rovers.items()
            ],
        }

    def _task_progress(self) -> dict:
        """Элемент массива tasks: taskInput + taskProgress выполняемой/завершённой задачи."""
        step = self.current_step
        _, lift, _ = STEP_ROVER[step]
        task_progress: dict = {
            "currentStep": step,
            "totalSteps": TOTAL_STEPS,
            "stepDesc": STEP_DESC[step],
            "taskAlarms": [],  # аварий по задаче не бывает
            "weightedLoad": self.weighted_load,
            "zones": [{"zone": 0, "status": 0}],
        }
        # lift присутствует только на шагах, где ровер поднял рохлю
        if lift == LIFT_UP:
            task_progress["lift"] = lift
        return {"taskInput": dict(self.task_input), "taskProgress": task_progress}

    def _sync_rover(self) -> None:
        """Синхронизирует статус ровера, исполняющего задачу, с её состоянием.

        navigation/lift/loaded вычисляются по текущему шагу (задачи нет —
        значения по умолчанию: ровер в АСС, рохля опущена, пустой);
        state/task_id/taskNum — по признаку выполнения задачи. Вызывается
        при постановке задачи, переходе шага, завершении и снятии перед
        рассылкой снапшотов: ровер сам пушит изменение своим подписчикам,
        снапшот КРС читает тот же объект (единое состояние роверов).
        """
        rover = self._rovers[ROVER_TASK]
        if self.current_step is not None:
            navigation, lift, loaded = STEP_ROVER[self.current_step]
        else:
            navigation, lift, loaded = NAV_ASS, LIFT_DOWN, LOADED_EMPTY
        busy = not self.finished
        rover.apply_task(
            task_id=self.task_input["task_id"] if busy else None,
            task_num=self.task_input["taskNum"] if busy else 0,
            state="busy" if busy else "idle",
            navigation=navigation, lift=lift, loaded=loaded,
        )

    # --- команда setTask (llm/info_krs.md) ---
    def start_task(self, payload: dict) -> None:
        """Постановка задачи 1 «Приём груза в АСС» для ровера R001.

        Если в payload присутствует истиный флаг finish, это команда
        досрочной остановки: валидация полей постановки не выполняется,
        выполняется stop_task().

        Задача сбрасывается на шаг 0, заряд ровера становится 100% и
        запускаются фоновые циклы перехода по шагам (интервал
        STEP_INTERVAL_SEC) и уменьшения заряда (CHARGE_INTERVAL_SEC).
        Вариант последовательности шагов и ошибка варианта выбираются
        по полю task_id (llm/info_krs_task1_mod.md): "01" и прочие — без
        ошибок, "02" — ровер не смог поднять груз, "03" — вес отличается
        от заявленного, "04" — центр масс не в норме.
        Изменение рассылается подписчикам. Повторная постановка во время
        выполнения задачи отклоняется ошибкой ValueError.

        :param payload: taskInputPayload — task_id, taskNum, basket_id,
                        cargoWeight; либо объект с флагом finish для
                        остановки выполняемой задачи
        :raises ValueError: невалидный payload или задача уже выполняется
        """
        # команда остановки: флаг finish не требует полей постановки задачи
        if isinstance(payload, dict) and payload.get("finish"):
            self.stop_task()
            return
        if not self.finished:
            raise ValueError("Задача уже выполняется, повторная постановка отклоняется")
        self.task_input = self._validate_payload(payload)
        # вариант последовательности шагов выбирается по task_id
        self.variant = KRS_VARIANTS.get(self.task_input["task_id"], VARIANT_DEFAULT)
        self.current_step = self.variant["sequence"][0]
        self.weighted_load = None
        self.finished = False
        self._frozen = False
        # в начале выполнения задачи заряд ровера всегда 100%
        self._rovers[ROVER_TASK].apply_charge(CHARGE_FULL)
        self._sync_rover()
        self._notify()
        self._steps_task = asyncio.create_task(self._run_steps())
        self._charge_task = asyncio.create_task(self._run_charge())

    def _clear_task(self) -> None:
        """Сбрасывает состояние задачи (после завершения или снятия).

        taskInput, текущий шаг и результат взвешивания очищаются, поэтому
        ответ getStatus содержит пустой массив tasks.
        """
        self.task_input = None
        self.current_step = None
        self.weighted_load = None

    def stop_task(self) -> None:
        """Снятие выполняемой задачи (команда finish).

        Отменяет фоновые циклы перехода по шагам и уменьшения заряда и
        сбрасывает состояние задачи (taskInput, текущий шаг, результат
        взвешивания), поэтому ответ на следующий getStatus содержит
        пустой массив tasks, а ровер переходит в idle. Подписчикам
        автоматически рассылается снапшот как при команде getStatus.
        Снятие при отсутствии выполняемой задачи — молчаливый no-op:
        команда остановки никогда не выдаёт аварийного сообщения.
        """
        if self.finished:
            return
        for task in (self._steps_task, self._charge_task):
            if task is not None:
                task.cancel()
        self._steps_task = None
        self._charge_task = None
        self._frozen = False
        self._clear_task()
        self.finished = True
        self._sync_rover()
        self._notify()

    @staticmethod
    def _validate_payload(payload: dict) -> dict:
        """Проверка taskInputPayload задачи 1 (llm/info_krs.md).

        :raises ValueError: отсутствует поле, неверный тип или значение
        """
        if not isinstance(payload, dict):
            raise ValueError("taskInputPayload должен быть объектом")
        try:
            task_id = str(payload["task_id"])
            task_num = int(payload["taskNum"])
            basket_id = str(payload["basket_id"])
            cargo_weight = float(payload["cargoWeight"])
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        if task_num != TASK_NUM_RECEIVE:
            raise ValueError(f"Заглушка выполняет только задачу {TASK_NUM_RECEIVE} (Приём груза в АСС)")
        if not CARGO_WEIGHT_MIN <= cargo_weight <= CARGO_WEIGHT_MAX:
            raise ValueError(
                f"cargoWeight должен быть в диапазоне {CARGO_WEIGHT_MIN}-{CARGO_WEIGHT_MAX} кг")
        return {
            "task_id": task_id,
            "taskNum": task_num,
            "basket_id": basket_id,
            "cargoWeight": cargo_weight,
        }

    # --- фоновые циклы задачи ---
    async def _run_steps(self) -> None:
        """Переход по шагам последовательности варианта с интервалом STEP_INTERVAL_SEC.

        В паузе (freeze — команда pause ровера) отсчёт интервала стоит:
        после снятия паузы переход продолжается с места остановки.
        """
        try:
            for step in self.variant["sequence"][1:]:
                await self._wait_run(STEP_INTERVAL_SEC)
                self._apply_step(step)
        except asyncio.CancelledError:
            pass

    def _apply_step(self, step: int) -> None:
        """Устанавливает шаг задачи и обновляет результат взвешивания.

        На шаге взвешивания WEIGHT_STEP (если он есть в последовательности
        варианта) груз взвешен на весах АСС: weightedLoad равен весу груза
        из taskInputPayload, а для варианта 3 — отличается от заявленного
        (WEIGHT_DIFF_FACTOR от заявленного, в допустимых пределах). Вариант
        2 не проходит взвешивание — weightedLoad остаётся null. Финальный
        шаг помечает задачу оконченной; после пуша финального снапшота
        задача удаляется из списка и подписчикам автоматически рассылается
        снапшот как при команде getStatus ("tasks": []) — то же, что при
        ручном снятии (stop_task). На шаге ошибки варианта вслед за
        снапшотом в сокет выдаётся сообщение error. Изменения рассылаются
        подписчикам.
        """
        self.current_step = step
        if step == WEIGHT_STEP:
            if self.variant["weighted_differs"]:
                self.weighted_load = round(self.task_input["cargoWeight"] * WEIGHT_DIFF_FACTOR, 1)
            else:
                self.weighted_load = self.task_input["cargoWeight"]
        self.finished = step == FINAL_STEP
        self._sync_rover()
        self._notify()
        # выдача сообщения об ошибке варианта в сокет на шаге ошибки
        if self.variant["error_step"] == step:
            self._notify_error(self.variant["error_text"])
        # после пуша финального шага задача удаляется из списка и
        # подписчикам автоматически рассылается снапшот как при команде
        # getStatus ("tasks": []) — то же, что при ручном снятии (stop_task)
        if self.finished:
            self._clear_task()
            self._notify()

    async def _run_charge(self) -> None:
        """Уменьшает заряд батареи ровера R001 на 1% каждые CHARGE_INTERVAL_SEC.

        Заряд уменьшается только до окончания выполнения задачи
        (финального шага 14) и не тикает в паузе (freeze — команда pause
        ровера). Каждое изменение рассылается подписчикам КРС и ровера.
        """
        try:
            while not self.finished:
                await self._wait_run(CHARGE_INTERVAL_SEC)
                if self.finished:
                    break
                rover = self._rovers[ROVER_TASK]
                rover.apply_charge(rover.charge - 1)
                self._notify()
        except asyncio.CancelledError:
            pass

    # --- пауза задачи (команда pause ровера) ---
    def freeze(self, rover_id: str) -> None:
        """Пауза выполнения задачи (команда pause ровера).

        Прогресс шагов и расход заряда замораживаются: отсчёт интервалов
        стоит, пока ровер не снят с паузы командой continue (состояние
        задачи и текущий шаг не меняются). Действует только для ровера,
        исполняющего задачу, и только пока задача выполняется. Изменение
        рассылается подписчикам КРС (ready/faults ровера уже обновлены
        заглушкой ровера).

        :param rover_id: id ровера, приславшего команду pause
        """
        if self._frozen or rover_id != ROVER_TASK or self.finished:
            return
        self._frozen = True
        self._notify()

    def unfreeze(self, rover_id: str) -> None:
        """Снятие паузы выполнения задачи (команда continue ровера).

        Отсчёт интервалов шагов и заряда возобновляется с места остановки.

        :param rover_id: id ровера, приславшего команду continue
        """
        if not self._frozen or rover_id != ROVER_TASK:
            return
        self._frozen = False
        self._notify()

    async def _wait_run(self, seconds: float) -> None:
        """Выжидает интервал с учётом паузы (freeze).

        Время, проведённое в паузе, в отсчёт интервала не засчитывается:
        после снятия паузы интервал продолжается с места остановки.

        :param seconds: длительность интервала, с
        """
        waited = 0.0
        while waited < seconds:
            if self._frozen:
                await asyncio.sleep(FREEZE_POLL_SEC)
                continue
            chunk = min(FREEZE_POLL_SEC, seconds - waited)
            await asyncio.sleep(chunk)
            waited += chunk