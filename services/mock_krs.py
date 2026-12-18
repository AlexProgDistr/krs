"""Заглушка КРС — имитация контроллера задач приёма груза (llm/info_krs.md).

Класс FakeKrsClient хранит состояние задач КРС и роверов и обрабатывает
команды протокола:
- getStatus — снапшот: список задач (taskInput + taskProgress) и роверы;
- setTask — постановка задачи 1 «Приём груза в АСС».

Имитируется задача 1 для ровера R001 с весом и центром масс груза в зоне
допуска: шаги проходят последовательно 0-1-2-3-4-6-7-8-9-14 с интервалом
STEP_INTERVAL_SEC; аварийные ветки (шаги 5 и 10-13) не выполняются,
поэтому аварий задачи (taskAlarms) и роверов (faults) не бывает.

Во время выполнения задачи заряд батареи ровера R001 уменьшается на 1%
каждые CHARGE_INTERVAL_SEC; в начале задачи заряд всегда 100%.

При изменении любого поля заглушка кладёт снапшот в очередь каждого
подписчика (соединения) — сервер пушит ответ getStatus клиенту. Экземпляр
живёт в глобальной переменной сервера и переживает переподключения клиента:
состояние задач привязано к заглушке, а не к соединению.
"""

import asyncio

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

# Последовательность шагов задачи 1 при весе и центре масс груза в допуске
# (ровер R001): ветки ошибок 5 и 10-13 не проходят
TASK_SEQUENCE: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 8, 9, 14)

# Ровер, исполняющий задачу, и все роверы в ответе getStatus
ROVER_TASK = "R001"
ROVERS_ALL: tuple[str, ...] = ("R001", "R002")

# navigation ровера: 7 — в АСС, 32 — на ПВХ, 38 — движение ПВХ -> АСС,
# 39 — движение АСС -> ПВХ (llm/info_krs.md)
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
    1: (39, LIFT_DOWN, LOADED_EMPTY),
    2: (32, LIFT_DOWN, LOADED_EMPTY),
    3: (32, LIFT_UP, LOADED_USEFUL),
    4: (38, LIFT_UP, LOADED_USEFUL),
    5: (38, LIFT_DOWN, LOADED_EMPTY),
    6: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    7: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    8: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    9: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    10: (39, LIFT_UP, LOADED_USEFUL),
    11: (32, LIFT_UP, LOADED_USEFUL),
    12: (38, LIFT_DOWN, LOADED_EMPTY),
    13: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    14: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
}


class FakeKrsClient:
    """Имитация КРС: задача 1 «Приём груза в АСС», роверы R001/R002, пуши изменений."""

    def __init__(self) -> None:
        self.task_input: dict | None = None        # taskInputPayload поставленной задачи
        self.current_step: int | None = None       # текущий шаг задачи
        self.weighted_load: float | None = None   # результат взвешивания на весах
        self.finished: bool = True                # задача не выполняется
        self.charge: dict[str, int] = {rover_id: CHARGE_FULL for rover_id in ROVERS_ALL}
        self._queues: list[asyncio.Queue] = []    # очереди пушей соединений
        self._steps_task: asyncio.Task | None = None  # фоновая задача перехода по шагам
        self._charge_task: asyncio.Task | None = None  # фоновая задача уменьшения заряда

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

    # --- статус КРС ---
    def status(self) -> dict:
        """Снапшот — формат ответа на getStatus (llm/info_krs.md)."""
        return {
            "tasks": [self._task_progress()] if self.task_input is not None else [],
            "rovers": [
                {"id": rover_id, "robotStatus": self._rover_status(rover_id)}
                for rover_id in ROVERS_ALL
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

    def _rover_status(self, rover_id: str) -> dict:
        """robotStatus ровера (llm/info_krs.md): аварии не имитируются."""
        busy = rover_id == ROVER_TASK and not self.finished
        if rover_id == ROVER_TASK and self.current_step is not None:
            navigation, lift, loaded = STEP_ROVER[self.current_step]
        else:
            navigation, lift, loaded = NAV_ASS, LIFT_DOWN, LOADED_EMPTY
        return {
            "charge": self.charge[rover_id],
            "ready": True,
            "faults": [],
            "navigation": navigation,
            "loaded": loaded,
            "lift": lift,
            "state": "busy" if busy else "idle",
            "task_id": self.task_input["task_id"] if busy else None,
            "taskNum": self.task_input["taskNum"] if busy else 0,
        }

    # --- команда setTask (llm/info_krs.md) ---
    def start_task(self, payload: dict) -> None:
        """Постановка задачи 1 «Приём груза в АСС» для ровера R001.

        Задача сбрасывается на шаг 0, заряд ровера становится 100% и
        запускаются фоновые циклы перехода по шагам (интервал
        STEP_INTERVAL_SEC) и уменьшения заряда (CHARGE_INTERVAL_SEC).
        Изменение рассылается подписчикам. Повторная постановка во время
        выполнения задачи отклоняется ошибкой ValueError.

        :param payload: taskInputPayload — task_id, taskNum, basket_id, cargoWeight
        :raises ValueError: невалидный payload или задача уже выполняется
        """
        if not self.finished:
            raise ValueError("Задача уже выполняется, повторная постановка отклоняется")
        self.task_input = self._validate_payload(payload)
        self.current_step = TASK_SEQUENCE[0]
        self.weighted_load = None
        self.finished = False
        # в начале выполнения задачи заряд ровера всегда 100%
        self.charge[ROVER_TASK] = CHARGE_FULL
        self._notify()
        self._steps_task = asyncio.create_task(self._run_steps())
        self._charge_task = asyncio.create_task(self._run_charge())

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
        """Переход по шагам последовательности TASK_SEQUENCE с интервалом STEP_INTERVAL_SEC."""
        try:
            for step in TASK_SEQUENCE[1:]:
                await asyncio.sleep(STEP_INTERVAL_SEC)
                self._apply_step(step)
        except asyncio.CancelledError:
            pass

    def _apply_step(self, step: int) -> None:
        """Устанавливает шаг задачи и обновляет результат взвешивания.

        Начиная со шага WEIGHT_STEP груз взвешен на весах АСС: weightedLoad
        равен весу груза из taskInputPayload (вес и центр масс в допуске).
        Финальный шаг помечает задачу оконченной. Изменения рассылаются
        подписчикам.
        """
        self.current_step = step
        if step >= WEIGHT_STEP:
            self.weighted_load = self.task_input["cargoWeight"]
        self.finished = step == FINAL_STEP
        self._notify()

    async def _run_charge(self) -> None:
        """Уменьшает заряд батареи ровера R001 на 1% каждые CHARGE_INTERVAL_SEC.

        Заряд уменьшается только до окончания выполнения задачи
        (финального шага 14); у не задействованного ровера R002 заряд
        не меняется. Каждое изменение рассылается подписчикам.
        """
        try:
            while not self.finished:
                await asyncio.sleep(CHARGE_INTERVAL_SEC)
                if self.finished:
                    break
                self.charge[ROVER_TASK] -= 1
                self._notify()
        except asyncio.CancelledError:
            pass