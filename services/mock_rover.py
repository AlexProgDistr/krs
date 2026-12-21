"""Заглушка ровера — имитация websocket-протокола ровера (llm/info_rover.md).

Класс FakeRover хранит состояние одного ровера и обрабатывает команды
протокола:
- getStatus — снапшот статуса ровера: charge, ready, faults, navigation,
  loaded, lift, state, task_id, taskNum;
- pause — экстренный останов/пауза без снятия задачи: ready = False,
  в faults появляется код 1 («Экстренный останов»); ровер, исполняющий
  задачу КРС, замораживает её прогресс (переходы шагов и расход заряда
  стоят) до команды continue;
- continue — снятие с паузы: ready = True, faults = [], прогресс задачи
  возобновляется с места остановки.

Задачные поля статуса (navigation, lift, loaded, state, task_id, taskNum,
charge) ровер хранит, но сам не меняет: единственный их инициатор —
заглушка КРС (services/mock_krs.py, методы apply_task/apply_charge),
поэтому состояние роверов одинаково в эндпоинтах /api/v1/krs и
/api/v1/rovers/{id_rover}.

При изменении любого поля заглушка сама кладёт снапшот в очередь каждого
подписчика (соединения) — сервер пушит статус клиенту, как подписки тегов
ПЛК в остальных эндпоинтах. Команды, не меняющие состояние (повторный
pause), пуша не вызывают. Экземпляр FakeRover создаётся при старте
приложения, живёт в реестре ROVERS сервера и переживает переподключения
клиента: состояние ровера привязано к его идентификатору в пути, а не к
соединению.
"""

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Только для аннотаций: импорта на этапе выполнения нет, цикла
    # импортов services.mock_krs -> services.mock_rover не возникает
    from services.mock_krs import FakeKrsClient

# Коды неисправностей ровера (llm/info_rover.md)
FAULT_EMERGENCY_STOP = 1  # «Экстренный останов» — выставляется командой pause

# Значения полей статуса по умолчанию (llm/info_rover.md, llm/info_krs.md)
CHARGE_DEFAULT = 100       # заряд батареи, %
NAVIGATION_DEFAULT = 7     # местонахождение ровера: 7 — ровер в АСС (idle)
LOADED_DEFAULT = 0         # нагруженность: 0 — пустой
LIFT_DEFAULT = 0           # рохля: 0 — опущена
STATE_DEFAULT = "idle"     # статус состояния: idle — в ожидании задачи
TASK_ID_DEFAULT = None     # задача не задействована (null в ответе)
TASK_NUM_DEFAULT = 0       # 0 — задача не выполняется


class FakeRover:
    """Имитация состояния ровера: статус, команды pause/continue, пуши изменений."""

    def __init__(self, rover_id: str) -> None:
        """
        :param rover_id: идентификатор ровера из пути websocket-эндпоинта
        """
        self.rover_id = rover_id
        self.charge: int = CHARGE_DEFAULT           # заряд батареи, 0-100 %
        self.ready: bool = True                     # флаг исправности
        self.faults: list[int] = []                 # коды неисправностей (1-4)
        self.navigation: int = NAVIGATION_DEFAULT    # местонахождение, 1-38
        self.loaded: int = LOADED_DEFAULT            # нагруженность: 0/1/2
        self.lift: int = LIFT_DEFAULT                # рохля: 0 — опущена, 1 — поднята
        self.state: str = STATE_DEFAULT             # busy — занят, idle — ожидание
        self.task_id: str | None = TASK_ID_DEFAULT   # id текущей задачи
        self.task_num: int = TASK_NUM_DEFAULT        # номер текущей задачи
        self._queues: list[asyncio.Queue] = []      # очереди пушей соединений
        self._controller: "FakeKrsClient | None" = None  # заглушка КРС (инициатор задач)

    # --- связь с заглушкой КРС ---
    def set_controller(self, controller: "FakeKrsClient") -> None:
        """Регистрирует заглушку КРС — инициатора задачных полей ровера.

        Через контроллер проходят команды pause/continue: ровер, исполняющий
        задачу КРС, замораживает/возобновляет её прогресс.

        :param controller: заглушка КРС (services/mock_krs.py)
        """
        self._controller = controller

    # --- подписки на изменения статуса ---
    def subscribe(self) -> asyncio.Queue:
        """Регистрирует очередь соединения для пушей статуса ровера.

        :return: очередь, в которую заглушка кладёт снапшот статуса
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
        """Кладёт снапшот статуса в очередь каждого подписчика."""
        snapshot = self.status()
        for queue in self._queues:
            queue.put_nowait(snapshot)

    # --- статус ровера ---
    def status(self) -> dict:
        """Снапшот статуса ровера — формат ответа на getStatus (llm/info_rover.md)."""
        return {
            "charge": self.charge,
            "ready": self.ready,
            "faults": list(self.faults),
            "navigation": self.navigation,
            "loaded": self.loaded,
            "lift": self.lift,
            "state": self.state,
            "task_id": self.task_id,
            "taskNum": self.task_num,
        }

    # --- обновление задачных полей (вызывается заглушкой КРС) ---
    def apply_task(self, task_id: str | None, task_num: int, state: str,
                   navigation: int, lift: int, loaded: int) -> None:
        """Обновляет задачные поля статуса ровера (вызывается заглушкой КРС).

        Единственный инициатор задачных полей (navigation, lift, loaded,
        state, task_id, taskNum) — заглушка КРС: значения вычисляются ею по
        текущему шагу задачи. Пуш подписчикам — только при фактическом
        изменении хотя бы одного поля.

        :param task_id: id выполняемой задачи (None — задача не выполняется)
        :param task_num: номер выполняемой задачи (0 — не выполняется)
        :param state: состояние ровера ("busy"/"idle")
        :param navigation: местонахождение или направление движения ровера
        :param lift: состояние рохли: 0 — опущена, 1 — поднята
        :param loaded: нагруженность: 0 — пустой, 2 — с полезной нагрузкой
        """
        fields = {
            "task_id": task_id,
            "task_num": task_num,
            "state": state,
            "navigation": navigation,
            "lift": lift,
            "loaded": loaded,
        }
        changed = [key for key, value in fields.items() if getattr(self, key) != value]
        if not changed:
            return
        for key, value in fields.items():
            setattr(self, key, value)
        self._notify()

    def apply_charge(self, charge: int) -> None:
        """Обновляет заряд батареи ровера (вызывается заглушкой КРС).

        Пуш подписчикам — только при фактическом изменении.

        :param charge: новый заряд батареи, %
        """
        if self.charge == charge:
            return
        self.charge = charge
        self._notify()

    # --- команды протокола (llm/info_rover.md) ---
    def pause(self) -> None:
        """Экстренный останов/пауза ровера без снятия задачи.

        По протоколу ready становится False, в faults добавляется код 1
        («Экстренный останов»); задача (task_id, taskNum) и state не меняются.
        Ровер, исполняющий задачу КРС, замораживает её прогресс: переходы
        по шагам и расход заряда приостановлены до команды continue.
        Изменение рассылается подписчикам. Повторный pause состояния не
        меняет и пуша не вызывает.
        """
        if not self.ready and FAULT_EMERGENCY_STOP in self.faults:
            return
        self.ready = False
        if FAULT_EMERGENCY_STOP not in self.faults:
            self.faults.append(FAULT_EMERGENCY_STOP)
        self._notify()
        if self._controller is not None:
            self._controller.freeze(self.rover_id)

    def resume(self) -> None:
        """Снятие ровера с паузы: ready = True, faults = [].

        Прогресс задачи КРС (если ровер её исполняет) возобновляется с места
        остановки. Изменение рассылается подписчикам. Повторный continue
        состояния не меняет и пуша не вызывает.
        """
        if self.ready and not self.faults:
            return
        self.ready = True
        self.faults = []
        self._notify()
        if self._controller is not None:
            self._controller.unfreeze(self.rover_id)
