"""Заглушка контроллера ПЛК — имитация OPCUA-подключения.

Классы повторяют интерфейс asyncua, используемый в probe_for_server_v2.py:
- FakeClient.get_node() / create_subscription() / write_values()
- FakeSubscription.subscribe_data_change() / delete()
- FakeNode.nodeid

Поведение имитируется по протоколу рольставен МХЗ (llm/info.md):
- команда cmdGate: 0 — нет команды/остановить, 1 — открыть, 2 — закрыть;
- команда cmdMode: 0 — автоматическое управление, 1 — ручное от СВП
  (движение не запускает; режим отражается битом 8 статуса);
- номер рольставни 0 — команда адресована всем рольставням;
- статус рольставни — битовая маска:
    бит 0 (1) — концевик-закрытия (1 — закрыта),
    бит 1 (2) — концевик-открытия (1 — открыта),
    бит 2 (4) — привод закрытия (1 — закрывается),
    бит 3 (8) — привод открытия (1 — открывается);
    бит 8 (256) — режим управления: 1 — автоматическое, 0 — ручное от СВП;
  биты 4-6 (неисправности, блокировка) заглушкой не имитируются.
"""

import asyncio
from typing import Any

from asyncua import ua

from settings import BASE_NODE_ID

# Коды команды cmdGate (llm/info.md)
CMD_GATE_STOP = 0   # нет команды / остановить
CMD_GATE_OPEN = 1   # команда на открытие
CMD_GATE_CLOSE = 2  # команда на закрытие

# Коды команды cmdMode (llm/info.md)
MODE_GATE_AUTO = 0    # автоматическое управление
MODE_GATE_MANUAL = 1  # ручное управление по командам от СВП

# Номер рольставни «для всех» и перечень рольставней МХЗ
GATE_ALL = 0
ALL_GATES = (1, 2, 3)

# Биты статуса рольставни (llm/info.md)
BIT_CLOSED = 0b00000001  # бит 0: концевик-закрытия (1 — закрыта)
BIT_OPENED = 0b00000010  # бит 1: концевик-открытия (1 — открыта)
BIT_CLOSING = 0b00000100  # бит 2: привод закрытия (1 — закрывается)
BIT_OPENING = 0b00001000  # бит 3: привод открытия (1 — открывается)
BIT_AUTO = 0b100000000    # бит 8: режим управления (1 — авто, 0 — ручное от СВП)

# Время движения рольставни от концевика до концевика, с
GATE_TRAVEL_TIME = 10.0


class FakeNode:
    """Имитация asyncua.Node — хранит только идентификатор ноды."""

    def __init__(self, nodeid: str) -> None:
        self.nodeid = nodeid


class FakeSubscription:
    """Имитация подписки asyncua: периодически уведомляет handler об изменённых тегах."""

    def __init__(self, client: "FakeClient", period: int, handler: Any) -> None:
        """
        :param client:  объект FakeClient — хранилище значений тегов
        :param period:  период уведомлений, мс
        :param handler: объект обработчика с методом datachange_notification()
        """
        self._client = client
        self._period = period / 1000
        self._handler = handler
        self._nodes: list[FakeNode] = []
        self._task: asyncio.Task | None = None

    async def subscribe_data_change(self, nodes: list[FakeNode]) -> None:
        """Регистрирует ноды, отправляет стартовые значения и запускает цикл уведомлений."""
        self._nodes = list(nodes)
        # стартовые значения уходят сразу
        for node in self._nodes:
            self._handler.datachange_notification(node, self._client.read(node.nodeid), None)
        self._task = asyncio.create_task(self._loop())

    async def _loop(self) -> None:
        """Каждый период проверяет изменённые теги и уведомляет handler."""
        while True:
            await asyncio.sleep(self._period)
            for node in self._nodes:
                if self._client.is_dirty(node.nodeid):
                    self._handler.datachange_notification(
                        node, self._client.read(node.nodeid), None)

    async def delete(self) -> None:
        """Остановка цикла уведомлений."""
        if self._task is not None:
            self._task.cancel()


class FakeClient:
    """Имитация asyncua.Client: хранилище тегов + реакция на команды управления рольставнями."""

    def __init__(self, url: str = "") -> None:
        self.url = url
        self._values: dict[str, Any] = {}    # nodeid -> значение тега
        self._dirty: set[str] = set()        # изменённые с последнего уведомления теги
        self._subscriptions: list[FakeSubscription] = []
        self._gate_tasks: dict[int, asyncio.Task] = {}  # номер рольставни -> задача движения
        self._gate_modes: dict[int, int] = {}           # номер рольставни -> режим управления

    # --- контекстный менеджер ---
    async def __aenter__(self) -> "FakeClient":
        """Имитация успешного подключения к ПЛК."""
        print(f"[Заглушка] имитация подключения к {self.url}")
        return self

    async def __aexit__(self, *exc: Any) -> None:
        """Имитация отключения: останавливает подписки и незавершённое движение рольставен."""
        for sub in self._subscriptions:
            await sub.delete()
        for task in self._gate_tasks.values():
            task.cancel()

    # --- API, используемое сервером ---
    def get_node(self, nodeid: str) -> FakeNode:
        """Возвращает ноду, при первом обращении создаёт значение по умолчанию."""
        if nodeid not in self._values:
            self._values[nodeid] = self._default(nodeid)
            self._dirty.add(nodeid)
        return FakeNode(nodeid)

    async def create_subscription(self, period: int, handler: Any) -> FakeSubscription:
        """Создаёт объект подписки-имитации."""
        sub = FakeSubscription(self, period, handler)
        self._subscriptions.append(sub)
        return sub

    async def write_values(self, nodes: list[FakeNode], values: list) -> None:
        """Имитация записи: обновляет хранилище тегов и обрабатывает команды.

        Пара тегов команды приходит одной записью (см. utils/write_tag.py):
        - cmdGate: iGateCmdID (номер рольставни) + icmdGate (код команды);
        - cmdMode: iGateModeID (номер рольставни) + icmdModeGate (код режима).
        """
        gate_num: int | None = None
        command: int | None = None
        mode_num: int | None = None
        mode: int | None = None

        for node, value in zip(nodes, values):
            value = self._unwrap(value)
            self._values[node.nodeid] = value
            self._dirty.add(node.nodeid)
            if node.nodeid.endswith("iGateCmdID"):
                gate_num = int(value)
            elif node.nodeid.endswith("icmdGate"):
                command = int(value)
            elif node.nodeid.endswith("iGateModeID"):
                mode_num = int(value)
            elif node.nodeid.endswith("icmdModeGate"):
                mode = int(value)

        if gate_num is not None and command is not None:
            self._handle_gate_command(gate_num, command)
        if mode_num is not None and mode is not None:
            self._handle_mode_command(mode_num, mode)

    # --- доступ к значениям тегов ---
    @staticmethod
    def _unwrap(value: Any) -> Any:
        """Извлекает значение из ua.DataValue, если значение упаковано."""
        if isinstance(value, ua.DataValue):
            return value.Value.Value
        return value

    def read(self, nodeid: str) -> Any:
        """Возвращает значение тега и сбрасывает признак изменения."""
        self._dirty.discard(nodeid)
        return self._values.get(nodeid)

    def is_dirty(self, nodeid: str) -> bool:
        """Проверяет, изменён ли тег с момента последнего уведомления."""
        return nodeid in self._dirty

    @staticmethod
    def _default(nodeid: str) -> Any:
        """Стартовое значение тега: температура 20.0, статус рольставни — «закрыта», остальное 0."""
        if "Temp" in nodeid:
            return 20.0
        if "iStatusGate" in nodeid:
            return BIT_CLOSED
        return 0

    # --- обработка команд по протоколу МХЗ ---
    def _handle_gate_command(self, gate_num: int, command: int) -> None:
        """Обрабатывает команду cmdGate: gate_num == 0 — для всех рольставней сразу."""
        for gate in self._target_gates(gate_num):
            self._move_gate(gate, command)

    def _handle_mode_command(self, gate_num: int, mode: int) -> None:
        """Обрабатывает команду cmdMode — задаёт режим управления рольставнями.

        Движение не запускается. Режим отражается битом 8 статуса
        (1 — автоматическое управление, 0 — ручное от СВП):
        cmdMode 0 (автоматическое) устанавливает бит 8,
        cmdMode 1 (ручное) — сбрасывает.
        """
        for gate in self._target_gates(gate_num):
            self._gate_modes[gate] = mode
            status = self._get_gate_status(gate)
            if mode == MODE_GATE_MANUAL:
                new_status = status & ~BIT_AUTO
            else:
                new_status = status | BIT_AUTO
            # обновляем только при изменении, чтобы не слать пустые уведомления
            if new_status != status:
                self._set_gate_status(gate, new_status)

    @staticmethod
    def _target_gates(gate_num: int) -> tuple[int, ...]:
        """Список рольставней, к которым адресована команда (0 — ко всем)."""
        return ALL_GATES if gate_num == GATE_ALL else (gate_num,)

    def _gate_status_id(self, gate: int) -> str:
        """nodeid тега статуса рольставни с заданным номером."""
        return f"{BASE_NODE_ID}iStatusGate{gate}"

    def _get_gate_status(self, gate: int) -> int:
        """Текущий статус рольставни (тег создаётся при первом обращении)."""
        status_id = self._gate_status_id(gate)
        if status_id not in self._values:
            self._values[status_id] = self._default(status_id)
        return int(self._values[status_id])

    def _set_gate_status(self, gate: int, status: int) -> None:
        """Записывает новый статус рольставни и помечает тег изменённым."""
        status_id = self._gate_status_id(gate)
        self._values[status_id] = status
        self._dirty.add(status_id)

    def _move_gate(self, gate: int, command: int) -> None:
        """Изменяет состояние одной рольставни по команде cmdGate.

        :param gate:    номер рольставни (1-3)
        :param command: CMD_GATE_STOP / CMD_GATE_OPEN / CMD_GATE_CLOSE
        """
        status = self._get_gate_status(gate)

        # команда ничего не меняет, если рольставня уже в целевом состоянии
        # или уже движется туда же
        if command == CMD_GATE_OPEN and status & (BIT_OPENED | BIT_OPENING):
            return
        if command == CMD_GATE_CLOSE and status & (BIT_CLOSED | BIT_CLOSING):
            return

        # новая команда прерывает текущее движение (останов или реверс)
        task = self._gate_tasks.get(gate)
        if task is not None and not task.done():
            task.cancel()

        if command == CMD_GATE_STOP:
            # стоп: снимаются биты приводов, концевики остаются как есть
            # (если рольставня между положениями — оба концевика сброшены)
            self._set_gate_status(gate, status & ~(BIT_CLOSING | BIT_OPENING))
            return

        moving_bit = BIT_OPENING if command == CMD_GATE_OPEN else BIT_CLOSING
        final_bit = BIT_OPENED if command == CMD_GATE_OPEN else BIT_CLOSED
        # начало движения: концевики снимаются, активен бит привода
        self._set_gate_status(gate, moving_bit)
        self._gate_tasks[gate] = asyncio.create_task(self._finish_gate(gate, final_bit))

    async def _finish_gate(self, gate: int, final_bit: int) -> None:
        """Завершает движение рольставни: срабатывает концевик, привод выключается."""
        await asyncio.sleep(GATE_TRAVEL_TIME)
        self._set_gate_status(gate, final_bit)
