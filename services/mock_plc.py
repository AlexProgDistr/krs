"""Заглушка контроллера ПЛК — имитация OPCUA-подключения.

Классы повторяют интерфейс asyncua, используемый в probe.py:
- FakeClient.get_node() / create_subscription() / write_values()
- FakeSubscription.subscribe_data_change() / delete()
- FakeNode.nodeid
"""

import asyncio
from typing import Any

from asyncua import ua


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
    """Имитация asyncua.Client: хранилище тегов + реакция на команды управления воротами."""

    def __init__(self, url: str = "") -> None:
        self.url = url
        self._values: dict[str, Any] = {}   # nodeid -> значение тега
        self._dirty: set[str] = set()       # изменённые с последнего уведомления теги
        self._subscriptions: list[FakeSubscription] = []

    # --- контекстный менеджер ---
    async def __aenter__(self) -> "FakeClient":
        """Имитация успешного подключения к ПЛК."""
        print(f"[Заглушка] имитация подключения к {self.url}")
        return self

    async def __aexit__(self, *exc: Any) -> None:
        """Имитация отключения: удаляет все подписки."""
        for sub in self._subscriptions:
            await sub.delete()

    # --- API, используемое probe.py ---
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
        """Имитация записи: обновляет хранилище тегов и запускает реакцию ворот."""
        gate_num: int | None = None
        command: int | None = None
        for node, value in zip(nodes, values):
            value = self._unwrap(value)
            self._values[node.nodeid] = value
            self._dirty.add(node.nodeid)
            if node.nodeid.endswith(("iGateCmdID", "iGateModeID")):
                gate_num = int(value)
            elif node.nodeid.endswith(("icmdGate", "icmdModeGate")):
                command = int(value)
            elif node.nodeid.endswith("icmdGate"):
                command = int(value)
        if gate_num is not None and command is not None:
            asyncio.create_task(self._simulate_gate(gate_num, command))

    # --- внутренние методы ---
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
        """Стартовое значение тега: температура 20.0, остальное 0."""
        if "Temp" in nodeid:
            return 20.0
        return 0

    async def _simulate_gate(self, gate_num: int, command: int) -> None:
        """Имитирует срабатывание ворот: статус 'в движении', затем итоговый статус.

        :param gate_num: номер ворот
        :param command:  код команды управления воротами
        """
        from settings import BASE_NODE_ID
        status_id = f"{BASE_NODE_ID}iStatusGate{gate_num}"
        self._values[status_id] = 1  # "в движении"
        self._dirty.add(status_id)
        await asyncio.sleep(2.0)
        self._values[status_id] = command  # итоговый статус = код команды
        self._dirty.add(status_id)
