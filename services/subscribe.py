"""Подписки на изменение тегов ПЛК"""

import asyncio
from asyncua.common.subscription import DataChangeNotif
from asyncua import Node


class BaseSubscriber:
    """Базовый клас подписки.
       Принимает уведомления об изменении тегов состояния  и кладёт их в очередь.
    """

    def __init__(self, queue: asyncio.Queue, names_by_nodeid: dict):
        """
        :param queue:           очередь отправки тегов в Websocket
        :param names_by_nodeid: ноды для записи в ПЛК
        """
        self.queue = queue
        self.names_by_nodeid = names_by_nodeid

    def datachange_notification(self, node: Node, value, data: DataChangeNotif):
        name = self.names_by_nodeid[node.nodeid]
        self.queue.put_nowait((name, value))


class GateSubsriber(BaseSubscriber):
    """Принимает уведомления об изменении тегов состояния ворот и кладёт их в очередь."""

    def __init__(self, queue: asyncio.Queue, names_by_nodeid: dict):
        super().__init__(queue, names_by_nodeid)


class LightSubsriber(BaseSubscriber):
    """Принимает уведомления об изменении тегов состояния освещения и кладёт их в очередь."""

    def __init__(self, queue: asyncio.Queue, names_by_nodeid: dict):
        super().__init__(queue, names_by_nodeid)


class ClimateSubsriber(BaseSubscriber):
    """Принимает уведомления об изменении тегов состояния микроклимата и кладёт их в очередь."""

    def __init__(self, queue: asyncio.Queue, names_by_nodeid: dict):
        super().__init__(queue, names_by_nodeid)


class TagsSubsriber(BaseSubscriber):
    """Принимает уведомления об изменении тегов не участвующих в управлении и кладёт их в очередь."""

    def __init__(self, queue: asyncio.Queue, names_by_nodeid: dict):
        super().__init__(queue, names_by_nodeid)