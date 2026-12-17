"""Заглушка ровера — имитация websocket-протокола ровера (llm/info_rover.md).

Класс FakeRover хранит состояние одного ровера и обрабатывает команды
протокола:
- getStatus — снапшот статуса ровера: charge, ready, faults, navigation,
  loaded, lift, state, task_id, taskNum;
- pause — экстренный останов/пауза без снятия задачи: ready = False,
  в faults появляется код 1 («Экстренный останов»);
- continue — снятие с паузы: ready = True, faults = [].

При изменении любого поля статуса заглушка сама кладёт снапшот в очередь
каждого подписчика (соединения) — сервер пушит статус клиенту, как
подписки тегов ПЛК в остальных эндпоинтах. Команды, не меняющие
состояние (повторный pause), пуша не вызывают. Экземпляр FakeRover живёт
в реестре ROVERS сервера и переживает переподключения клиента: состояние
ровера привязано к его идентификатору в пути, а не к соединению.
"""

import asyncio

# Коды неисправностей ровера (llm/info_rover.md)
FAULT_EMERGENCY_STOP = 1  # «Экстренный останов» — выставляется командой pause

# Значения полей статуса по умолчанию (llm/info_rover.md)
CHARGE_DEFAULT = 100      # заряд батареи, %
NAVIGATION_DEFAULT = 1    # местонахождение ровера (диапазон 1-38)
LOADED_DEFAULT = 0        # нагруженность: 0 — пустой
LIFT_DEFAULT = 0          # рохля: 0 — опущена
STATE_DEFAULT = "idle"    # статус состояния: idle — в ожидании задачи
TASK_ID_DEFAULT = ""      # задача не задействована
TASK_NUM_DEFAULT = 0      # 0 — задача не выполняется


class FakeRover:
    """Имитация состояния ровера: статус, команды pause/continue, пуши изменений."""

    def __init__(self, rover_id: str) -> None:
        """
        :param rover_id: идентификатор ровера из пути websocket-эндпоинта
        """
        self.rover_id = rover_id
        self.charge: int = CHARGE_DEFAULT          # заряд батареи, 0-100 %
        self.ready: bool = True                    # флаг исправности
        self.faults: list[int] = []                # коды неисправностей (1-4)
        self.navigation: int = NAVIGATION_DEFAULT  # местонахождение, 1-38
        self.loaded: int = LOADED_DEFAULT           # нагруженность: 0/1/2
        self.lift: int = LIFT_DEFAULT              # рохля: 0 — опущена, 1 — поднята
        self.state: str = STATE_DEFAULT            # busy — занят, idle — ожидание
        self.task_id: str = TASK_ID_DEFAULT        # id текущей задачи
        self.task_num: int = TASK_NUM_DEFAULT      # номер текущей задачи
        self._queues: list[asyncio.Queue] = []     # очереди пушей соединений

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

    # --- команды протокола (llm/info_rover.md) ---
    def pause(self) -> None:
        """Экстренный останов/пауза ровера без снятия задачи.

        По протоколу ready становится False, в faults добавляется код 1
        («Экстренный останов»); задача (task_id, taskNum) и state не меняются.
        Изменение рассылается подписчикам. Повторный pause состояния не
        меняет и пуша не вызывает.
        """
        if not self.ready and FAULT_EMERGENCY_STOP in self.faults:
            return
        self.ready = False
        if FAULT_EMERGENCY_STOP not in self.faults:
            self.faults.append(FAULT_EMERGENCY_STOP)
        self._notify()

    def resume(self) -> None:
        """Снятие ровера с паузы: ready = True, faults = [].

        Изменение рассылается подписчикам. Повторный continue состояния
        не меняет и пуша не вызывает.
        """
        if self.ready and not self.faults:
            return
        self.ready = True
        self.faults = []
        self._notify()
