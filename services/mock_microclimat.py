"""Заглушка контроллера ПЛК — имитация OPCUA-подключения для микроклимата МХЗ.

Класс FakeMicroclimatClient повторяет интерфейс asyncua, используемый в
probe_for_server_v2.py (FakeNode и FakeSubscription переиспользуются
из services/mock_plc.py):
- FakeMicroclimatClient.get_node() / create_subscription() / write_values()

Поведение имитируется по протоколу микроклимата МХЗ (llm/info_microclimat.md):
- команда setTemp — целевая температура уставки системы климат-контроля,
  °C (пишется в тег rTemperatureSet и возвращается клиенту в ключе setTemp);
- статус микроклимата iStatusMicroclimat — битовая маска:
    биты 0-1  — кондиционер: состояние и бит неисправности;
    биты 2-5  — конвекторы № 1-4: состояние;
    биты 6-9  — конвекторы № 1-4: биты неисправности;
    биты 10-14 — режим управления кондиционером и конвекторами № 1-4
                 (0 — от контроллера щита МХЗ, 1 — с панели оператора);
- по info_microclimat.md температура (rTempetature, диапазон 10.0-20.0 °C)
  и биты 0-14 статуса случайны; заглушка обновляет их фоновым циклом раз в
  RANDOM_UPDATE_SEC (10 с): новые значения помечаются изменёнными, а подписка
  уведомляет о них ближайшим периодом PUBLISH_INTERVAL_MS.
"""

import asyncio
import random
from typing import Any

from asyncua import ua

from services.mock_plc import FakeNode, FakeSubscription

# Теги микроклимата (json/microclimat_subscriber.json, json/microclimat.json)
CLIMATE_STATUS_TAG = "iStatusMicroclimat"
CLIMATE_TEMP_TAG = "rTempetature"
CLIMATE_SET_TEMP_TAG = "rTemperatureSet"

# Теги со случайными значениями (llm/info_microclimat.md)
RANDOM_TAGS = (CLIMATE_STATUS_TAG, CLIMATE_TEMP_TAG)

# Период обновления случайных значений, с
RANDOM_UPDATE_SEC = 10.0

# Диапазон случайной температуры в контейнере МХЗ, °C
TEMP_MIN = 10.0
TEMP_MAX = 20.0

# Маска битов 0-14 статуса микроклимата
STATUS_BITS_MASK = 0b111111111111111

# Стартовое значение уставки температуры, °C
SET_TEMP_DEFAULT = 15.0


class FakeMicroclimatClient:
    """Имитация asyncua.Client: хранилище тегов + генерация случайного микроклимата."""

    def __init__(self, url: str = "") -> None:
        self.url = url
        self._values: dict[str, Any] = {}  # nodeid -> значение тега
        self._dirty: set[str] = set()  # изменённые с последнего уведомления теги
        self._subscriptions: list[FakeSubscription] = []
        self._random_task: asyncio.Task | None = None  # фоновое обновление случайных тегов

    # --- контекстный менеджер ---
    async def __aenter__(self) -> "FakeMicroclimatClient":
        """Имитация успешного подключения к ПЛК; запускает обновление случайных тегов."""
        print(f"[Заглушка] имитация подключения к {self.url}")
        # случайные теги обновляются в фоне раз в RANDOM_UPDATE_SEC
        self._random_task = asyncio.create_task(self._update_random_loop())
        return self

    async def __aexit__(self, *exc: Any) -> None:
        """Имитация отключения: останавливает подписки и обновление случайных тегов."""
        if self._random_task is not None:
            self._random_task.cancel()
        for sub in self._subscriptions:
            await sub.delete()

    async def _update_random_loop(self) -> None:
        """Раз в RANDOM_UPDATE_SEC генерирует новые значения случайных тегов.

        Обновляет только уже созданные теги (get_node); новые значения
        помечаются изменёнными — подписка уведомит о них ближайшим периодом.
        """
        while True:
            await asyncio.sleep(RANDOM_UPDATE_SEC)
            for nodeid in self._values:
                if nodeid.endswith(RANDOM_TAGS):
                    self._values[nodeid] = self._default(nodeid)
                    self._dirty.add(nodeid)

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
        """Имитация записи: обновляет хранилище тегов.

        Единственная команда протокола — setTemp (см. utils/write_tag.py):
        значение уставки пишется одним тегом rTemperatureSet; тег входит в
        подписку TAGS_CLIMATE_SUBSCRIBE, поэтому новый setTemp уйдёт клиенту
        следующим уведомлением.
        """
        for node, value in zip(nodes, values):
            value = self._unwrap(value)
            self._values[node.nodeid] = value
            self._dirty.add(node.nodeid)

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
        """Стартовое значение тега.

        Для случайных тегов возвращает новое случайное значение (используется
        и фоновым циклом обновления): температура — из диапазона 10.0-20.0 °C,
        статус — случайная комбинация битов 0-14.
        """
        if nodeid.endswith(CLIMATE_TEMP_TAG):
            return round(random.uniform(TEMP_MIN, TEMP_MAX), 1)
        if nodeid.endswith(CLIMATE_STATUS_TAG):
            return random.randint(0, STATUS_BITS_MASK)
        if nodeid.endswith(CLIMATE_SET_TEMP_TAG):
            return SET_TEMP_DEFAULT
        return 0
