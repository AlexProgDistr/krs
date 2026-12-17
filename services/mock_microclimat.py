"""Заглушка контроллера ПЛК — имитация OPCUA-подключения для микроклимата МХЗ.

Класс FakeMicroclimatClient повторяет интерфейс asyncua, используемый в
probe_for_server_v2.py (FakeNode и FakeSubscription переиспользуются
из services/mock_plc.py):
- FakeMicroclimatClient.get_node() / create_subscription() / write_values()

Поведение имитируется по протоколу микроклимата МХЗ (llm/info_microclimat_v2.md,
раздел «Важно»):
- температура rTempetature меняется плавно со скоростью TEMP_RATE (0.2 °C/с)
  в диапазоне TEMP_MIN-TEMP_MAX (12.0-18.0 °C) туда и обратно;
- статус iStatusMicroclimat: биты 1, 6-14 всегда равны 0; бит 0 (кондиционер)
  включается, когда temp превышает setTemp на 2 и более градуса, и выключается,
  когда temp меньше setTemp на 1 и более градуса; биты 2-5 (конвекторы № 1-4)
  включаются, когда temp меньше setTemp на 2 и более градуса, и выключаются,
  когда temp больше setTemp на 1 и более градуса; между порогами биты
  сохраняют предыдущее значение (гистерезис);
- команда setTemp — целевая температура уставки системы климат-контроля,
  °C (пишется в тег rTemperatureSet и возвращается клиенту в ключе setTemp);
- имитация обновляет теги фоновым циклом раз в SIM_STEP_SEC (1 с): новые
  значения помечаются изменёнными, а подписка уведомляет о них ближайшим
  периодом PUBLISH_INTERVAL_MS.
"""

import asyncio
from typing import Any

from asyncua import ua

from services.mock_plc import FakeNode, FakeSubscription

# Теги микроклимата (json/microclimat_subscriber.json, json/microclimat.json)
CLIMATE_STATUS_TAG = "iStatusMicroclimat"
CLIMATE_TEMP_TAG = "rTempetature"
CLIMATE_SET_TEMP_TAG = "rTemperatureSet"

# Период шага имитации, с
SIM_STEP_SEC = 1.0

# Скорость плавного изменения температуры, °C/с (llm/info_microclimat_v2.md)
TEMP_RATE = 0.1

# Изменение температуры за один шаг имитации, °C
TEMP_STEP = round(TEMP_RATE * SIM_STEP_SEC, 10)

# Диапазон плавного изменения температуры в контейнере МХЗ, °C
TEMP_MIN = 12.0
TEMP_MAX = 18.0

# Стартовая температура, °C
TEMP_START = 15.0

# Биты статуса микроклимата (llm/info_microclimat_v2.md)
BIT_AC = 0b00000001          # бит 0: кондиционер (1 — включен)
BIT_CONVECTORS = 0b00111100   # биты 2-5: конвекторы № 1-4 (1 — включены)
# биты 1, 6-14 заглушкой всегда формируются равными 0

# Пороги переключения битов — отклонение temp от setTemp, °C
AC_ON_DELTA = 2.0    # бит 0: 1, когда temp выше уставки на 2 и более градуса
AC_OFF_DELTA = 1.0   # бит 0: 0, когда temp ниже уставки на 1 и более градуса
CONV_ON_DELTA = 2.0  # биты 2-5: 1, когда temp ниже уставки на 2 и более градуса
CONV_OFF_DELTA = 1.0  # биты 2-5: 0, когда temp выше уставки на 1 и более градуса

# Стартовое значение уставки температуры, °C
SET_TEMP_DEFAULT = 15.0


class FakeMicroclimatClient:
    """Имитация asyncua.Client: хранилище тегов + модель микроклимата."""

    def __init__(self, url: str = "") -> None:
        self.url = url
        self._values: dict[str, Any] = {}  # nodeid -> значение тега
        self._dirty: set[str] = set()  # изменённые с последнего уведомления теги
        self._subscriptions: list[FakeSubscription] = []
        self._sim_task: asyncio.Task | None = None  # фоновый шаг имитации
        self._temp: float = TEMP_START        # текущая температура, °C
        self._temp_dir: float = 1.0           # направление: +1 — рост, -1 — спад

    # --- контекстный менеджер ---
    async def __aenter__(self) -> "FakeMicroclimatClient":
        """Имитация успешного подключения к ПЛК; запускает цикл имитации."""
        print(f"[Заглушка] имитация подключения к {self.url}")
        # теги обновляются в фоне раз в SIM_STEP_SEC
        self._sim_task = asyncio.create_task(self._simulate_loop())
        return self

    async def __aexit__(self, *exc: Any) -> None:
        """Имитация отключения: останавливает подписки и цикл имитации."""
        if self._sim_task is not None:
            self._sim_task.cancel()
        for sub in self._subscriptions:
            await sub.delete()

    async def _simulate_loop(self) -> None:
        """Раз в SIM_STEP_SEC делает шаг температуры и пересчитывает статус.

        Обновляет только уже созданные теги (get_node); изменённые значения
        помечаются — подписка уведомит о них ближайшим периодом. Статус
        помечается только при фактическом изменении, чтобы не слать
        пустые уведомления.
        """
        while True:
            await asyncio.sleep(SIM_STEP_SEC)
            self._step_temp()
            for nodeid in self._values:
                if nodeid.endswith(CLIMATE_TEMP_TAG):
                    self._values[nodeid] = self._temp
                    self._dirty.add(nodeid)
                elif nodeid.endswith(CLIMATE_STATUS_TAG):
                    new_status = self._calc_status(int(self._values[nodeid]))
                    if new_status != self._values[nodeid]:
                        self._values[nodeid] = new_status
                        self._dirty.add(nodeid)

    def _step_temp(self) -> None:
        """Плавное изменение температуры на TEMP_STEP с разворотом у границ.

        Температура движется со скоростью TEMP_RATE °C/с; достигнув границы
        диапазона TEMP_MIN-TEMP_MAX, меняет направление («туда и обратно»).
        """
        self._temp = round(self._temp + TEMP_STEP * self._temp_dir, 1)
        if self._temp >= TEMP_MAX:
            self._temp = TEMP_MAX
            self._temp_dir = -1.0
        elif self._temp <= TEMP_MIN:
            self._temp = TEMP_MIN
            self._temp_dir = 1.0

    def _calc_status(self, prev_status: int) -> int:
        """Пересчитывает статус микроклимата по temp и setTemp.

        Биты 1, 6-14 всегда равны 0. Бит 0 и биты 2-5 переключаются
        с гистерезисом: между порогами включения и выключения сохраняют
        предыдущее значение из prev_status.
        """
        set_temp = self._set_temp()

        # бит 0 — кондиционер
        bit_ac = prev_status & BIT_AC
        if self._temp - set_temp >= AC_ON_DELTA:
            bit_ac = BIT_AC
        elif set_temp - self._temp >= AC_OFF_DELTA:
            bit_ac = 0

        # биты 2-5 — конвекторы № 1-4 (включаются и выключаются одновременно)
        convectors = prev_status & BIT_CONVECTORS
        if set_temp - self._temp >= CONV_ON_DELTA:
            convectors = BIT_CONVECTORS
        elif self._temp - set_temp >= CONV_OFF_DELTA:
            convectors = 0

        return bit_ac | convectors

    def _set_temp(self) -> float:
        """Текущая уставка температуры (тег rTemperatureSet)."""
        for nodeid, value in self._values.items():
            if nodeid.endswith(CLIMATE_SET_TEMP_TAG):
                return float(value)
        return SET_TEMP_DEFAULT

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
        следующим уведомлением. Биты статуса пересчитаются от новой уставки
        ближайшим шагом имитации (раз в SIM_STEP_SEC).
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

        Температура стартует с TEMP_START (15.0 °C), уставка — с
        SET_TEMP_DEFAULT (15.0 °C); при равенстве temp == setTemp ни один
        порог гистерезиса не достигнут, поэтому стартовый статус — 0.
        """
        if nodeid.endswith(CLIMATE_TEMP_TAG):
            return TEMP_START
        if nodeid.endswith(CLIMATE_SET_TEMP_TAG):
            return SET_TEMP_DEFAULT
        return 0
