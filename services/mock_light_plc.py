"""Заглушка контроллера ПЛК — имитация OPCUA-подключения для освещения МХЗ.

Класс FakeLightClient повторяет интерфейс asyncua, используемый в
probe_for_server_v2.py (FakeNode и FakeSubscription переиспользуются
из services/mock_plc.py):
- FakeLightClient.get_node() / create_subscription() / write_values()

Поведение имитируется по протоколу освещения МХЗ (llm/info_light.md):
- команда cmdLight: 0 — команда на выключение, 1 — команда на включение;
- команда cmdMode: 0 — автоматическое управление, 1 — ручное по командам
  от СВП (отражается битом 4 статуса);
- номер освещения 0 — команда адресована всему освещению;
- статус освещения — битовая маска:
    бит 0 (1)  — состояние контактора (1 — включен);
    бит 1 (2)  — неисправность при включении (заглушкой не имитируется);
    бит 2 (4)  — неисправность при отключении (заглушкой не имитируется);
    бит 3 (8)  — режим управления: 0 — дистанционный от СВП, 1 — местный
                 с панели оператора (заглушкой не имитируется, всегда 0);
    бит 4 (16) — режим управления: 0 — автоматический, 1 — ручной от СВП;
  для наружного освещения бит 4 всегда 1 (по info_light.md), поэтому
  команда cmdMode на наружное освещение не действует.
"""

from typing import Any

from asyncua import ua

from settings import BASE_NODE_ID
from services.mock_plc import FakeNode, FakeSubscription

# Коды команды cmdLight (llm/info_light.md)
CMD_LIGHT_OFF = 0  # команда на выключение
CMD_LIGHT_ON = 1  # команда на включение

# Коды команды cmdMode (llm/info_light.md)
MODE_LIGHT_AUTO = 0  # автоматическое управление
MODE_LIGHT_MANUAL = 1  # ручное управление по командам от СВП

# Номер освещения «для всего» и группы освещения МХЗ
LIGHT_ALL = 0
LIGHT_INSIDE = 1  # внутреннее освещение
LIGHT_OUTSIDE = 2  # наружное освещение
ALL_LIGHTS = (LIGHT_INSIDE, LIGHT_OUTSIDE)

# Биты статуса освещения (llm/info_light.md)
BIT_CONTACTOR = 0b00000001  # бит 0: контактор управления освещением (1 — включен)
BIT_MANUAL = 0b00010000  # бит 4: ручное управление от СВП (для наружного всегда 1)

# Теги статуса групп освещения
LIGHT_STATUS_TAGS = {
    LIGHT_INSIDE: "iStatusLightInside",
    LIGHT_OUTSIDE: "iStatusLightOutside",
}


class FakeLightClient:
    """Имитация asyncua.Client: хранилище тегов + реакция на команды управления освещением."""

    def __init__(self, url: str = "") -> None:
        self.url = url
        self._values: dict[str, Any] = {}  # nodeid -> значение тега
        self._dirty: set[str] = set()  # изменённые с последнего уведомления теги
        self._subscriptions: list[FakeSubscription] = []

    # --- контекстный менеджер ---
    async def __aenter__(self) -> "FakeLightClient":
        """Имитация успешного подключения к ПЛК."""
        print(f"[Заглушка] имитация подключения к {self.url}")
        return self

    async def __aexit__(self, *exc: Any) -> None:
        """Имитация отключения: останавливает подписки."""
        for sub in self._subscriptions:
            await sub.delete()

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
        - cmdMode:  iLightModeID (номер освещения) + iCmdModeLight (код режима);
        - cmdLight: iLightCmdID (номер освещения) + iCmdLight (код команды).
        """
        light_num: int | None = None
        command: int | None = None
        mode_num: int | None = None
        mode: int | None = None

        for node, value in zip(nodes, values):
            value = self._unwrap(value)
            self._values[node.nodeid] = value
            self._dirty.add(node.nodeid)
            if node.nodeid.endswith("iLightCmdID"):
                light_num = int(value)
            elif node.nodeid.endswith("iCmdLight"):
                command = int(value)
            elif node.nodeid.endswith("iLightModeID"):
                mode_num = int(value)
            elif node.nodeid.endswith("iCmdModeLight"):
                mode = int(value)

        if light_num is not None and command is not None:
            self._handle_light_command(light_num, command)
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
        """Стартовое значение тега: наружное освещение — всегда ручной режим (бит 4), остальное 0."""
        if "iStatusLightOutside" in nodeid:
            return BIT_MANUAL
        return 0

    # --- обработка команд по протоколу МХЗ ---
    def _handle_light_command(self, light_num: int, command: int) -> None:
        """Обрабатывает команду cmdLight: light_num == 0 — для всего освещения сразу."""
        for light in self._target_lights(light_num):
            self._switch_light(light, command)

    def _handle_mode_command(self, light_num: int, mode: int) -> None:
        """Обрабатывает команду cmdMode — задаёт режим управления освещением.

        Для наружного освещения режим всегда ручной (бит 4 = 1 по
        info_light.md), поэтому команда на него не действует.
        """
        for light in self._target_lights(light_num):
            if light == LIGHT_OUTSIDE:
                continue
            status = self._get_light_status(light)
            if mode == MODE_LIGHT_MANUAL:
                self._set_light_status(light, status | BIT_MANUAL)
            else:
                self._set_light_status(light, status & ~BIT_MANUAL)

    @staticmethod
    def _target_lights(light_num: int) -> tuple[int, ...]:
        """Список групп освещения, к которым адресована команда (0 — ко всем)."""
        return ALL_LIGHTS if light_num == LIGHT_ALL else (light_num,)

    def _light_status_id(self, light: int) -> str:
        """nodeid тега статуса группы освещения с заданным номером."""
        return BASE_NODE_ID + LIGHT_STATUS_TAGS[light]

    def _get_light_status(self, light: int) -> int:
        """Текущий статус освещения (тег создаётся при первом обращении)."""
        status_id = self._light_status_id(light)
        if status_id not in self._values:
            self._values[status_id] = self._default(status_id)
        return int(self._values[status_id])

    def _set_light_status(self, light: int, status: int) -> None:
        """Записывает новый статус освещения и помечает тег изменённым."""
        status_id = self._light_status_id(light)
        self._values[status_id] = status
        self._dirty.add(status_id)

    def _switch_light(self, light: int, command: int) -> None:
        """Изменяет состояние группы освещения по команде cmdLight.

        :param light:   номер группы освещения (1 — внутреннее, 2 — наружное)
        :param command: CMD_LIGHT_OFF / CMD_LIGHT_ON
        """
        status = self._get_light_status(light)
        if command == CMD_LIGHT_ON:
            self._set_light_status(light, status | BIT_CONTACTOR)
        else:
            self._set_light_status(light, status & ~BIT_CONTACTOR)
