from enum import Enum


class RoverRtype(Enum):
    """Роль ровера"""
    TRANSPORTER = "TRANSPORTER"
    CLEANER = "CLEANER"


class TaskNumRover(Enum):
    """Тип миссии для отправки в ровер"""
    DROP = "DROP"
    PICKUP = "PICKUP"


class TaskNumKrs(Enum):
    """Тип миссии в МХЗ"""
    DROP = 1
    PICKUP = 2


class TargetPoint(Enum):
    """Точка прибытия ровера"""
    GATE = "GATE"
    DOCK = "DOCK"


class Direction(Enum):
    """Напраление движения относительно ворот"""
    IN = "IN"
    OUT = "OUT"


class GateNum(Enum):
    """Номер ворот"""
    GATE1 = 1
    GATE2 = 2
    GATE3 = 3


class GateStatus(Enum):
    """Статус ворот МХЗ"""
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    MOVING = "MOVING"
    FAULT = "FAULT"


class LoadRover(Enum):
    """Тип загрузки ровера"""
    EMPTY = 0
    HEAVY = 1  # Тяжелая нагрузка
    USERFUL = 2  # Полезная нагрузка


class MType(Enum):
    """Тип задачи ровера"""
    TRANSPORT = "TRANSPORT"
    CLEANING = "CLEANING"


class NakCodes(Enum):
    """Коды отказов nak"""
    BAD_JSON = 1
    BAD_VERSION = 2
    MISSING_FIELD = 3
    BAD_VALUE = 4
    BAD_STATE = 5
    UNKNOWN_TYPE = 6
    BUSY = 7
    TASK_MISMATCH = 8
    TASK_LARGE = 9
    INTERNAL = 10
    UNKNOWN_ROVER = 11
    MAP_MISSING = 12
    TYPE_MISMATCH = 13


class RoverFaults(Enum):
    """Коды неисправностей ровера"""
    Emergency_stop = 1
    Low_charge = 2
    Not_set_point = 3
    Internal_error = 4


class RoverStatus(Enum):
    """Статус ровера"""
    OFFLINE = "OFFLINE"
    CONNECTING = "CONNECTING"
    REGISTERING = "REGISTERING"
    WAIT_OPERATOR = "WAIT_OPERATOR"
    WAIT_MISSION = "WAIT_MISSION"
    MISSION_READY = "MISSION_READY"
    EXECUTING = "EXECUTING"
    MOVING = "MOVING"
    GATE_REQUEST = "GATE_REQUEST"
    WAIT_SVU = "WAIT_SVU"
    WAIT_GATE_OPEN = "WAIT_GATE_OPEN"
    PASSING = "PASSING"
    DOCKING = "DOCKING"
    TRANSFER = "TRANSFER"
    INSIDE = "INSIDE"
    PAUSED = "PAUSED"
    LINK_LOST = "LINK_LOST"
    GATE_ERROR = "GATE_ERROR"
    ESTOP = "ESTOP"
    FAULT = "FAULT"


class MhzStatus(Enum):
    """Статус МХЗ"""
    MH_READY = "MH_READY"
    REQ_CHECK = "REQ_CHECK"
    SVU_WAIT = "SVU_WAIT"
    GATE_OPENING = "GATE_OPENING"
    WAIT_PASS = "WAIT_PASS"
    GATE_CLOSING = "GATE_CLOSING"
    WAIT_DOCK = "WAIT_DOCK"
    ASS_WORK = "ASS_WORK"
    WEIGHING = "WEIGHING"
    MH_BUSY = "MH_BUSY"
    GATE_FAULT = "GATE_FAULT"
    MH_FAULT = "MH_FAULT"
