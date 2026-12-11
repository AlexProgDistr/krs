"""Перечни команд и сообщения роверов и МХЗ"""

from enum import Enum


class MessageType(Enum):
    """Тип сообщения"""
    HELLO = "hello"
    EVT = "evt"
    CMD = "cmd"
    GET = "get"
    STATUS = "status"
    ACK = "ack"
    NAK = "nak"
    HB = "hb"


class MessageEvtRover(Enum):
    """Перечень событий ровера"""
    READY = "READY"
    MAP_READY = "MAP_READY"
    MISSION_STARTED = "MISSION_STARTED"
    MOVING = "MOVING"
    ARRIVED = "ARRIVED"
    GATE_REQ = "GATE_REQ"
    GATE_CLEAR = "GATE_CLEAR"
    CARGO_GIVEN = "CARGO_GIVEN"
    CARGO_TAKEN = "CARGO_TAKEN"
    MISSION_DONE = "MISSION_DONE"
    LINK_RESTORED = "LINK_RESTORED"
    WAITING = "WAITING"
    PAUSED = "PAUSED"
    RESUMED = "RESUMED"
    ERROR = "ERROR"


class MessageEvtMhz(Enum):
    """Перечень событий МХЗ"""
    REGISTERED = "REGISTERED"
    SELECTED = "SELECTED"
    RELEASED = "RELEASED"
    GATE_PENDING = "GATE_PENDING"
    GATE_APPROVED = "GATE_APPROVED"
    GATE_DENIED = "GATE_DENIED"
    GATE_OPEN = "GATE_OPEN"
    GATE_CLOSED = "GATE_CLOSED"
    CARGO_READY = "CARGO_READY"
    CARGO_ACCEPTED = "CARGO_ACCEPTED"
    CARGO_REJECTED = "CARGO_REJECTED"
    BUSY = "BUSY"
    READY = "READY"
    ERROR = "ERROR"


class MessageCmdMhz(Enum):
    """Перечень команд МХЗ"""
    MAP = "MAP"
    MISSION = "MISSION"
    START = "START"
    PAUSE = "PAUSE"
    RESUME = "RESUME"
    ABORT = "ABORT"



