"""Модели для запросов в Websocket"""

from pydantic import BaseModel, Field


class GetStatus(BaseModel):
    """Модель запроса статуса"""
    get_status:     int = Field(alias="getStatus", default=0)


class TaskInputPayload(BaseModel):
    """Модель запроса постановки задачи для КРС"""

    task_id:        str = Field(alias="task_id")
    task_num:       int = Field(alias="taskNum")
    basket_id:      str = Field(alias="basket_id")
    cargo_weight:   float = Field(alias="cargoWeight")


class TaskInputPayloadCancel(BaseModel):
    """Модель отмены задачи для КРС"""

    task_id:        str = Field(alias="task_id")
    task_num:       int = Field(alias="taskNum")
    finish:         bool = Field(alias="finish")


from enums.message import MessageType, MessageEvtRover, MessageEvtMhz, MessageCmdMhz
from enums.role import RoverRtype, TaskNumRover, TargetPoint, Direction, GateNum, LoadRover, \
    MType, GateStatus, NakCodes, RoverFaults, RoverStatus, MhzStatus

class RoverResponse(BaseModel):
    """Модель ответа/запроса ровера"""
    v:        int = Field(default=2)
    type:     MessageType
    seq:      int = Field(default=1)
    src:      str = Field(default="R01")
    ts:       int | None = Field(default=1000)
    role:     str = Field(default="rover")
    minor:    int = Field(default=0)
    fw:       str = Field(default="2.4.1")
    rtype:    RoverRtype
    ev:       MessageEvtRover
    map:      str | None
    chg:      int | None
    load:     LoadRover | None
    loc:      int | None
    at:       TargetPoint | None
    faults:   list[RoverFaults] | None
    sha:      str | None
    mission:  str | None
    to:       int | None
    gate:     GateNum | None
    op:       TaskNumRover
    dir:      Direction | None
    cargo:    str | None
    w:        float | None
    alarm:    int | None
    zones:    list | None
    down:     int | None
    rssi:     int | None
    msg:      str | None
    ready:    bool | None
    mtype:    MType | None
    operator: str | None
    st:       RoverStatus | None
    re:       int | None
    code:     NakCodes | None
    startchg: bool | None  # Старт зарядки


class MhzControl(BaseModel):
    """Модель ответа/запроса МХЗ"""
    v:        int = Field(default=2)
    type:     MessageType
    seq:      int = Field(default=1)
    src:      str = Field(default="MH")
    ts:       int | None = Field(default=1000)
    rtype:    RoverRtype
    ev:       MessageEvtMhz | None

    operator: str | None
    gate:     GateNum | None
    dir:      Direction | None
    mission:  str | None
    alarm:    int | None
    cargo:    str | None
    w:        float | None
    msg:      str | None
    retry:    int | None
    map:      str | None

    cmd:     MessageCmdMhz | None
    mtype:   MType
    source:  int | None
    to:      int | None
    op:      TaskNumRover | None
    zones:   list | None
    code:    NakCodes | None

    gs:     GateStatus | None
    ready:  bool | None
    st:     MhzStatus | None
    re:     int | None





