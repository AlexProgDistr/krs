"""Тестовый websocket-клиент для проверки заглушки КРС по задаче 4
«Приём БВС» (probe_for_server_v2.py, llm/info_krs_task4.md).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs_task4.md задачу 4 для
ровера R001: шаги 0-29 (totalSteps 30) с интервалом STEP_INTERVAL_SEC
(12 с). Подтверждения оператора (setTask с флагом approved и
совпадающими task_id/taskNum) — на шагах 2, 4, 6, 11, 13, 18, 23, 25.
Ветки последовательности: CargoFromBVS = 0 — шаги 2-9 (съём ПН с БВС)
пропускаются (за шагом 1 — шаг 10); Refueling = 1 — за шагом 12 шаги
18-20 (заправка, подготовка к взлёту) и далее ветка CargoPresent (0 —
шаги 21-27 пропускаются, за шагом 20 — шаг 28), иначе — шаги 13-17
(слив топлива, место хранения) и сразу шаг 29. Навигация ровера на шагах
1-12 определяется ВПП приёма (VPPin_id), на шагах 19-27 — ВПП взлёта
(VPPout_id); при Refueling = 0 поле VPPout_id должно быть "FF",
basket_id — null при CargoPresent = 0. Вариантов и ошибок нет; поля
weightedLoad в taskProgress нет. taskAlarms и faults всегда пусты. Заряд
батареи R001 — 100% в начале задачи и -1% каждые CHARGE_INTERVAL_SEC
(20 с) до её окончания. Завершённая задача остаётся в списке: снапшот
"tasks": [] автоматически не приходит — только по снятию командой finish.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения): сценарии 3-6 выполняют задачи и к концу теста заряд
ровера R001 меньше 100. Каждый прогон — против свежезапущенного сервера.

Сценарии (llm/info_krs_task4.md):
1. getStatus:0         -> стартовый снапшот: tasks пуст, роверы R001/R002
                          idle, заряд 100, аварий нет
2. валидация payload  -> 7 негативных постановок: без VPPin_id, VPPin_id=5,
                          Refueling=0 с VPPout_id=1, Refueling=0 с
                          CargoPresent=1, CargoPresent=1 без basket_id,
                          CargoPresent=0 с basket_id, CargoFromBVS=2 —
                          каждая отклоняется, задача не начинается
3. полный цикл         -> CargoFromBVS=1, Refueling=1, CargoPresent=1,
                          VPPin_id=1, VPPout_id=2: шаги 0-12,18-29 (25
                          шагов; шаги 13-17 — ветка слива топлива для
                          Refueling=0 — пропущены); таблица
                          navigation/lift/loaded (шаги 1-12 по ВПП1,
                          шаги 19-27 по ВПП2); lift в taskProgress на шагах
                          2,3,4,10,11,12,14,15,19,24,25; подтверждения на
                          шагах 2,4,6,11,13,18,23,25; заряд 100 -> далее
                          только -1 каждые 20 с; R002 не меняется; после
                          финала задача остаётся в списке (авто-снапшота
                          нет), getStatus — шаг 29; finish -> tasks []
                          и окно тишины
4. короткий цикл       -> CargoFromBVS=0, Refueling=0, CargoPresent=0,
                          VPPout_id="FF", basket_id null: шаги
                          0,1,10,11,12,13,14,15,16,17,29 (шаги 2-9
                          пропущены, ветка слива топлива 13-17 — сразу
                          шаг 29); подтверждения на 11 и 13; после цикла
                          finish -> tasks []
5. смешанный цикл      -> CargoFromBVS=0, Refueling=1, CargoPresent=0,
                          VPPin_id=2, VPPout_id=1: шаги 0,1,10,11,12,18,
                          19,20,28,29 (ветка заправки 18-20 и сразу шаг
                          28); навигация шагов 1,10,11,12 — по ВПП2
                          (35,4,4,13), шагов 19,20 — по ВПП1 (10,36);
                          после цикла finish -> tasks []
6. снятие на шаге 2    -> во время ожидания подтверждения finish: tasks [],
                          ровер idle, повторный finish — no-op, тишина
                          (шаги и заряд остановлены), getStatus жив
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/krs"

# Параметры заглушки (services/mock_krs.py)
STEP_INTERVAL_SEC = 12.0     # интервал перехода по шагам, с
CHARGE_INTERVAL_SEC = 20.0   # интервал уменьшения заряда, с
TOTAL_STEPS = 30             # шаги 0-29
FINAL_STEP = 29              # «Задача принять БВС с грузом окончена»
CHARGE_FULL = 100            # заряд в начале задачи, %

# Ровер, исполняющий задачу, и свободный ровер
ROVER_TASK = "R001"
ROVER_IDLE = "R002"

# taskInputPayload задачи 4 (llm/info_krs_task4.md)
# полный цикл: ВПП приёма №1, ВПП взлёта №2 (смешанные значения навигации)
TASK_PAYLOAD_FULL = {
    "task_id": "uuid-4",
    "taskNum": 4,
    "VPPin_id": 1,
    "VPPout_id": 2,
    "Refueling": 1,
    "CargoPresent": 1,
    "CargoFromBVS": 1,
    "basket_id": "А-222",
}
# короткий цикл: без ПН на БВС, без дозаправки (VPPout_id = "FF",
# CargoPresent = 0, basket_id null)
TASK_PAYLOAD_SHORT = {
    "task_id": "uuid-4s",
    "taskNum": 4,
    "VPPin_id": 1,
    "VPPout_id": "FF",
    "Refueling": 0,
    "CargoPresent": 0,
    "CargoFromBVS": 0,
    "basket_id": None,
}
# смешанный цикл: ветка заправки без погрузки; ВПП приёма №2 (скобочные
# значения навигации шагов 1-12), ВПП взлёта №1
TASK_PAYLOAD_MIX = {
    "task_id": "uuid-4m",
    "taskNum": 4,
    "VPPin_id": 2,
    "VPPout_id": 1,
    "Refueling": 1,
    "CargoPresent": 0,
    "CargoFromBVS": 0,
    "basket_id": None,
}

# Последовательности шагов по веткам протокола. «Полная» (Refueling = 1)
# не содержит шаги 13-17 — это ветка слива топлива для Refueling = 0
# (за шагом 12 при дозаправке сразу шаг 18)
SEQUENCE_FULL = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
                 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29]
SEQUENCE_SHORT = [0, 1, 10, 11, 12, 13, 14, 15, 16, 17, 29]
SEQUENCE_MIX = [0, 1, 10, 11, 12, 18, 19, 20, 28, 29]

# Шаги, требующие подтверждения оператора (setTask с флагом approved)
APPROVAL_STEPS = (2, 4, 6, 11, 13, 18, 23, 25)

# Шаги, на которых ровер поднял рохлю (lift присутствует в taskProgress)
LIFT_STEPS = (2, 3, 4, 10, 11, 12, 14, 15, 19, 24, 25)

# Источник значений navigation: по ВПП приёма (in), по ВПП взлёта (out)
# либо фиксированное значение (None) — как в services/mock_krs.py
NAV_VPP_IN = "in"
NAV_VPP_OUT = "out"

# Значения полей ровера задачи 4 по шагам: пары «ВПП1 (ВПП2)» из таблицы
# «Значение полей на разных этапах (шагах) задачи» (llm/info_krs_task4.md):
# (navigation ВПП1, navigation ВПП2, lift, loaded, источник)
STEP_ROVER_VPP: dict[int, tuple[int, int, int, int, object]] = {
    0: (7, 7, 0, 0, None),
    1: (34, 35, 0, 0, NAV_VPP_IN),
    2: (3, 4, 1, 0, NAV_VPP_IN),
    3: (3, 4, 1, 2, NAV_VPP_IN),
    4: (3, 4, 1, 2, NAV_VPP_IN),
    5: (3, 4, 0, 2, NAV_VPP_IN),
    6: (3, 4, 0, 2, NAV_VPP_IN),
    7: (36, 37, 0, 2, NAV_VPP_IN),
    8: (7, 7, 0, 2, None),
    9: (7, 7, 0, 0, None),
    10: (3, 4, 1, 0, NAV_VPP_IN),
    11: (3, 4, 1, 1, NAV_VPP_IN),
    12: (12, 13, 1, 1, NAV_VPP_IN),
    13: (1, 1, 0, 0, None),
    14: (14, 14, 1, 1, None),
    15: (9, 9, 1, 1, None),
    16: (9, 9, 0, 0, None),
    17: (7, 7, 0, 0, None),
    18: (1, 1, 0, 0, None),
    19: (10, 11, 1, 1, NAV_VPP_OUT),
    20: (36, 37, 0, 0, NAV_VPP_OUT),
    21: (7, 7, 0, 0, None),
    22: (34, 35, 0, 2, NAV_VPP_OUT),
    23: (3, 4, 0, 2, NAV_VPP_OUT),
    24: (3, 4, 1, 2, NAV_VPP_OUT),
    25: (3, 4, 1, 2, NAV_VPP_OUT),
    26: (3, 4, 0, 0, NAV_VPP_OUT),
    27: (36, 37, 0, 0, NAV_VPP_OUT),
    28: (7, 7, 0, 0, None),
    29: (7, 7, 0, 0, None),
}


def step_rover_table(vpp_in: int, vpp_out: object) -> dict[int, tuple[int, int, int]]:
    """Таблица (navigation, lift, loaded) ровера для выбранных ВПП.

    Разрешение пар «ВПП1 (ВПП2)» — как в заглушке: шаги 1-12 по ВПП
    приёма (VPPin_id), шаги 19-27 — по ВПП взлёта (VPPout_id; при
    Refueling = 0, когда VPPout_id = "FF", эти шаги не проходят).

    :param vpp_in:   ВПП приёма (1 или 2)
    :param vpp_out:  ВПП взлёта (1 или 2; "FF" — шаги не проходят)
    :return:         словарь шаг -> (navigation, lift, loaded)
    """
    table: dict[int, tuple[int, int, int]] = {}
    for step, (nav1, nav2, lift, loaded, source) in STEP_ROVER_VPP.items():
        if source == NAV_VPP_IN:
            navigation = nav2 if vpp_in == 2 else nav1
        elif source == NAV_VPP_OUT:
            navigation = nav2 if vpp_out == 2 else nav1
        else:
            navigation = nav1
        table[step] = (navigation, lift, loaded)
    return table


# Описания шагов последовательности (llm/info_krs_task4.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера к ВПП. (если CargoFromBVS = 0 далее шаг 10)",
    2: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
       "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
       "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    3: "Ровер поднимает рохлю",
    4: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    5: "Ровер опускает рохлю",
    6: "Рохля опущена. Ожидание разрешения на переход к следующему шагу. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    7: "ПН не на БВС. Перемещение ровера с ПН в МХЗ.",
    8: "Ровер в МХЗ. Ожидание принятия ПН АСС",
    9: "Груз принят. Перемещение ровера к ВПП",
    10: "Ровер на ВПП. Подцепляет БВС",
    11: "Ожидание подтверждения оператором, что ровер подцепил БВС, винт довернут "
        "и зафиксирован. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    12: "Перемещение ровера с БВС к МХ. (если Refueling = 1 далее шаг 18)",
    13: "БВС у МХГ. Ожидание окончания слива топлива и разрешения от оператора "
        "двигаться дальше. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    14: "Топливо слито. Перемещение ровера с БВС в место хранения БВС",
    15: "Ровер в месте хранения БВС.",
    16: "БВС в месте хранения. Перемещение ровера в МХЗ",
    17: "Ровер в МХЗ. БВС принят. Далее шаг 29",
    18: "БВС у МХГ. Ожидание окончания заправки и разрешения от оператора "
        "двигаться дальше. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    19: "Перемещение ровера с БВС на ВПП",
    20: "БВС на ВПП. Перемещение ровера в МХЗ. (если CargoPresent = 0 далее шаг 28)",
    21: "Ровер в МХЗ. Ожидание получение груза ровером от АСС",
    22: "Перемещение ровера с грузом на ВПП",
    23: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
        "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    24: "Ровер поднимает рохлю",
    25: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
        "Для перехода к следующему шагу ждем подтверждения согласно описанному "
        "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    26: "Ровер опускает рохлю.",
    27: "ПН на БВС. Рохля опущена. Перемещение ровера в МХЗ",
    28: "Ровер в МХЗ. БВС готов к взлёту.",
    29: "Задача принять БВС с грузом окончена",
}

# Допуски и окна ожидания
RECV_TIMEOUT_SEC = 16.0      # ожидание пуша: шаги каждые 12 с + запас
STALL_SEC = 15.0             # окно отсутствия перехода на шаге 2
                             # (> STEP_INTERVAL_SEC + допуск)
QUIET_SEC = 25.0             # окно тишины после финала/снятия (> CHARGE_INTERVAL_SEC)

# Нарушения инвариантов, накопленные по всем сообщениям теста
violations: list[str] = []


def rover_status(msg: dict, rover_id: str) -> dict:
    """Возвращает robotStatus ровера из снапшота.

    :param msg:        снапшот ответа getStatus
    :param rover_id:   идентификатор ровера (R001/R002)
    :raises KeyError:  ровера нет в снапшоте
    """
    for rover in msg.get("rovers", []):
        if rover.get("id") == rover_id:
            return rover.get("robotStatus", {})
    raise KeyError(f"ровер {rover_id} отсутствует в снапшоте: {msg}")


def task_progress(msg: dict) -> dict | None:
    """Возвращает taskProgress первой задачи снапшота (None — задач нет)."""
    tasks = msg.get("tasks") or []
    return tasks[0].get("taskProgress") if tasks else None


def check_invariants(msg: dict) -> None:
    """Проверяет инварианты протокола КРС в одном снапшоте задачи 4.

    Аварий не бывает: taskAlarms и faults пусты, роверы исправны, заряд
    в 0-100%. Свободный ровер R002 не задействован: idle, заряд 100,
    находится в АСС. В taskProgress задачи 4 нет поля weightedLoad.
    """
    if "error" in msg:
        return  # сообщения об ошибках проверяются сценариями отдельно
    # формат снапшота
    if "tasks" not in msg or "rovers" not in msg:
        violations.append(f"нет ключей tasks/rovers: {list(msg)}")
        return
    # задача: границы полей, аварий нет, поля задачи 4
    tp = task_progress(msg)
    if tp is not None:
        step = tp.get("currentStep")
        if not (isinstance(step, int) and 0 <= step <= 29):
            violations.append(f"currentStep вне 0-29: {step}")
        if tp.get("taskAlarms") != []:
            violations.append(f"taskAlarms не пуст: {tp.get('taskAlarms')}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            violations.append(f"totalSteps != {TOTAL_STEPS}: {tp.get('totalSteps')}")
        if "weightedLoad" in tp:
            violations.append(f"в задаче 4 есть weightedLoad: {tp.get('weightedLoad')}")
        if isinstance(step, int) and step in STEP_DESC and tp.get("stepDesc") != STEP_DESC[step]:
            violations.append(f"stepDesc не соответствует шагу {step}: {tp.get('stepDesc')}")
    # роверы: исправны, без аварий
    for rover_id in (ROVER_TASK, ROVER_IDLE):
        try:
            status = rover_status(msg, rover_id)
        except KeyError as ex:
            violations.append(str(ex))
            continue
        if status.get("faults") != []:
            violations.append(f"у {rover_id} faults не пуст: {status.get('faults')}")
        if status.get("ready") is not True:
            violations.append(f"у {rover_id} ready не True: {status.get('ready')}")
        charge = status.get("charge")
        if not (isinstance(charge, int) and 0 <= charge <= 100):
            violations.append(f"у {rover_id} charge вне 0-100: {charge}")
    # свободный ровер R002 не задействован задачей
    try:
        idle_status = rover_status(msg, ROVER_IDLE)
    except KeyError:
        return
    if (idle_status.get("charge") != CHARGE_FULL or idle_status.get("state") != "idle"
            or idle_status.get("navigation") != 7 or idle_status.get("task_id") is not None):
        violations.append(f"R002 изменился (должен быть idle в АСС с зарядом 100): {idle_status}")


async def recv_snapshot(ws: websockets.ClientConnection, timeout: float) -> dict:
    """Читает одно сообщение сервера (снапшот или error) и проверяет инварианты.

    :param ws:      открытое websocket-соединение
    :param timeout: таймаут ожидания, с
    :raises asyncio.TimeoutError: сообщение не пришло за timeout
    """
    raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
    msg = json.loads(raw)
    print(f"  <- {json.dumps(msg, ensure_ascii=False)}")
    check_invariants(msg)
    return msg


async def collect_for(ws: websockets.ClientConnection, seconds: float) -> list[dict]:
    """Собирает сообщения фиксированное окно (для проверки тишины).

    :param ws:      открытое websocket-соединение
    :param seconds: длительность окна, с
    :return:        список сообщений, пришедших за окно
    """
    msgs: list[dict] = []
    loop = asyncio.get_event_loop()
    deadline = loop.time() + seconds
    while True:
        timeout = deadline - loop.time()
        if timeout <= 0:
            return msgs
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
        except asyncio.TimeoutError:
            return msgs
        msg = json.loads(raw)
        print(f"  <- {json.dumps(msg, ensure_ascii=False)}")
        check_invariants(msg)
        msgs.append(msg)


def check(desc: str, ok: bool, actual=None, expected=None) -> None:
    """Печатает вердикт сценария."""
    verdict = "OK" if ok else "FAIL"
    detail = f": ожидалось {expected}, получено {actual}" if not ok else ""
    print(f"[{verdict}] {desc}{detail}")


def check_task4_state(desc: str, msg: dict, step: int, busy: bool,
                      payload: dict, table: dict[int, tuple[int, int, int]],
                      charge: int | None = None) -> None:
    """Проверяет полный снапшот на заданном шаге задачи 4.

    :param desc:    описание проверки
    :param msg:     снапшот ответа getStatus
    :param step:    ожидаемый шаг задачи
    :param busy:    ожидаемый state ровера R001 (True — busy, False — idle)
    :param payload: ожидаемый taskInputPayload постановки
    :param table:   ожидаемая таблица (navigation, lift, loaded) по шагам
    :param charge:  ожидаемый заряд R001 (None — не проверять)
    """
    problems: list[str] = []
    tp = task_progress(msg)
    if tp is None:
        problems.append("задача исчезла из снапшота")
    else:
        if tp.get("currentStep") != step:
            problems.append(f"currentStep != {step}: {tp.get('currentStep')}")
        if tp.get("stepDesc") != STEP_DESC[step]:
            problems.append(f"stepDesc: {tp.get('stepDesc')!r}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            problems.append(f"totalSteps: {tp.get('totalSteps')}")
        # у задачи 4 нет поля weightedLoad (только в задаче приёма груза)
        if "weightedLoad" in tp:
            problems.append(f"лишний ключ weightedLoad: {tp.get('weightedLoad')}")
        # lift присутствует только на шагах с поднятой рохлей
        if step in LIFT_STEPS:
            if tp.get("lift") != 1:
                problems.append(f"lift в taskProgress: {tp.get('lift')}")
        elif "lift" in tp:
            problems.append(f"лишний ключ lift на шаге {step}: {tp.get('lift')}")
        # taskInput возвращается как есть
        task_input = msg.get("tasks", [{}])[0].get("taskInput")
        if task_input != payload:
            problems.append(f"taskInput: {task_input}")
    # ровер R001: навигация/рохля/загрузка по таблице, state, задача, заряд
    try:
        status = rover_status(msg, ROVER_TASK)
    except KeyError as ex:
        problems.append(str(ex))
        status = {}
    navigation, lift, loaded = table[step]
    for key, value in (("navigation", navigation), ("lift", lift), ("loaded", loaded)):
        if status.get(key) != value:
            problems.append(f"{key} у R001: {status.get(key)} (ожидалось {value})")
    if status.get("state") != ("busy" if busy else "idle"):
        problems.append(f"state у R001: {status.get('state')}")
    if busy:
        if (status.get("task_id") != payload["task_id"]
                or status.get("taskNum") != payload["taskNum"]):
            problems.append(f"задача у R001: {status.get('task_id')}, {status.get('taskNum')}")
    elif status.get("task_id") is not None or status.get("taskNum") != 0:
        problems.append(f"задача у R001 не сброшена: {status.get('task_id')}, {status.get('taskNum')}")
    if charge is not None and status.get("charge") != charge:
        problems.append(f"charge у R001: {status.get('charge')} (ожидалось {charge})")
    check(desc, not problems, problems if problems else "все поля соответствуют шагу")


def approval_msg(payload: dict) -> str:
    """Команда подтверждения текущего шага (setTask с флагом approved).

    :param payload: taskInputPayload постановки — берутся task_id и taskNum
    :return:        сериализованное сообщение для отправки в сокет
    """
    return json.dumps({"setTask": {
        "task_id": payload["task_id"], "taskNum": payload["taskNum"], "approved": True}})


async def run_task4_cycle(ws: websockets.ClientConnection, payload: dict,
                          sequence: list[int],
                          table: dict[int, tuple[int, int, int]]) -> list[int]:
    """Ставит задачу 4 и проводит полный цикл с подтверждениями шагов.

    На шагах, требующих подтверждения (2, 4, 6, 11, 13, 18, 23, 25),
    подтверждение отправляется сразу за пушем шага. Цикл заканчивается
    финальным шагом 29 — завершённая задача остаётся в списке, снапшот
    tasks [] автоматически не приходит (снятие — забота сценария).

    :param ws:       открытое websocket-соединение
    :param payload:  taskInputPayload постановки
    :param sequence: ожидаемая последовательность шагов
    :param table:    ожидаемая таблица (navigation, lift, loaded) по шагам
    :return:         ход заряда R001 (список значений по сообщениям)
    """
    await ws.send(json.dumps({"setTask": payload}))
    msg = await recv_snapshot(ws, 5)
    check_task4_state("шаг 0 сразу после setTask: ровер busy, заряд 100",
                      msg, 0, busy=True, charge=CHARGE_FULL, payload=payload, table=table)
    charges: list[int] = [CHARGE_FULL]
    steps_seen: list[int] = [0]
    last_step = 0
    while last_step != FINAL_STEP:
        msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
        tp = None if "error" in msg else task_progress(msg)
        step = tp["currentStep"] if tp else None
        # ход заряда: каждое новое значение — ровно -1 от предыдущего
        status = rover_status(msg, ROVER_TASK)
        if status["charge"] != charges[-1]:
            if status["charge"] != charges[-1] - 1:
                violations.append(f"заряд скакнул: {charges[-1]} -> {status['charge']}")
            charges.append(status["charge"])
        if step == last_step:
            continue  # тик заряда: шаг не менялся
        # переход строго к следующему шагу последовательности
        expected = sequence[sequence.index(last_step) + 1]
        if step != expected:
            violations.append(f"лишний шаг: {last_step} -> {step} (ожидался {expected})")
        steps_seen.append(step)
        check_task4_state(f"шаг {step}", msg, step, busy=(step != FINAL_STEP),
                          payload=payload, table=table)
        last_step = step
        # шаги, требующие подтверждения: оператор подтверждает сразу
        if step in APPROVAL_STEPS:
            await ws.send(approval_msg(payload))
    check(f"последовательность цикла ({payload['task_id']})",
          steps_seen == sequence, steps_seen)
    check(f"ход заряда в цикле {payload['task_id']}: 100 -> 99 -> ... без скачков",
          charges == list(range(CHARGE_FULL, charges[-1] - 1, -1)), charges)
    return charges


async def main() -> None:
    async with websockets.connect(URL) as ws:
        # 1. Подписка и стартовый снапшот: задач нет, роверы свободны
        print("1) Подписка: отправляю {'getStatus': 0}")
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("стартовый снапшот: tasks пуст", msg.get("tasks") == [], msg.get("tasks"))
        check("стартовый снапшот: два ровера", len(msg.get("rovers", [])) == 2,
              [r.get("id") for r in msg.get("rovers", [])])
        for rover_id in (ROVER_TASK, ROVER_IDLE):
            status = rover_status(msg, rover_id)
            check(f"{rover_id}: idle, заряд 100, в АСС, без задачи",
                  status.get("state") == "idle" and status.get("charge") == CHARGE_FULL
                  and status.get("navigation") == 7 and status.get("task_id") is None,
                  status)

        # 2. Валидация payload: негативные постановки отклоняются
        print("\n2) Валидация taskInputPayload задачи 4 (7 негативных постановок)")
        # без обязательного поля VPPin_id
        payload = {key: value for key, value in TASK_PAYLOAD_FULL.items()
                   if key != "VPPin_id"}
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле VPPin_id",
              "error" in msg and "Отсутствует поле VPPin_id" in msg["error"], msg)
        # недопустимая ВПП приёма
        await ws.send(json.dumps({"setTask": dict(TASK_PAYLOAD_FULL, VPPin_id=5)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про VPPin_id",
              "error" in msg and "VPPin_id" in msg["error"], msg)
        # Refueling=0 с номером ВПП взлёта вместо "FF"
        await ws.send(json.dumps({"setTask": dict(
            TASK_PAYLOAD_FULL, VPPout_id=1, Refueling=0, CargoPresent=0, basket_id=None)}))
        msg = await recv_snapshot(ws, 5)
        check('ошибка «VPPout_id должен быть "FF", если Refueling = 0»',
              "error" in msg and "FF" in msg["error"], msg)
        # CargoPresent=1 при Refueling=0 — противоречие протокола
        await ws.send(json.dumps({"setTask": dict(
            TASK_PAYLOAD_FULL, Refueling=0, CargoPresent=1)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про CargoPresent при Refueling=0",
              "error" in msg and "CargoPresent" in msg["error"], msg)
        # CargoPresent=1 без basket_id
        payload = {key: value for key, value in TASK_PAYLOAD_FULL.items()
                   if key != "basket_id"}
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про обязательный basket_id",
              "error" in msg and "basket_id" in msg["error"], msg)
        # CargoPresent=0 с basket_id — должен быть null
        await ws.send(json.dumps({"setTask": dict(
            TASK_PAYLOAD_FULL, VPPout_id="FF", Refueling=0, CargoPresent=0)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка «basket_id должен быть null, если CargoPresent = 0»",
              "error" in msg and "basket_id" in msg["error"], msg)
        # недопустимое значение CargoFromBVS
        await ws.send(json.dumps({"setTask": dict(TASK_PAYLOAD_FULL, CargoFromBVS=2)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про CargoFromBVS",
              "error" in msg and "CargoFromBVS" in msg["error"], msg)
        # ни одна постановка не началась
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("после негативных постановок: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))

        # 3. Полный цикл: CargoFromBVS=1, Refueling=1, CargoPresent=1,
        #    VPPin_id=1 (шаги 1-12 по ВПП1), VPPout_id=2 (шаги 19-27 по ВПП2)
        print(f"\n3) Полный цикл (все ветки пройдены): {len(SEQUENCE_FULL)} шагов, "
              f"около {len(SEQUENCE_FULL) * STEP_INTERVAL_SEC / 60:.0f} мин")
        table = step_rover_table(TASK_PAYLOAD_FULL["VPPin_id"], TASK_PAYLOAD_FULL["VPPout_id"])
        charges = await run_task4_cycle(ws, TASK_PAYLOAD_FULL, SEQUENCE_FULL, table)

        # после финала: задача остаётся в списке, авто-снапшота tasks [] нет
        print("   после финала: задача остаётся в списке, авто-снапшота нет; "
              f"снятие finish -> tasks [] и {QUIET_SEC:.0f} с тишины")
        no_auto_msgs = await collect_for(ws, 5.0)
        check("после финального шага нет автоматического снапшота tasks []",
              no_auto_msgs == [], no_auto_msgs)
        # getStatus: завершённая задача в списке на финальном шаге 29
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        tp = task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus: завершённая задача в списке на шаге 29, ровер idle",
              tp is not None and tp.get("currentStep") == FINAL_STEP
              and status.get("state") == "idle"
              and status.get("charge") == charges[-1], msg)
        # снятие — единственный способ очистить список: снапшот tasks []
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD_FULL["task_id"], "taskNum": 4, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("по finish пришёл снапшот tasks [], ровер idle, заряд зафиксирован",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == charges[-1], msg)
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

    # 4. Короткий цикл: CargoFromBVS=0, Refueling=0, CargoPresent=0
    print("\n4) Короткий цикл (CargoFromBVS=0, Refueling=0): "
          "шаги 0,1,10-17,29, VPPout_id='FF', basket_id null")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("подписка перед коротким циклом: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))
        table = step_rover_table(TASK_PAYLOAD_SHORT["VPPin_id"], TASK_PAYLOAD_SHORT["VPPout_id"])
        await run_task4_cycle(ws, TASK_PAYLOAD_SHORT, SEQUENCE_SHORT, table)
        # завершённая задача остаётся в списке: снимаем finish — tasks []
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD_SHORT["task_id"], "taskNum": 4, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("снятие после короткого цикла: tasks [], ровер idle",
              msg.get("tasks") == [] and status.get("state") == "idle", msg)

        # 5. Смешанный цикл: CargoFromBVS=0, Refueling=1, CargoPresent=0,
        #    VPPin_id=2 (скобочная навигация шагов 1-12), VPPout_id=1
        print("\n5) Смешанный цикл (CargoFromBVS=0, Refueling=1, CargoPresent=0): "
              "шаги 0,1,10,11,12,18,19,20,28,29; навигация по ВПП2 приёма")
        table = step_rover_table(TASK_PAYLOAD_MIX["VPPin_id"], TASK_PAYLOAD_MIX["VPPout_id"])
        await run_task4_cycle(ws, TASK_PAYLOAD_MIX, SEQUENCE_MIX, table)
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD_MIX["task_id"], "taskNum": 4, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("снятие после смешанного цикла: tasks [], ровер idle",
              msg.get("tasks") == [] and status.get("state") == "idle", msg)

        # 6. Снятие во время ожидания подтверждения (шаг 2)
        print("\n6) Снятие задачи 4 по finish во время ожидания подтверждения (шаг 2)")
        table = step_rover_table(TASK_PAYLOAD_FULL["VPPin_id"], TASK_PAYLOAD_FULL["VPPout_id"])
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD_FULL}))
        msg = await recv_snapshot(ws, 5)
        check_task4_state("шаг 0", msg, 0, busy=True, charge=CHARGE_FULL,
                          payload=TASK_PAYLOAD_FULL, table=table)
        # шаг 1 проходит сам; на шаге 2 — стоп в ожидании оператора
        while True:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            if tp is not None and tp.get("currentStep") == 2:
                break
        check_task4_state("шаг 2: ожидание подтверждения", msg, 2, busy=True,
                          payload=TASK_PAYLOAD_FULL, table=table)
        # окно без перехода: оператор подтверждение не присылает
        stall_msgs = await collect_for(ws, STALL_SEC)
        stalled = [m for m in stall_msgs
                   if task_progress(m) is None
                   or task_progress(m).get("currentStep") != 2]
        check(f"шаг 2: {STALL_SEC:.0f} с без подтверждения — нет перехода",
              not stalled, stalled)
        # снятие: флаг finish не требует полей постановки
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD_FULL["task_id"], "taskNum": 4, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        check("снятие не выдаёт аварийного сообщения (нет error)",
              "error" not in msg and "tasks" in msg, msg)
        status = rover_status(msg, ROVER_TASK)
        check("после снятия: tasks [], ровер idle, в АСС, без задачи",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("navigation") == 7 and status.get("task_id") is None, msg)
        # повторное снятие — no-op: окно тишины доказывает, что шаги
        # (переход с шага 2 после approved) и заряд остановлены
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD_FULL["task_id"], "taskNum": 4, "finish": True}}))
        print(f"тишина {QUIET_SEC:.0f} с после снятия: шаги и заряд не идут, "
              "повторный finish — no-op")
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (шаги и заряд остановлены)",
              quiet_msgs == [], quiet_msgs)
        # соединение живо: getStatus после снятия отвечает tasks []
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("getStatus после снятия: tasks []", msg.get("tasks") == [], msg.get("tasks"))

    # Итог: нарушения инвариантов во всех сообщениях теста
    print("\nИнварианты протокола во всех сообщениях теста")
    if violations:
        print(f"[FAIL] нарушения: {violations}")
    else:
        print("[OK] нарушений нет: аварий не было, R002 не менялся, "
              "шаги, заряд, ветки и подтверждения соответствуют протоколу")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
