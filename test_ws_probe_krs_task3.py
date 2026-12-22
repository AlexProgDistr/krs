"""Тестовый websocket-клиент для проверки заглушки КРС по задаче 3
«Подготовка БВС к вылету» (probe_for_server_v2.py, llm/info_krs_task3.md).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs_task3.md задачу 3 для
ровера R001: шаги 0-16 (totalSteps 17) с интервалом STEP_INTERVAL_SEC
(12 с). На шагах 3, 5, 10, 12 переход к следующему шагу стоит до
подтверждения оператора — команды setTask с флагом approved и
совпадающими task_id/taskNum. Ветка на шаге 7 зависит от CargoPresent:
0 — шаги 8-14 пропускаются (за шагом 7 следует шаг 15), 1 — полная
последовательность. Вариантов и ошибок у задачи 3 нет; поля weightedLoad
в taskProgress нет (оно присутствует только в задаче приёма груза).
taskAlarms и faults всегда пусты. Заряд батареи R001 — 100% в начале
задачи и -1% каждые CHARGE_INTERVAL_SEC (20 с) до её окончания. Завершённая
задача остаётся в списке: снапшот "tasks": [] автоматически не приходит —
только по снятию командой finish.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения): сценарии 6-9 выполняют задачи и к концу теста заряд
ровера R001 меньше 100. Каждый прогон — против свежезапущенного сервера.

Сценарии (llm/info_krs_task3.md):
1. getStatus:0            -> стартовый снапшот: tasks пуст, роверы R001/R002
                            idle, заряд 100, аварий нет
2. setTask без VPP_id     -> ошибка «Отсутствует поле», задача не началась
3. setTask VPP_id=5       -> ошибка про допустимые ВПП (1 или 2)
4. Refueling=0, CargoPresent=1 -> ошибка «CargoPresent всегда принимает 0,
                            если Refueling = 0»
5. approved без задачи    -> ошибка «Нет выполняемой задачи»
6. полный цикл            -> CargoPresent=1: шаги 0-16 каждые 12 с; таблица
                            navigation/lift/loaded; lift в taskProgress
                            только на шагах 3,4,6,11,12,13; weightedLoad
                            нет; на шаге 3 окно 15 с без перехода (ждёт
                            оператора); approved с чужим task_id и approved
                            на шаге без подтверждения -> error; повторный
                            setTask -> «Задача уже выполняется»; заряд
                            100 -> далее только -1 каждые 20 с; R002 не
                            меняется; финальный шаг 16 — последнее
                            сообщение (задача остаётся в списке)
7. после финала           -> задача остаётся в списке на шаге 16 (ровер
                            idle, заряд зафиксирован): авто-снапшота
                            tasks [] нет (окно 5 с), getStatus показывает
                            задачу; finish -> снапшот tasks [], затем
                            окно тишины (шаги и заряд остановлены)
8. короткий цикл          -> Refueling=0, CargoPresent=0: шаги 0-7, 15, 16
                            (шаги 8-14 пропущены), подтверждения на 3 и 5;
                            после цикла — снятие finish: снапшот tasks []
9. снятие на шаге 3       -> во время ожидания подтверждения finish:
                            tasks [], ровер idle, повторный finish — no-op,
                            тишина (шаги и заряд остановлены), getStatus жив
10. без Refueling         -> постановка без поля Refueling: ошибки нет,
                            задача ставится (шаг 0), в taskInput эха поле
                            заполнено значением по умолчанию (1)
"""

import asyncio
import json
import time

import websockets

URL = "ws://127.0.0.1:8000/api/v1/krs"

# Параметры заглушки (services/mock_krs.py)
STEP_INTERVAL_SEC = 12.0     # интервал перехода по шагам, с
CHARGE_INTERVAL_SEC = 20.0   # интервал уменьшения заряда, с
TOTAL_STEPS = 17             # шаги 0-16
FINAL_STEP = 16              # «Задача подготовки БВС к вылету окончена»
CHARGE_FULL = 100            # заряд в начале задачи, %

# Ровер, исполняющий задачу, и свободный ровер
ROVER_TASK = "R001"
ROVER_IDLE = "R002"

# taskInputPayload задачи 3 (llm/info_krs_task3.md)
TASK_PAYLOAD = {
    "task_id": "uuid-3",
    "taskNum": 3,
    "VPP_id": 1,
    "Refueling": 1,
    "CargoPresent": 1,
    "basket_id": "А-222",
}

# Постановка без необязательного поля Refueling (сценарий 10) и ожидаемый
# taskInput эха: отсутствующее поле заполнено значением по умолчанию (1)
TASK_PAYLOAD_NO_REFUELING = {key: value for key, value in TASK_PAYLOAD.items()
                            if key != "Refueling"}
TASK_PAYLOAD_NO_REFUELING_ECHO = dict(TASK_PAYLOAD_NO_REFUELING, Refueling=1)

# Последовательности шагов задачи 3: CargoPresent = 1 — полная,
# CargoPresent = 0 — шаги 8-14 пропускаются (за шагом 7 — шаг 15)
SEQUENCE_FULL = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
SEQUENCE_SHORT = [0, 1, 2, 3, 4, 5, 6, 7, 15, 16]

# Шаги, требующие подтверждения оператора (setTask с флагом approved)
APPROVAL_STEPS = (3, 5, 10, 12)

# Шаги, на которых ровер поднял рохлю (lift присутствует в taskProgress)
LIFT_STEPS = (3, 4, 6, 11, 12, 13)

# Таблица (navigation, lift, loaded) ровера R001 по шагам
# (llm/info_krs_task3.md)
STEP_ROVER = {
    0: (7, 0, 0),
    1: (21, 0, 0),
    2: (9, 0, 2),
    3: (9, 1, 1),
    4: (15, 1, 1),
    5: (1, 0, 0),
    6: (10, 1, 1),
    7: (36, 0, 0),
    8: (7, 0, 2),
    9: (34, 0, 2),
    10: (3, 0, 2),
    11: (3, 1, 2),
    12: (3, 1, 2),
    13: (3, 1, 0),
    14: (36, 0, 0),
    15: (7, 0, 0),
    16: (7, 0, 0),
}

# Описания шагов последовательности (llm/info_krs_task3.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера к месту хранения БВС",
    2: "Ровер у места хранения БВС. Забирает БВС",
    3: "Ожидание подтверждения оператора что ровер забрал БВС из места хранения БВС. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 3: Подготовка БВС к вылету»",
    4: "Перемещение БВС к МХГ",
    5: "БВС у МХГ. Ожидание окончания заправки. Для перехода к следующему шагу "
       "ждем подтверждения согласно описанному в пункте «Постановка и снятие задачи "
       "номер 3: Подготовка БВС к вылету»",
    6: "Перемещение ровера с БВС на ВПП",
    7: "БВС на ВПП. Перемещение ровера в МХЗ. (если CargoPresent = 0 далее шаг 15)",
    8: "Ровер в МХЗ. Ожидание получение груза ровером",
    9: "Перемещение ровера с грузом на ВПП",
    10: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
        "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 3: "
        "Подготовка БВС к вылету»",
    11: "Ровер поднимает рохлю",
    12: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
        "Для перехода к следующему шагу ждем подтверждения согласно описанному "
        "в пункте «Постановка и снятие задачи номер 3: Подготовка БВС к вылету»",
    13: "Ровер опускает рохлю.",
    14: "ПН на БВС. Рохля опущена. Перемещение ровера в МХЗ",
    15: "Ровер в МХЗ",
    16: "Задача подготовки БВС к вылету окончена",
}

# Допуски и окна ожидания
RECV_TIMEOUT_SEC = 16.0      # ожидание пуша: шаги каждые 12 с + запас
STEP_TOLERANCE_SEC = 2.0     # отклонение интервала шагов от STEP_INTERVAL_SEC
STALL_SEC = 15.0             # окно отсутствия перехода на шаге 3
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
    """Проверяет инварианты протокола КРС в одном снапшоте задачи 3.

    Аварий не бывает: taskAlarms и faults пусты, роверы исправны, заряд
    в 0-100%. Свободный ровер R002 не задействован: idle, заряд 100,
    находится в АСС. В taskProgress задачи 3 нет поля weightedLoad.
    """
    if "error" in msg:
        return  # сообщения об ошибках проверяются сценариями отдельно
    # формат снапшота
    if "tasks" not in msg or "rovers" not in msg:
        violations.append(f"нет ключей tasks/rovers: {list(msg)}")
        return
    # задача: границы полей, аварий нет, поля задачи 3
    tp = task_progress(msg)
    if tp is not None:
        step = tp.get("currentStep")
        if not (isinstance(step, int) and 0 <= step <= 16):
            violations.append(f"currentStep вне 0-16: {step}")
        if tp.get("taskAlarms") != []:
            violations.append(f"taskAlarms не пуст: {tp.get('taskAlarms')}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            violations.append(f"totalSteps != {TOTAL_STEPS}: {tp.get('totalSteps')}")
        if "weightedLoad" in tp:
            violations.append(f"в задаче 3 есть weightedLoad: {tp.get('weightedLoad')}")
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


def check_task3_state(desc: str, msg: dict, step: int, busy: bool,
                      charge: int | None = None, payload: dict | None = None) -> None:
    """Проверяет полный снапшот на заданном шаге задачи 3.

    :param desc:    описание проверки
    :param msg:     снапшот ответа getStatus
    :param step:    ожидаемый шаг задачи
    :param busy:    ожидаемый state ровера R001 (True — busy, False — idle)
    :param charge:  ожидаемый заряд R001 (None — не проверять)
    :param payload: ожидаемый taskInputPayload постановки (None — TASK_PAYLOAD)
    """
    if payload is None:
        payload = TASK_PAYLOAD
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
        # у задачи 3 нет поля weightedLoad (только в задаче приёма груза)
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
    navigation, lift, loaded = STEP_ROVER[step]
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

        # 2. setTask без обязательного поля VPP_id
        print("\n2) setTask без VPP_id: ошибка «Отсутствует поле», задача не началась")
        payload = {key: value for key, value in TASK_PAYLOAD.items() if key != "VPP_id"}
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле",
              "error" in msg and "Отсутствует поле VPP_id" in msg["error"], msg)
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("задача не началась: tasks пуст", msg.get("tasks") == [], msg.get("tasks"))

        # 3. setTask с недопустимой ВПП
        print("\n3) setTask с VPP_id=5: ошибка про допустимые ВПП (1 или 2)")
        await ws.send(json.dumps({"setTask": dict(TASK_PAYLOAD, VPP_id=5)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про VPP_id", "error" in msg and "VPP_id" in msg["error"], msg)

        # 4. Refueling=0 и CargoPresent=1 — противоречие протокола
        print("\n4) setTask Refueling=0, CargoPresent=1: ошибка «CargoPresent всегда 0»")
        await ws.send(json.dumps({"setTask": dict(TASK_PAYLOAD, Refueling=0, CargoPresent=1)}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про CargoPresent при Refueling=0",
              "error" in msg and "CargoPresent" in msg["error"], msg)

        # 5. Подтверждение без выполняемой задачи
        print("\n5) setTask с approved без выполняемой задачи: ошибка")
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 3, "approved": True}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка «Нет выполняемой задачи»",
              "error" in msg and "Нет выполняемой задачи" in msg["error"], msg)

        # 6. Полный цикл: CargoPresent=1, шаги 0-16, подтверждения 3/5/10/12
        print(f"\n6) Полный цикл задачи 3 (CargoPresent=1): {len(SEQUENCE_FULL)} шагов, "
              f"около {len(SEQUENCE_FULL) * STEP_INTERVAL_SEC / 60:.0f} мин")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task3_state("шаг 0 сразу после setTask: ровер busy, заряд 100",
                          msg, 0, busy=True, charge=CHARGE_FULL)

        # повторная постановка во время выполнения отклоняется
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check("повторный setTask отклонён",
              "error" in msg and "уже выполняется" in msg["error"], msg)

        # подтверждение с чужим task_id — ошибка, задача не сбита
        await ws.send(json.dumps({"setTask": {
            "task_id": "uuid-другой", "taskNum": 3, "approved": True}}))
        msg = await recv_snapshot(ws, 5)
        check("approved с чужим task_id отклонён",
              "error" in msg and "task_id" in msg["error"], msg)

        # approved на шаге 0: шаг не требует подтверждения
        await ws.send(approval_msg(TASK_PAYLOAD))
        msg = await recv_snapshot(ws, 5)
        check("approved на шаге 0 отклонён",
              "error" in msg and "не требует подтверждения" in msg["error"], msg)

        # цикл шагов: переходы каждые 12 с (после подтверждённых шагов —
        # 12 с от команды approved), на шагах 3, 5, 10, 12 ждём оператора
        step_times: dict[int, float] = {0: time.monotonic()}
        approval_times: dict[int, float] = {}
        charge_seen: list[int] = [CHARGE_FULL]
        last_step = 0
        while last_step != FINAL_STEP:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            step = tp["currentStep"] if tp else None
            # ход заряда: каждое новое значение — ровно -1 от предыдущего
            status = rover_status(msg, ROVER_TASK)
            if status["charge"] != charge_seen[-1]:
                if status["charge"] != charge_seen[-1] - 1:
                    violations.append(f"заряд скакнул: {charge_seen[-1]} -> {status['charge']}")
                charge_seen.append(status["charge"])
            if step == last_step:
                continue  # тик заряда: шаг не менялся
            # переход строго к следующему шагу последовательности
            expected = SEQUENCE_FULL[SEQUENCE_FULL.index(last_step) + 1]
            if step != expected:
                violations.append(f"лишний шаг: {last_step} -> {step}")
            step_times[step] = time.monotonic()
            check_task3_state(f"шаг {step}", msg, step, busy=(step != FINAL_STEP),
                              charge=charge_seen[-1])
            # интервал: 12 с от предыдущего шага либо от подтверждения
            origin = (approval_times[last_step] if last_step in APPROVAL_STEPS
                      else step_times[last_step])
            delta = step_times[step] - origin
            if abs(delta - STEP_INTERVAL_SEC) > STEP_TOLERANCE_SEC:
                violations.append(f"интервал {last_step}->{step}: {delta:.1f} с")
            last_step = step
            # шаги 3, 5, 10, 12: переход стоит до подтверждения оператора
            if step in APPROVAL_STEPS:
                if step == 3:
                    # окно без перехода доказывает ожидание оператора:
                    # без approved заглушка не уходит с шага 3 (могут
                    # приходить только тики заряда с тем же шагом)
                    stall_msgs = await collect_for(ws, STALL_SEC)
                    stalled = [m for m in stall_msgs
                               if task_progress(m) is None
                               or task_progress(m).get("currentStep") != 3]
                    check(f"шаг 3: {STALL_SEC:.0f} с без подтверждения — нет перехода",
                          not stalled, stalled)
                    # тики заряда внутри окна учитываются в ходе заряда
                    for m in stall_msgs:
                        stalled_charge = rover_status(m, ROVER_TASK)["charge"]
                        if stalled_charge != charge_seen[-1]:
                            if stalled_charge != charge_seen[-1] - 1:
                                violations.append(
                                    f"заряд скакнул: {charge_seen[-1]} -> {stalled_charge}")
                            charge_seen.append(stalled_charge)
                await ws.send(approval_msg(TASK_PAYLOAD))
                approval_times[step] = time.monotonic()
        check("ход заряда: 100 -> 99 -> ... без скачков",
              charge_seen == list(range(CHARGE_FULL, charge_seen[-1] - 1, -1)), charge_seen)

        # 7. После финала: задача остаётся в списке, авто-снапшота tasks []
        #    нет; снапшот tasks [] приходит только по снятию (finish)
        print(f"\n7) После финала: задача остаётся в списке, авто-снапшота нет; "
              f"снятие finish -> tasks [] и {QUIET_SEC:.0f} с тишины")
        # нет автоматического снапшота tasks [] после финального шага
        no_auto_msgs = await collect_for(ws, 5.0)
        check("после финального шага нет автоматического снапшота tasks []",
              no_auto_msgs == [], no_auto_msgs)
        # getStatus: завершённая задача в списке на финальном шаге 16
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        tp = task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus: завершённая задача в списке на шаге 16, ровер idle",
              tp is not None and tp.get("currentStep") == FINAL_STEP
              and status.get("state") == "idle"
              and status.get("charge") == charge_seen[-1], msg)
        # снятие — единственный способ очистить список: снапшот tasks []
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 3, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("по finish пришёл снапшот tasks [], ровер idle, заряд зафиксирован",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == charge_seen[-1], msg)
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

    # 8. Короткий цикл: Refueling=0, CargoPresent=0 — шаги 8-14 пропущены
    print("\n8) Короткий цикл (Refueling=0, CargoPresent=0): шаги 0-7, 15, 16")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("подписка перед коротким циклом: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))
        payload = dict(TASK_PAYLOAD, Refueling=0, CargoPresent=0)
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check_task3_state("шаг 0: ровер busy, заряд снова 100",
                          msg, 0, busy=True, charge=CHARGE_FULL, payload=payload)
        steps_seen = [0]
        last_step = 0
        while last_step != FINAL_STEP:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            step = tp["currentStep"] if tp else None
            if step == last_step:
                continue
            expected = SEQUENCE_SHORT[SEQUENCE_SHORT.index(last_step) + 1]
            if step != expected:
                violations.append(f"короткий цикл: лишний шаг {last_step} -> {step}")
            steps_seen.append(step)
            check_task3_state(f"шаг {step}", msg, step, busy=(step != FINAL_STEP),
                              payload=payload)
            last_step = step
            if step in APPROVAL_STEPS:
                await ws.send(approval_msg(payload))
        check("последовательность короткого цикла (шаги 8-14 пропущены)",
              steps_seen == SEQUENCE_SHORT, steps_seen)
        # завершённая задача остаётся в списке: снимаем её finish —
        # снапшот tasks [] (следующему сценарию нужен пустой список)
        await ws.send(json.dumps({"setTask": {
            "task_id": payload["task_id"], "taskNum": 3, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("снятие после короткого цикла: tasks [], ровер idle",
              msg.get("tasks") == [] and status.get("state") == "idle", msg)

        # 9. Снятие во время ожидания подтверждения (шаг 3)
        print("\n9) Снятие задачи 3 по finish во время ожидания подтверждения (шаг 3)")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task3_state("шаг 0", msg, 0, busy=True, charge=CHARGE_FULL)
        # шаги 1 и 2 проходят сами; на шаге 3 — стоп в ожидании оператора
        while True:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            if tp is not None and tp.get("currentStep") == 3:
                break
        check_task3_state("шаг 3: ожидание подтверждения", msg, 3, busy=True)
        # окно без перехода: оператор подтверждение не присылает
        await collect_for(ws, STALL_SEC)
        # снятие: флаг finish не требует полей постановки
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 3, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        check("снятие не выдаёт аварийного сообщения (нет error)",
              "error" not in msg and "tasks" in msg, msg)
        status = rover_status(msg, ROVER_TASK)
        check("после снятия: tasks [], ровер idle, в АСС, без задачи",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("navigation") == 7 and status.get("task_id") is None, msg)

        # повторное снятие — no-op: окно тишины доказывает, что шаги
        # (переход с шага 3 после approved) и заряд остановлены
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 3, "finish": True}}))
        print(f"тишина {QUIET_SEC:.0f} с после снятия: шаги и заряд не идут, "
              "повторный finish — no-op")
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (шаги и заряд остановлены)",
              quiet_msgs == [], quiet_msgs)

        # соединение живо: getStatus после снятия отвечает tasks []
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("getStatus после снятия: tasks []", msg.get("tasks") == [], msg.get("tasks"))

        # 10. Постановка без необязательного поля Refueling
        print("\n10) setTask без Refueling: поле необязательное, ошибки нет")
        payload = TASK_PAYLOAD_NO_REFUELING
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check_task3_state("шаг 0 без Refueling в payload: задача поставлена",
                          msg, 0, busy=True, charge=CHARGE_FULL,
                          payload=TASK_PAYLOAD_NO_REFUELING_ECHO)
        # снимаем задачу, чтобы вернуть заглушку в исходное состояние
        await ws.send(json.dumps({"setTask": {
            "task_id": payload["task_id"], "taskNum": 3, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        check("снятие после постановки без Refueling: tasks []",
              msg.get("tasks") == [], msg.get("tasks"))

    # Итог: нарушения инвариантов во всех сообщениях теста
    print("\nИнварианты протокола во всех сообщениях теста")
    if violations:
        print(f"[FAIL] нарушения: {violations}")
    else:
        print("[OK] нарушений нет: аварий не было, R002 не менялся, "
              "шаги, заряд и подтверждения соответствуют протоколу")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
