"""Тестовый websocket-клиент для проверки заглушки КРС по задаче 2
«Выдача груза из МХЗ (на площадку)» (probe_for_server_v2.py,
llm/info_krs_task2.md).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs_task2.md задачу 2 для
ровера R001: шаги 0-7 (totalSteps 8) с интервалом STEP_INTERVAL_SEC
(12 с). По умолчанию груз в ячейке хранения есть (в payload нет поля
выбора ветки): последовательность 0-1-2-3-4-5-7, шаг 5 ведёт сразу к
финальному шагу 7, аварийный шаг 6 (груз отсутствует — сообщение в СВП)
не достигается. Служебный task_id "12121" (TASK2_EMPTY_ID заглушки)
имитирует пустую ячейку: последовательность 0-1-6-7 — шаг 6
«Формирование сообщение в СВП», ошибки error в сокет при этом нет
(сообщение уходит в СВП, а не клиенту). Подтверждений оператора у
задачи 2 нет: approved на любом шаге — ошибка. Взвешивания нет: поля
weightedLoad в taskProgress нет (оно присутствует только в задаче приёма
груза в АСС). lift в taskProgress — на шагах 2, 3, 4 нормальной
последовательности (ровер поднял рохлю). taskAlarms и faults всегда
пусты. Заряд батареи R001 — 100% в начале задачи и -1% каждые
CHARGE_INTERVAL_SEC (20 с) до её окончания. Завершённая задача остаётся
в списке: снапшот "tasks": [] автоматически не приходит — только по
снятию командой finish.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения): сценарии 4-7 выполняют задачи и к концу теста заряд
ровера R001 меньше 100. Каждый прогон — против свежезапущенного сервера.

Сценарии (llm/info_krs_task2.md):
1. getStatus:0            -> стартовый снапшот: tasks пуст, роверы R001/R002
                            idle, заряд 100, аварий нет
2. setTask без basket_id -> ошибка «Отсутствует поле», задача не началась
3. setTask без task_id   -> ошибка «Отсутствует поле», задача не началась
4. полный цикл           -> шаги 0-1-2-3-4-5-7 каждые 12 с (шаг 6 не
                            проходится); таблица navigation/lift/loaded;
                            lift в taskProgress только на шагах 2, 3, 4;
                            weightedLoad нет; повторный setTask -> «Задача
                            уже выполняется»; approved на шаге 0 -> error
                            «не требует подтверждения»; заряд 100 -> далее
                            только -1 каждые 20 с; R002 не меняется;
                            финальный шаг 7 — последнее сообщение (задача
                            остаётся в списке)
5. после финала           -> задача остаётся в списке на шаге 7 (ровер
                            idle, заряд зафиксирован): авто-снапшота
                            tasks [] нет (окно 5 с), getStatus показывает
                            задачу; finish -> снапшот tasks [], затем
                            окно тишины (шаги и заряд остановлены)
6. снятие на середине      -> во время шага 3 finish: tasks [], ровер
                            idle, повторный finish — no-op, тишина
                            (шаги и заряд остановлены), getStatus жив
7. вариант «груз           -> setTask с task_id "12121": шаги 0-1-6-7,
   отсутствует»               шаг 6 «Формирование сообщение в СВП», без
                            lift и weightedLoad, ошибки в сокет нет;
                            снятие finish -> tasks []
"""

import asyncio
import json
import time

import websockets

URL = "ws://127.0.0.1:8000/api/v1/krs"

# Параметры заглушки (services/mock_krs.py)
STEP_INTERVAL_SEC = 12.0     # интервал перехода по шагам, с
CHARGE_INTERVAL_SEC = 20.0   # интервал уменьшения заряда, с
TOTAL_STEPS = 8              # шаги 0-7
FINAL_STEP = 7               # «Задача выдачи груза из МХЗ окончена»
CHARGE_FULL = 100            # заряд в начале задачи, %

# Ровер, исполняющий задачу, и свободный ровер
ROVER_TASK = "R001"
ROVER_IDLE = "R002"

# taskInputPayload задачи 2 (llm/info_krs_task2.md)
TASK_PAYLOAD = {
    "task_id": "uuid-2",
    "taskNum": 2,
    "basket_id": "А-222",
}

# Последовательность шагов задачи 2: груз в ячейке есть — нормальный
# путь 0-1-2-3-4-5-7 (шаг 5 ведёт сразу к шагу 7, шаг 6 не проходится)
SEQUENCE = [0, 1, 2, 3, 4, 5, 7]

# Вариант «груз отсутствует»: служебный task_id "12121" (TASK2_EMPTY_ID
# заглушки) имитирует пустую ячейку — шаг 1 уходит на шаг 6 «Формирование
# сообщение в СВП», последовательность 0-1-6-7 (шаги 2-5 пропущены)
TASK_PAYLOAD_EMPTY = dict(TASK_PAYLOAD, task_id="12121")
SEQUENCE_EMPTY = [0, 1, 6, 7]

# Шаги, на которых ровер поднял рохлю (lift присутствует в taskProgress)
LIFT_STEPS = (2, 3, 4)

# Таблица (navigation, lift, loaded) ровера R001 по шагам
# (llm/info_krs_task2.md): navigation — 7 ровер в АСС, 22 движение
# от АСС на площадку ППВГ, 25 движение от площадки ППВГ в АСС
STEP_ROVER = {
    0: (7, 0, 0),
    1: (7, 0, 0),
    2: (7, 1, 2),
    3: (22, 1, 2),
    4: (25, 1, 0),
    5: (7, 0, 0),
    6: (7, 0, 0),
    7: (7, 0, 0),
}

# Описания шагов последовательности (llm/info_krs_task2.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Проверка наличия груза в ячейке хранения. Если груз отсутствует то далее шаг 6",
    2: "Ровер получает груз от автоматизированной складской системы (АСС)",
    3: "Перемещение ровера на площадку приёма и выдачи груза",
    4: "Груз на площадке приёма и выдачи груза. Перемещение ровера в МХЗ",
    5: "Ровер в МХЗ. Груз выдан. Следующий шаг 7",
    6: "Формирование сообщение в СВП (о выдаче груза или его отсутствия в ячейке)",
    7: "Задача выдачи груза из МХЗ окончена",
}

# Допуски и окна ожидания
RECV_TIMEOUT_SEC = 16.0      # ожидание пуша: шаги каждые 12 с + запас
STEP_TOLERANCE_SEC = 2.0     # отклонение интервала шагов от STEP_INTERVAL_SEC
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
    """Проверяет инварианты протокола КРС в одном снапшоте задачи 2.

    Аварий не бывает: taskAlarms и faults пусты, роверы исправны, заряд
    в 0-100%. Свободный ровер R002 не задействован: idle, заряд 100,
    находится в АСС. В taskProgress задачи 2 нет поля weightedLoad
    (оно присутствует только в задаче приёма груза в АСС).
    """
    if "error" in msg:
        return  # сообщения об ошибках проверяются сценариями отдельно
    # формат снапшота
    if "tasks" not in msg or "rovers" not in msg:
        violations.append(f"нет ключей tasks/rovers: {list(msg)}")
        return
    # задача: границы полей, аварий нет, поля задачи 2
    tp = task_progress(msg)
    if tp is not None:
        step = tp.get("currentStep")
        if not (isinstance(step, int) and 0 <= step <= 7):
            violations.append(f"currentStep вне 0-7: {step}")
        if tp.get("taskAlarms") != []:
            violations.append(f"taskAlarms не пуст: {tp.get('taskAlarms')}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            violations.append(f"totalSteps != {TOTAL_STEPS}: {tp.get('totalSteps')}")
        if "weightedLoad" in tp:
            violations.append(f"в задаче 2 есть weightedLoad: {tp.get('weightedLoad')}")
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


def check_task2_state(desc: str, msg: dict, step: int, busy: bool,
                      charge: int | None = None, payload: dict | None = None) -> None:
    """Проверяет полный снапшот на заданном шаге задачи 2.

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
        # у задачи 2 нет поля weightedLoad (только в задаче приёма груза)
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

        # 2. setTask без обязательного поля basket_id
        print("\n2) setTask без basket_id: ошибка «Отсутствует поле», задача не началась")
        payload = {key: value for key, value in TASK_PAYLOAD.items() if key != "basket_id"}
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле",
              "error" in msg and "Отсутствует поле basket_id" in msg["error"], msg)
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("задача не началась: tasks пуст", msg.get("tasks") == [], msg.get("tasks"))

        # 3. setTask без обязательного поля task_id
        print("\n3) setTask без task_id: ошибка «Отсутствует поле», задача не началась")
        payload = {key: value for key, value in TASK_PAYLOAD.items() if key != "task_id"}
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле",
              "error" in msg and "Отсутствует поле task_id" in msg["error"], msg)
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("задача не началась: tasks пуст", msg.get("tasks") == [], msg.get("tasks"))

        # 4. Полный цикл: груз в ячейке есть — шаги 0-1-2-3-4-5-7
        print(f"\n4) Полный цикл задачи 2: {len(SEQUENCE)} шагов, "
              f"около {len(SEQUENCE) * STEP_INTERVAL_SEC / 60:.0f} мин")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task2_state("шаг 0 сразу после setTask: ровер busy, заряд 100",
                          msg, 0, busy=True, charge=CHARGE_FULL)

        # повторная постановка во время выполнения отклоняется
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check("повторный setTask отклонён",
              "error" in msg and "уже выполняется" in msg["error"], msg)

        # approved на шаге 0: у задачи 2 нет шагов с подтверждением
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 2, "approved": True}}))
        msg = await recv_snapshot(ws, 5)
        check("approved на шаге 0 отклонён (у задачи 2 нет подтверждений)",
              "error" in msg and "не требует подтверждения" in msg["error"], msg)

        # цикл шагов: переходы каждые 12 с, шаг 6 не проходится
        step_times: dict[int, float] = {0: time.monotonic()}
        charge_seen: list[int] = [CHARGE_FULL]
        steps_seen = [0]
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
            expected = SEQUENCE[SEQUENCE.index(last_step) + 1]
            if step != expected:
                violations.append(f"лишний шаг: {last_step} -> {step}")
            step_times[step] = time.monotonic()
            delta = step_times[step] - step_times[last_step]
            if abs(delta - STEP_INTERVAL_SEC) > STEP_TOLERANCE_SEC:
                violations.append(f"интервал {last_step}->{step}: {delta:.1f} с")
            check_task2_state(f"шаг {step}", msg, step, busy=(step != FINAL_STEP),
                              charge=charge_seen[-1])
            steps_seen.append(step)
            last_step = step
        check("последовательность задачи 2 (шаг 6 не проходится)",
              steps_seen == SEQUENCE, steps_seen)
        check("ход заряда: 100 -> 99 -> ... без скачков",
              charge_seen == list(range(CHARGE_FULL, charge_seen[-1] - 1, -1)), charge_seen)

        # 5. После финала: задача остаётся в списке, авто-снапшота tasks []
        #    нет; снапшот tasks [] приходит только по снятию (finish)
        print(f"\n5) После финала: задача остаётся в списке, авто-снапшота нет; "
              f"снятие finish -> tasks [] и {QUIET_SEC:.0f} с тишины")
        # нет автоматического снапшота tasks [] после финального шага
        no_auto_msgs = await collect_for(ws, 5.0)
        check("после финального шага нет автоматического снапшота tasks []",
              no_auto_msgs == [], no_auto_msgs)
        # getStatus: завершённая задача в списке на финальном шаге 7
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        tp = task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus: завершённая задача в списке на шаге 7, ровер idle",
              tp is not None and tp.get("currentStep") == FINAL_STEP
              and status.get("state") == "idle"
              and status.get("charge") == charge_seen[-1], msg)
        # снятие — единственный способ очистить список: снапшот tasks []
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 2, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("по finish пришёл снапшот tasks [], ровер idle, заряд зафиксирован",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == charge_seen[-1], msg)
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

        # 6. Снятие на середине задачи (шаг 3): finish -> tasks [], ровер
        #    idle; повторный finish — no-op; getStatus жив
        print("\n6) Снятие задачи 2 по finish на середине (шаг 3)")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task2_state("шаг 0", msg, 0, busy=True, charge=CHARGE_FULL)
        # шаги 1 и 2 проходят сами; снимаем на шаге 3 (середина пути)
        while True:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            if tp is not None and tp.get("currentStep") == 3:
                break
        check_task2_state("шаг 3: снятие до перехода", msg, 3, busy=True)
        # снятие: флаг finish не требует полей постановки
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 2, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        check("снятие не выдаёт аварийного сообщения (нет error)",
              "error" not in msg and "tasks" in msg, msg)
        status = rover_status(msg, ROVER_TASK)
        check("после снятия: tasks [], ровер idle, в АСС, без задачи",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("navigation") == 7 and status.get("task_id") is None, msg)

        # повторное снятие — no-op: окно тишины доказывает, что шаги
        # и заряд остановлены
        await ws.send(json.dumps({"setTask": {
            "task_id": TASK_PAYLOAD["task_id"], "taskNum": 2, "finish": True}}))
        print(f"тишина {QUIET_SEC:.0f} с после снятия: шаги и заряд не идут, "
              "повторный finish — no-op")
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (шаги и заряд остановлены)",
              quiet_msgs == [], quiet_msgs)

        # соединение живо: getStatus после снятия отвечает tasks []
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("getStatus после снятия: tasks []", msg.get("tasks") == [], msg.get("tasks"))

    # 7. Вариант «груз отсутствует»: служебный task_id "12121" — шаги 0-1-6-7
    print("\n7) Вариант «груз отсутствует»: setTask с task_id '12121' — шаги 0-1-6-7")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("подписка перед вариантом: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))
        payload = TASK_PAYLOAD_EMPTY
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check_task2_state("шаг 0: ровер busy, заряд снова 100", msg, 0,
                          busy=True, charge=CHARGE_FULL, payload=payload)
        # цикл шагов: шаг 1 уходит на шаг 6, шаги 2-5 пропущены
        step_times: dict[int, float] = {0: time.monotonic()}
        steps_seen = [0]
        last_step = 0
        while last_step != FINAL_STEP:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            step = tp["currentStep"] if tp else None
            if step == last_step:
                continue  # тик заряда: шаг не менялся
            expected = SEQUENCE_EMPTY[SEQUENCE_EMPTY.index(last_step) + 1]
            if step != expected:
                violations.append(f"вариант '12121': лишний шаг {last_step} -> {step}")
            step_times[step] = time.monotonic()
            delta = step_times[step] - step_times[last_step]
            if abs(delta - STEP_INTERVAL_SEC) > STEP_TOLERANCE_SEC:
                violations.append(
                    f"вариант '12121': интервал {last_step}->{step}: {delta:.1f} с")
            check_task2_state(f"шаг {step}", msg, step, busy=(step != FINAL_STEP),
                              payload=payload)
            steps_seen.append(step)
            last_step = step
        check("последовательность варианта «груз отсутствует» (шаги 2-5 пропущены)",
              steps_seen == SEQUENCE_EMPTY, steps_seen)
        # снимаем задачу, возвращая заглушку в исходное состояние
        await ws.send(json.dumps({"setTask": {
            "task_id": payload["task_id"], "taskNum": 2, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("снятие после варианта: tasks [], ровер idle",
              msg.get("tasks") == [] and status.get("state") == "idle", msg)

    # Итог: нарушения инвариантов во всех сообщениях теста
    print("\nИнварианты протокола во всех сообщениях теста")
    if violations:
        print(f"[FAIL] нарушения: {violations}")
    else:
        print("[OK] нарушений нет: аварий не было, R002 не менялся, "
              "шаги и заряд соответствуют протоколу, шаг 6 проходится "
              "только в варианте '12121'")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())