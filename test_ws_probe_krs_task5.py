"""Тестовый websocket-клиент для проверки заглушки КРС по задаче 5
«Проведение очистки территории» (probe_for_server_v2.py,
llm/info_krs_task5.md).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs_task5.md задачу 5 для
ровера очистки R002: шаги 0-4 (totalSteps 5); шаг 2 «Выполняется очистка
территории» проходит по одному разу на каждую зону из списка zones
постановки — на обработку одной зоны закладывается
ZONE_CLEAN_INTERVAL_SEC (12 с). navigation ровера на шаге 2 — номер
текущей зоны очистки, на остальных шагах — 6 (база МХЗ ворота 2);
lift и loaded всегда 0 (поля lift в taskProgress нет). В taskProgress
поле zones — полный каталог из 7 зон (3, 4, 9, 26, 27, 28, 29) со
статусами: 0 — зона не указана в постановке, 1 — в очереди, 2 — идёт
очистка, 3 — выполнено (после шага 2 все зоны списка выполнены).
task_id в payload необязательный (в примерах протокола отсутствует):
при постановке без него task_id ровера — null, taskInput возвращается
как есть. Вариантов, ошибок, взвешивания и подтверждений оператора нет;
taskAlarms и faults всегда пусты. Заряд батареи R002 — 100% в начале
задачи и -1% каждые CHARGE_INTERVAL_SEC (20 с) до её окончания.
Завершённая задача остаётся в списке: снапшот "tasks": [] автоматически
не приходит — только по снятию командой finish.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения): сценарии 3-5 выполняют задачи и к концу теста заряд
ровера R002 меньше 100. Каждый прогон — против свежезапущенного сервера.

Сценарии (llm/info_krs_task5.md):
1. getStatus:0         -> стартовый снапшот: tasks пуст, роверы R001/R002
                          idle, заряд 100, аварий нет
2. валидация payload  -> 6 негативных постановок: без zones, zones = [],
                          zones = "abc" (не список), zones = [99]
                          (неизвестная зона), zones = [4, 4] (повтор),
                          taskNum = 2 (неподдерживаемая задача) — каждая
                          отклоняется, задача не начинается
3. полный цикл        -> zones = [4, 26, 28] (без task_id): шаги
                          0-1-2-2-2-3-4; на проходах шага 2 navigation
                          ровера 4 -> 26 -> 28; каталог зон: 4/26/28
                          «в очереди» (шаги 0-1), затем «идёт очистка»/
                          «выполнено» по проходам, после шага 2 все зоны
                          списка выполнены; интервал переходов и очистки
                          зоны ~12 с; заряд 100 -> далее только -1 каждые
                          20 с; R001 не меняется; после финала задача
                          остаётся в списке (авто-снапшота нет),
                          повторная постановка отклоняется; finish ->
                          tasks [] и окно тишины
4. цикл одной зоны     -> zones = [3] (с task_id "uuid-5"): шаги 0-1-2-3-4;
                          navigation на шаге 2 = 3; task_id ровера
                          "uuid-5"; после цикла finish -> tasks []
5. снятие на шаге 2   -> во время очистки первой зоны из [27, 29] finish:
                          tasks [], ровер idle (в АСС), повторный finish —
                          no-op, тишина (шаги и заряд остановлены),
                          getStatus жив
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/krs"

# Параметры заглушки (services/mock_krs.py)
STEP_INTERVAL_SEC = 12.0     # интервал перехода по шагам, с
CHARGE_INTERVAL_SEC = 20.0   # интервал уменьшения заряда, с
ZONE_CLEAN_INTERVAL_SEC = 12.0  # время очистки одной зоны, с
TOTAL_STEPS = 5              # шаги 0-4
FINAL_STEP = 4               # «Ровер в МХЗ ворота 2. Очистка завершена»
CLEAN_STEP = 2               # шаг очистки: по одному проходу на каждую зону
CHARGE_FULL = 100            # заряд в начале задачи, %

# Ровер, исполняющий задачу 5 (ровер очистки), и свободный ровер
ROVER_TASK = "R002"
ROVER_IDLE = "R001"

# Полный каталог зон очистки (7 зон протокола)
ALL_ZONES = (3, 4, 9, 26, 27, 28, 29)

# Статусы зон в taskProgress (llm/info_krs_task5.md)
ZONE_NOT_QUEUED = 0  # зона не указана в списке zones постановки
ZONE_QUEUED = 1      # указана, но ровер до неё ещё не доехал
ZONE_CLEANING = 2    # ровер очищает зону
ZONE_DONE = 3         # ровер очистил зону

# navigation ровера вне шага 2: база МХЗ ворота 2
NAV_MHZ_GATE2 = 6

# taskInputPayload задачи 5 (llm/info_krs_task5.md): task_id необязательный
# полный цикл: три зоны очистки, payload как в примере протокола (без task_id)
TASK_PAYLOAD_FULL = {
    "taskNum": 5,
    "zones": [4, 26, 28],
}
# цикл одной зоны: с task_id (проверка, что поле сохраняется)
TASK_PAYLOAD_SINGLE = {
    "task_id": "uuid-5",
    "taskNum": 5,
    "zones": [3],
}
# цикл для снятия на шаге 2: две зоны
TASK_PAYLOAD_CANCEL = {
    "taskNum": 5,
    "zones": [27, 29],
}

# Последовательности шагов: шаг 2 повторяется по одному разу на каждую
# зону списка zones (на обработку одной зоны 12 с)
SEQUENCE_FULL = [0, 1, 2, 2, 2, 3, 4]
SEQUENCE_SINGLE = [0, 1, 2, 3, 4]
SEQUENCE_CANCEL = [0, 1, 2, 2, 3, 4]

# Описания шагов задачи 5 (llm/info_krs_task5.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Выезд ровера очистки с базы МХЗ ворота 2",
    2: "Выполняется очистка территории. Если в объекте taskInputPayload в ключе zones "
       "указано несколько зон очистки, то при завершении очистки одной зоны следует "
       "перейти к очистке следующей до окончания списка зон очистки. После завершения "
       "всего списка переход к шагу 3",
    3: "Возврат ровера очистки в МХЗ ворота 2",
    4: "Ровер в МХЗ ворота 2. Очистка завершена",
}

# Допуски и окна ожидания
RECV_TIMEOUT_SEC = 16.0   # ожидание пуша: шаги каждые 12 с + запас
STEP_TOLERANCE_SEC = 3.0  # допуск на интервал перехода/очистки зоны
QUIET_SEC = 25.0          # окно тишины после финала/снятия (> CHARGE_INTERVAL_SEC)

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


def zones_catalog(task_zones: list[int], step: int | None,
                  passes: int) -> list[dict]:
    """Ожидаемый каталог зон в taskProgress — как в заглушке (_cleanup_zones).

    :param task_zones: список зон из taskInputPayload постановки
    :param step:       текущий шаг задачи (None — задача не выполняется)
    :param passes:     сколько раз применён шаг 2 (сколько зон начато)
    :return:           список {"zone": <номер>, "status": <0-3>} по каталогу
    """
    # сколько зон полностью очищено: на шаге 2 текущая зона ещё очищается
    done = passes - (1 if step == 2 else 0)
    catalog: list[dict] = []
    for zone in ALL_ZONES:
        if zone not in task_zones:
            status = ZONE_NOT_QUEUED
        else:
            index = task_zones.index(zone)
            if index < done:
                status = ZONE_DONE
            elif index == done and step == 2:
                status = ZONE_CLEANING
            else:
                status = ZONE_QUEUED
        catalog.append({"zone": zone, "status": status})
    return catalog


def expected_navigation(task_zones: list[int], step: int | None,
                         passes: int) -> int:
    """Ожидаемый navigation ровера-исполнителя (R002) на шаге задачи 5.

    На шаге 2 — номер текущей зоны очистки (зона с индексом passes - 1),
    на остальных шагах — 6 (база МХЗ ворота 2).

    :param task_zones: список зон из taskInputPayload постановки
    :param step:       текущий шаг задачи
    :param passes:     сколько раз применён шаг 2
    :return:           ожидаемое значение navigation
    """
    if step == 2:
        return task_zones[passes - 1]
    return NAV_MHZ_GATE2


def check_invariants(msg: dict) -> None:
    """Проверяет инварианты протокола КРС в одном снапшоте задачи 5.

    Аварий не бывает: taskAlarms и faults пусты, роверы исправны, заряд
    в 0-100%. Свободный ровер R001 не задействован: idle, заряд 100,
    находится в АСС. В taskProgress задачи 5 нет полей weightedLoad и
    lift, totalSteps = 5, currentStep в 0-4.
    """
    if "error" in msg:
        return  # сообщения об ошибках проверяются сценариями отдельно
    # формат снапшота
    if "tasks" not in msg or "rovers" not in msg:
        violations.append(f"нет ключей tasks/rovers: {list(msg)}")
        return
    # задача: границы полей, аварий нет, поля задачи 5
    tp = task_progress(msg)
    if tp is not None:
        step = tp.get("currentStep")
        if not (isinstance(step, int) and 0 <= step <= 4):
            violations.append(f"currentStep вне 0-4: {step}")
        if tp.get("taskAlarms") != []:
            violations.append(f"taskAlarms не пуст: {tp.get('taskAlarms')}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            violations.append(f"totalSteps != {TOTAL_STEPS}: {tp.get('totalSteps')}")
        if "weightedLoad" in tp:
            violations.append(f"в задаче 5 есть weightedLoad: {tp.get('weightedLoad')}")
        if "lift" in tp:
            violations.append(f"в задаче 5 есть lift: {tp.get('lift')}")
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
    # свободный ровер R001 не задействован задачей
    try:
        idle_status = rover_status(msg, ROVER_IDLE)
    except KeyError:
        return
    if (idle_status.get("charge") != CHARGE_FULL or idle_status.get("state") != "idle"
            or idle_status.get("navigation") != 7 or idle_status.get("task_id") is not None):
        violations.append(f"{ROVER_IDLE} изменился (должен быть idle в АСС с зарядом 100): {idle_status}")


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


def check_task5_state(desc: str, msg: dict, step: int, busy: bool,
                      payload: dict, passes: int,
                      charge: int | None = None) -> None:
    """Проверяет полный снапшот на заданном шаге/проходе задачи 5.

    :param desc:    описание проверки
    :param msg:     снапшот ответа getStatus
    :param step:    ожидаемый шаг задачи
    :param busy:    ожидаемый state ровера-исполнителя (True — busy, False — idle)
    :param payload: ожидаемый taskInputPayload постановки
    :param passes:  сколько раз применён шаг 2 (индекс текущей зоны = passes - 1)
    :param charge:  ожидаемый заряд ровера-исполнителя (None — не проверять)
    """
    problems: list[str] = []
    task_zones = payload["zones"]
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
        # у задачи 5 нет полей weightedLoad (только задача 1) и lift
        if "weightedLoad" in tp:
            problems.append(f"лишний ключ weightedLoad: {tp.get('weightedLoad')}")
        if "lift" in tp:
            problems.append(f"лишний ключ lift на шаге {step}: {tp.get('lift')}")
        # полный каталог зон со статусами по ходу очистки
        if tp.get("zones") != zones_catalog(task_zones, step, passes):
            problems.append(f"zones: {tp.get('zones')} "
                            f"(ожидался {zones_catalog(task_zones, step, passes)})")
        # taskInput возвращается как есть (task_id не добавляется и не теряется)
        task_input = msg.get("tasks", [{}])[0].get("taskInput")
        if task_input != payload:
            problems.append(f"taskInput: {task_input}")
    # ровер-исполнитель: навигация по шагу/проходу, рохля опущена, пустой
    try:
        status = rover_status(msg, ROVER_TASK)
    except KeyError as ex:
        problems.append(str(ex))
        status = {}
    navigation = expected_navigation(task_zones, step, passes)
    for key, value in (("navigation", navigation), ("lift", 0), ("loaded", 0)):
        if status.get(key) != value:
            problems.append(f"{key} у {ROVER_TASK}: {status.get(key)} (ожидалось {value})")
    if status.get("state") != ("busy" if busy else "idle"):
        problems.append(f"state у {ROVER_TASK}: {status.get('state')}")
    if busy:
        # task_id необязательный: null, если в постановке его нет
        if (status.get("task_id") != payload.get("task_id")
                or status.get("taskNum") != payload["taskNum"]):
            problems.append(f"задача у {ROVER_TASK}: {status.get('task_id')}, {status.get('taskNum')}")
    elif status.get("task_id") is not None or status.get("taskNum") != 0:
        problems.append(f"задача у {ROVER_TASK} не сброшена: {status.get('task_id')}, {status.get('taskNum')}")
    if charge is not None and status.get("charge") != charge:
        problems.append(f"charge у {ROVER_TASK}: {status.get('charge')} (ожидалось {charge})")
    check(desc, not problems, problems if problems else "все поля соответствуют шагу")


async def run_task5_cycle(ws: websockets.ClientConnection, payload: dict,
                          sequence: list[int]) -> list[int]:
    """Ставит задачу 5 и проводит полный цикл до финального шага 4.

    Переходы шагов идут с интервалом STEP_INTERVAL_SEC (12 с) — очистка
    одной зоны занимает один проход шага 2 (ZONE_CLEAN_INTERVAL_SEC).
    Порядок переходов строго по sequence (шаг 2 повторяется по числу
    зон). Переход определяется по паре (шаг, navigation): тик заряда
    не меняет ни шаг, ни навигацию ровера, а очередной проход шага 2
    меняет navigation на номер следующей зоны. Цикл заканчивается
    финальным шагом 4 — завершённая задача остаётся в списке, снапшот
    tasks [] автоматически не приходит (снятие — забота сценария).

    :param ws:       открытое websocket-соединение
    :param payload:  taskInputPayload постановки
    :param sequence: ожидаемая последовательность шагов (с повторами шага 2)
    :return:         ход заряда ровера-исполнителя (список значений по сообщениям)
    """
    task_zones = payload["zones"]
    # ожидаемые состояния (шаг, navigation) по позициям sequence и счётчик
    # применений шага 2 к каждой позиции
    states: list[tuple[int, int]] = []
    passes_at: list[int] = []
    passes = 0
    for step in sequence:
        if step == CLEAN_STEP:
            passes += 1
        states.append((step, expected_navigation(task_zones, step, passes)))
        passes_at.append(passes)
    await ws.send(json.dumps({"setTask": payload}))
    msg = await recv_snapshot(ws, 5)
    check_task5_state("шаг 0 сразу после setTask: ровер busy, заряд 100",
                      msg, sequence[0], busy=True, passes=passes_at[0],
                      charge=CHARGE_FULL, payload=payload)
    charges: list[int] = [CHARGE_FULL]
    steps_seen: list[int] = [sequence[0]]
    position = 0
    loop = asyncio.get_event_loop()
    last_transition = loop.time()
    transition_gaps: list[float] = []
    while position < len(sequence) - 1:
        msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
        tp = None if "error" in msg else task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        # ход заряда: каждое новое значение — ровно -1 от предыдущего
        if status["charge"] != charges[-1]:
            if status["charge"] != charges[-1] - 1:
                violations.append(f"заряд скакнул: {charges[-1]} -> {status['charge']}")
            charges.append(status["charge"])
        state = (tp["currentStep"] if tp else None, status.get("navigation"))
        if state == states[position]:
            continue  # тик заряда: шаг и навигация не менялись
        # переход строго к следующему состоянию последовательности
        position += 1
        if state != states[position]:
            violations.append(f"лишнее состояние: {states[position - 1]} -> {state} "
                              f"(ожидалось {states[position]})")
        step = sequence[position]
        steps_seen.append(step)
        # интервал перехода (и очистки зоны на шаге 2) — 12 с с допуском
        gap = loop.time() - last_transition
        transition_gaps.append(gap)
        if not (STEP_INTERVAL_SEC - STEP_TOLERANCE_SEC <= gap
                <= STEP_INTERVAL_SEC + STEP_TOLERANCE_SEC):
            violations.append(f"интервал перехода {gap:.1f} с вне допуска "
                              f"({STEP_INTERVAL_SEC} ± {STEP_TOLERANCE_SEC} с)")
        last_transition = loop.time()
        check_task5_state(f"шаг {step} (проход зоны {task_zones[passes_at[position] - 1]})"
                          if step == CLEAN_STEP else f"шаг {step}",
                          msg, step, busy=(step != FINAL_STEP),
                          passes=passes_at[position], payload=payload)
    check(f"последовательность цикла ({payload['zones']}): шаг 2 по разу на зону",
          steps_seen == sequence, steps_seen)
    check(f"очистка одной зоны: интервалы {STEP_INTERVAL_SEC:.0f} ± "
          f"{STEP_TOLERANCE_SEC:.0f} с", True,
          [f"{gap:.1f}" for gap in transition_gaps])
    check(f"ход заряда в цикле {payload['zones']}: 100 -> 99 -> ... без скачков",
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
        print("\n2) Валидация taskInputPayload задачи 5 (6 негативных постановок)")
        # без обязательного поля zones
        await ws.send(json.dumps({"setTask": {"taskNum": 5}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле zones",
              "error" in msg and "Отсутствует поле zones" in msg["error"], msg)
        # пустой список зон
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "zones": []}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка «zones должен быть непустым списком»",
              "error" in msg and "непустым списком" in msg["error"], msg)
        # zones — не список
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "zones": "abc"}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про zones не списком",
              "error" in msg and "непустым списком" in msg["error"], msg)
        # зона вне каталога
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "zones": [99]}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про неизвестную зону",
              "error" in msg and "Неизвестная зона очистки 99" in msg["error"], msg)
        # повтор зоны в списке
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "zones": [4, 4]}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про повтор зоны",
              "error" in msg and "повторяться" in msg["error"], msg)
        # неподдерживаемый номер задачи: payload в стиле задачи 1 (все
        # обязательные поля задачи 1 на месте), чтобы валидатор дошёл
        # до проверки номера задачи
        await ws.send(json.dumps({"setTask": {
            "task_id": "uuid-2", "taskNum": 2, "basket_id": "А-111", "cargoWeight": 50.0}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про неподдерживаемую задачу 2",
              "error" in msg and "получена задача 2" in msg["error"], msg)
        # ни одна постановка не началась
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("после негативных постановок: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))

        # 3. Полный цикл: зоны [4, 26, 28] (payload как в примере протокола,
        #    без task_id) — шаги 0-1-2-2-2-3-4
        print(f"\n3) Полный цикл (зоны {TASK_PAYLOAD_FULL['zones']}): "
              f"{len(SEQUENCE_FULL)} шагов последовательности, около "
              f"{len(SEQUENCE_FULL) * STEP_INTERVAL_SEC / 60:.0f} мин")
        charges = await run_task5_cycle(ws, TASK_PAYLOAD_FULL, SEQUENCE_FULL)

        # после финала: задача остаётся в списке, авто-снапшота tasks [] нет
        print("   после финала: задача остаётся в списке, авто-снапшота нет; "
              f"снятие finish -> tasks [] и {QUIET_SEC:.0f} с тишины")
        no_auto_msgs = await collect_for(ws, 5.0)
        check("после финального шага нет автоматического снапшота tasks []",
              no_auto_msgs == [], no_auto_msgs)
        # повторная постановка при задаче в списке отклоняется
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD_FULL}))
        msg = await recv_snapshot(ws, 5)
        check("повторная постановка отклоняется (задача в списке)",
              "error" in msg and "уже выполняется или завершена" in msg["error"], msg)
        # getStatus: завершённая задача в списке на финальном шаге 4
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        tp = task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus: завершённая задача в списке на шаге 4, ровер idle",
              tp is not None and tp.get("currentStep") == FINAL_STEP
              and status.get("state") == "idle"
              and status.get("charge") == charges[-1], msg)
        # снятие — единственный способ очистить список: снапшот tasks []
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("по finish пришёл снапшот tasks [], ровер idle, заряд зафиксирован",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == charges[-1], msg)
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

    # 4. Цикл одной зоны [3] с task_id: шаги 0-1-2-3-4
    print("\n4) Цикл одной зоны (zones = [3], task_id 'uuid-5'): "
          "шаги 0,1,2,3,4; navigation на шаге 2 = 3")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("подписка перед циклом одной зоны: tasks пуст", msg.get("tasks") == [],
              msg.get("tasks"))
        await run_task5_cycle(ws, TASK_PAYLOAD_SINGLE, SEQUENCE_SINGLE)
        # завершённая задача остаётся в списке: снимаем finish — tasks []
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("снятие после цикла одной зоны: tasks [], ровер idle",
              msg.get("tasks") == [] and status.get("state") == "idle", msg)

        # 5. Снятие во время очистки (шаг 2, первая зона из [27, 29])
        print("\n5) Снятие задачи 5 по finish во время очистки (шаг 2)")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD_CANCEL}))
        msg = await recv_snapshot(ws, 5)
        check_task5_state("шаг 0", msg, 0, busy=True, passes=0,
                          charge=CHARGE_FULL, payload=TASK_PAYLOAD_CANCEL)
        # шаг 1 проходит сам; на шаге 2 очищается первая зона (27)
        while True:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = None if "error" in msg else task_progress(msg)
            if tp is not None and tp.get("currentStep") == 2:
                break
        check_task5_state("шаг 2: очистка первой зоны (27)", msg, 2, busy=True,
                          passes=1, payload=TASK_PAYLOAD_CANCEL)
        # снятие: флаг finish не требует полей постановки
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "finish": True}}))
        msg = await recv_snapshot(ws, 5)
        check("снятие не выдаёт аварийного сообщения (нет error)",
              "error" not in msg and "tasks" in msg, msg)
        status = rover_status(msg, ROVER_TASK)
        check("после снятия: tasks [], ровер idle, в АСС, без задачи",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("navigation") == 7 and status.get("task_id") is None, msg)
        # повторное снятие — no-op: окно тишины доказывает, что шаги
        # (очистка второй зоны) и заряд остановлены
        await ws.send(json.dumps({"setTask": {"taskNum": 5, "finish": True}}))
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
        print("[OK] нарушений нет: аварий не было, R001 не менялся, "
              "шаги, зоны, заряд и снятие соответствуют протоколу")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
