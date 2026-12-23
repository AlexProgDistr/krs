"""Тестовый websocket-клиент для проверки заглушки КРС (probe_for_server_v2.py).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs.md задачу 1 «Приём груза
в АСС» для ровера R001; вариант последовательности шагов выбирается по
полю task_id (llm/info_krs_task1_mod.md): "01" и прочие (uuid-12) — вес
и центр масс в допуске (шаги 0,1,2,3,4,6,7,8,9,14), "2" ("02") — ровер не
смог поднять груз (шаги 0,1,2,3,5,13,14, ошибка после шага 5), "3" ("03") —
тяжёлый груз: вес на весах вне допуска, более 150 кг (шаги
0,1,2,3,4,6,7,10,11,12,13,14, ошибка после шага 10), "4" ("04") — центр масс
не в норме (шаги 0,1,2,3,4,6,7,10,11,12,13,14, ошибка после шага 10);
короткие формы task_id ("1"-"4") — те же варианты, что "01"-"04". Шаги
проходят с интервалом STEP_INTERVAL_SEC (12 с), taskAlarms и faults всегда
пусты. Заряд батареи R001 — 100% в начале задачи и -1% каждые
CHARGE_INTERVAL_SEC (20 с) до её окончания. Завершённая задача остаётся
в списке: снапшот "tasks": [] автоматически не приходит — только по
снятию командой finish.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения): сценарии 7-14 выполняют задачи, и к концу теста заряд
ровера R001 меньше 100 (сценарий 1 следующего прогона ждёт idle-роверы
с зарядом 100). Перед повторным запуском перезапустите сервер.

Сценарии (llm/info_krs.md; варианты задачи — llm/info_krs_task1_mod.md):
1. getStatus:0         -> стартовый снапшот: tasks пуст, роверы R001/R002
                          idle, заряд 100, аварий нет
2. {foo: 1}            -> неверная команда: {"error": ...}
3. невалидный JSON     -> сырой текст {setTask: 1}: ошибка,
                          соединение живо (getStatus возвращает снапшот)
4. setTask без полей   -> ошибка «Отсутствует поле», задача не началась
5. setTask taskNum 2   -> ошибка «только задачу 1»
6. setTask 200 кг      -> ошибка про диапазон cargoWeight
7. полный цикл         -> шаги 0,1,2,3,4,6,7,8,9,14 каждые 12 с; таблица
                          navigation/lift/loaded; weightedLoad null до
                          шага 7 и 56.7 после; lift в taskProgress только
                          на шагах 3,4,6,8; повторный setTask -> «Задача
                          уже выполняется»; заряд 100 -> 95 (тики по 20 с);
                          R002 не меняется; инварианты во всех сообщениях
8. после финала         -> задача остаётся в списке на шаге 14 (ровер
                          idle, заряд зафиксирован): авто-снапшота нет
                          (окно 5 с), повторный setTask отклонён; finish
                          -> снапшот tasks [], затем 25 с тишины
9. переподключение     -> новое соединение: getStatus после снятия задачи
                          возвращает tasks [], заряд прежний
                          (состояние KRS_MOCK переживает переподключения)
10. новая задача       -> setTask после снятия: шаг 0, заряд снова 100
11. снятие задачи      -> {'setTask': {'task_id', 'taskNum', 'finish': true}}
                          без basket_id/cargoWeight: нет error, задача снята
                          (tasks []), ровер idle, шаги и заряд остановлены
                          (тишина QUIET_SEC); повторный finish — no-op,
                          getStatus жив
12. вариант 2 ("2")    -> ровер не смог поднять груз: шаги 0,1,2,3,5,13,14;
                          error сразу после шага 5; weightedLoad всегда null
13. вариант 3 ("3")     -> тяжёлый груз: шаги 0,1,2,3,4,6,7,10,11,12,13,14
                          (аварийная ветка); error после шага 10;
                          weightedLoad > 150 кг (вес вне допуска)
14. вариант 4 ("4")    -> центр масс не в норме: шаги 0,1,2,3,4,6,7,10,11,
                          12,13,14; error после шага 10
15. не getStatus первым сообщением -> ошибка и аккуратное закрытие
"""

import asyncio
import json
import time

import websockets

URL = "ws://127.0.0.1:8000/api/v1/krs"

# Параметры заглушки (services/mock_krs.py)
STEP_INTERVAL_SEC = 12.0     # интервал перехода по шагам, с
CHARGE_INTERVAL_SEC = 20.0  # интервал уменьшения заряда, с
TOTAL_STEPS = 15             # шаги 0-14
FINAL_STEP = 14              # «Задача приёма груза в АСС окончена»
WEIGHT_STEP = 7              # шаг взвешивания: weightedLoad перестаёт быть null
CHARGE_FULL = 100            # заряд в начале задачи, %

# Ровер, исполняющий задачу, и свободный ровер
ROVER_TASK = "R001"
ROVER_IDLE = "R002"

# taskInputPayload задачи 1 (llm/info_krs.md)
TASK_PAYLOAD = {
    "task_id": "uuid-12",
    "taskNum": 1,
    "basket_id": "А-222",
    "cargoWeight": 56.7,
}

# Последовательность шагов при весе и центре масс груза в допуске
# (аварийные ветки 5 и 10-13 не проходят)
TASK_SEQUENCE = [0, 1, 2, 3, 4, 6, 7, 8, 9, 14]

# Шаги, на которых ровер поднял рохлю (lift присутствует в taskProgress)
LIFT_STEPS = (3, 4, 6, 8, 10, 11)

# Варианты задачи 1 по полю task_id (llm/info_krs_task1_mod.md):
# последовательность шагов; шаг выдачи ошибки в сокет и ключевое слово
# текста ошибки
VARIANT_SEQUENCE: dict[str, list[int]] = {
    "2": [0, 1, 2, 3, 5, 13, 14],                    # ровер не смог поднять груз
    "3": [0, 1, 2, 3, 4, 6, 7, 10, 11, 12, 13, 14],  # тяжёлый груз (вес вне допуска)
    "4": [0, 1, 2, 3, 4, 6, 7, 10, 11, 12, 13, 14],  # центр масс не в норме
}
VARIANT_ERROR: dict[str, tuple[int, str]] = {
    "2": (5, "поднять"),
    "3": (10, "тяжёлый"),
    "4": (10, "центра масс"),
}

# Таблица (navigation, lift, loaded) ровера R001 по шагам (llm/info_krs.md)
STEP_ROVER = {
    0: (7, 0, 0),
    1: (33, 0, 0),
    2: (32, 0, 0),
    3: (32, 1, 2),
    4: (38, 1, 2),
    5: (38, 0, 0),
    6: (7, 1, 2),
    7: (7, 0, 0),
    8: (7, 1, 2),
    9: (7, 0, 0),
    10: (33, 1, 2),
    11: (32, 1, 2),
    12: (38, 0, 0),
    13: (7, 0, 0),
    14: (7, 0, 0),
}

# Описания шагов последовательности (llm/info_krs.md; тексты шагов 4, 5,
# 7, 8, 9 — по таблице llm/info_krs_task1_mod.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера в зону погрузки (ПВХ)",
    2: "Ровер в зоне погрузки. Поиск корзины",
    3: "Корзина найдена. Взятие груза и оценка веса",
    4: "Вес груза в норме. Перемещение ровера с грузом в АСС далее шаг 6. Если не в норме то шаг 5",
    5: "Вес груза слишком большой. Формирование сообщения об ошибке и передача его в СВП. "
       "Оставление груза на ПВХ. Перемещение ровера без груза в АСС. Далее шаг 13",
    6: "Груз привезён в АСС. Установка груза на весы",
    7: "Взвешивание и проверка развесовки. Если груз и развесовка в норме то далее шаг 8 иначе шаг 10.",
    8: "Вес и центр масс груза в допустимых пределах. Помещение груза в ячейку хранения.",
    9: "Ровер в АСС. Груз принят. Далее шаг 14.",
    10: "Вес или центр масс груза не в допустимых пределах. Формирование сообщения об ошибке "
        "и передача его в СВП. Перемещение груза на площадку временного хранения (ПВХ)",
    11: "Разгрузка на площадку временного хранения (ПВХ)",
    12: "Перемещение ровера в АСС",
    13: "Ровер в АСС. Груз не принят",
    14: "Задача приёма груза в АСС окончена",
}

# Допуски и окна ожидания
RECV_TIMEOUT_SEC = 16.0      # ожидание пуша: шаги каждые 12 с + запас
STEP_TOLERANCE_SEC = 2.0    # отклонение интервала шагов от STEP_INTERVAL_SEC
QUIET_SEC = 25.0             # окно тишины после финала (> CHARGE_INTERVAL_SEC)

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
    """Проверяет инварианты протокола КРС в одном снапшоте.

    Аварий не бывает: taskAlarms и faults пусты, роверы исправны,
    заряд в 0-100%. Свободный ровер R002 не задействован: idle,
    заряд 100, находится в АСС.
    """
    if "error" in msg:
        return  # сообщения об ошибках проверяются сценариями отдельно
    # формат снапшота
    if "tasks" not in msg or "rovers" not in msg:
        violations.append(f"нет ключей tasks/rovers: {list(msg)}")
        return
    # задача: границы полей, аварий нет
    tp = task_progress(msg)
    if tp is not None:
        step = tp.get("currentStep")
        if not (isinstance(step, int) and 0 <= step <= 14):
            violations.append(f"currentStep вне 0-14: {step}")
        if tp.get("taskAlarms") != []:
            violations.append(f"taskAlarms не пуст: {tp.get('taskAlarms')}")
        if tp.get("totalSteps") != TOTAL_STEPS:
            violations.append(f"totalSteps != {TOTAL_STEPS}: {tp.get('totalSteps')}")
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


def check_task_state(desc: str, msg: dict, step: int, busy: bool,
                     charge: int | None = None) -> None:
    """Проверяет полный снапшот на заданном шаге задачи.

    :param desc:   описание проверки
    :param msg:    снапшот ответа getStatus
    :param step:   ожидаемый шаг задачи
    :param busy:   ожидаемый state ровера R001 (True — busy, False — idle)
    :param charge: ожидаемый заряд R001 (None — не проверять)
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
        # weightedLoad: null до взвешивания, дальше вес груза
        if step < WEIGHT_STEP:
            if tp.get("weightedLoad") is not None:
                problems.append(f"weightedLoad не null до взвешивания: {tp.get('weightedLoad')}")
        elif tp.get("weightedLoad") != TASK_PAYLOAD["cargoWeight"]:
            problems.append(f"weightedLoad: {tp.get('weightedLoad')}")
        # lift присутствует только на шагах с поднятой рохлей
        if step in LIFT_STEPS:
            if tp.get("lift") != 1:
                problems.append(f"lift в taskProgress: {tp.get('lift')}")
        elif "lift" in tp:
            problems.append(f"лишний ключ lift на шаге {step}: {tp.get('lift')}")
        # taskInput возвращается как есть
        task_input = msg.get("tasks", [{}])[0].get("taskInput")
        if task_input != TASK_PAYLOAD:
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
        if status.get("task_id") != TASK_PAYLOAD["task_id"] or status.get("taskNum") != 1:
            problems.append(f"задача у R001: {status.get('task_id')}, {status.get('taskNum')}")
    elif status.get("task_id") is not None or status.get("taskNum") != 0:
        problems.append(f"задача у R001 не сброшена: {status.get('task_id')}, {status.get('taskNum')}")
    if charge is not None and status.get("charge") != charge:
        problems.append(f"charge у R001: {status.get('charge')} (ожидалось {charge})")
    check(desc, not problems, problems if problems else "все поля соответствуют шагу")


async def run_task_cycle(ws: websockets.ClientConnection, task_id: str) -> list[dict]:
    """Ставит задачу варианта task_id и собирает все сообщения цикла.

    Завершённая задача остаётся в списке (снапшот tasks [] автоматически
    не приходит), поэтому после финального шага цикл завершается снятием
    задачи командой finish — последнее сообщение, снапшот tasks [].

    :param ws:      открытое websocket-соединение
    :param task_id: task_id постановки — вариант сценария задачи 1
    :return:        сообщения цикла (снапшоты шагов, тики заряда, ошибка
                    варианта и хвостовой снапшот tasks [] по finish)
                    по порядку
    """
    await ws.send(json.dumps({"setTask": dict(TASK_PAYLOAD, task_id=task_id)}))
    msgs: list[dict] = []
    while True:
        msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
        msgs.append(msg)
        tp = None if "error" in msg else task_progress(msg)
        if tp is not None and tp.get("currentStep") == FINAL_STEP:
            # завершённая задача остаётся в списке: снимаем её командой
            # finish — хвостовое сообщение, снапшот tasks []
            await ws.send(json.dumps({
                "setTask": {"task_id": task_id, "taskNum": 1, "finish": True}
            }))
            msgs.append(await recv_snapshot(ws, 5))
            return msgs


def check_variant_cycle(desc: str, task_id: str, msgs: list[dict]) -> None:
    """Проверяет полный цикл варианта задачи 1 (llm/info_krs_task1_mod.md).

    Проверяются: последовательность шагов варианта; ровер R001 по таблице
    navigation/lift/loaded и stepDesc на каждом шаге; weightedLoad (для
    варианта 2 всегда null, для 3 — фактический вес вне допуска, > 150 кг);
    ровер busy до финального шага и idle на нём; ровно одно сообщение error
    сразу после шага ошибки варианта; заряд — 100% в начале, без роста;
    хвостовое сообщение — снапшот tasks [] по снятию (finish), ровер idle.

    :param desc:    описание проверки
    :param task_id: task_id постановки — проверяемый вариант
    :param msgs:    все сообщения цикла, включая хвостовой снапшот tasks []
    """
    problems: list[str] = []
    sequence = VARIANT_SEQUENCE[task_id]
    error_step, error_sub = VARIANT_ERROR[task_id]
    steps: list[int] = []
    error_idx: list[int] = []
    charges: list[int] = []
    # основной цикл — все сообщения, кроме хвостового снапшота tasks []
    for idx, msg in enumerate(msgs[:-1]):
        if "error" in msg:
            error_idx.append(idx)
            continue
        tp = task_progress(msg)
        if tp is None:
            problems.append(f"сообщение {idx}: в снапшоте нет задачи")
            continue
        step = tp.get("currentStep")
        if not steps or steps[-1] != step:
            steps.append(step)
        if tp.get("stepDesc") != STEP_DESC.get(step):
            problems.append(f"шаг {step}: stepDesc: {tp.get('stepDesc')!r}")
        # weightedLoad: до взвешивания и в варианте 2 — null; в варианте 3 —
        # фактический вес груза вне допустимых пределов (более 150 кг)
        weighted = tp.get("weightedLoad")
        if step < WEIGHT_STEP or task_id == "2":
            if weighted is not None:
                problems.append(f"шаг {step}: weightedLoad не null: {weighted}")
        elif task_id == "3":
            if not (isinstance(weighted, (int, float)) and weighted > 150):
                problems.append(f"шаг {step}: weightedLoad: {weighted}")
        elif weighted != TASK_PAYLOAD["cargoWeight"]:
            problems.append(f"шаг {step}: weightedLoad: {weighted}")
        # lift присутствует только на шагах с поднятой рохлей
        if step in LIFT_STEPS:
            if tp.get("lift") != 1:
                problems.append(f"шаг {step}: lift: {tp.get('lift')}")
        elif "lift" in tp:
            problems.append(f"шаг {step}: лишний lift: {tp.get('lift')}")
        # ровер R001: таблица navigation/lift/loaded, state, задача, заряд
        try:
            status = rover_status(msg, ROVER_TASK)
        except KeyError as ex:
            problems.append(str(ex))
            continue
        navigation, lift, loaded = STEP_ROVER[step]
        for key, value in (("navigation", navigation), ("lift", lift), ("loaded", loaded)):
            if status.get(key) != value:
                problems.append(f"шаг {step}: {key} у R001: {status.get(key)} (ожидалось {value})")
        busy = step != FINAL_STEP
        if status.get("state") != ("busy" if busy else "idle"):
            problems.append(f"шаг {step}: state у R001: {status.get('state')}")
        if busy and (status.get("task_id") != task_id or status.get("taskNum") != 1):
            problems.append(f"шаг {step}: задача у R001: {status.get('task_id')}, {status.get('taskNum')}")
        charge = status.get("charge")
        if not (isinstance(charge, int) and 0 <= charge <= 100):
            problems.append(f"шаг {step}: charge вне 0-100: {charge}")
        elif charges and charge > charges[-1]:
            problems.append(f"шаг {step}: заряд вырос: {charges[-1]} -> {charge}")
        else:
            charges.append(charge)
    # последовательность шагов варианта
    if steps != sequence:
        problems.append(f"последовательность шагов {steps} (ожидалась {sequence})")
    # сообщение error: ровно одно, сразу после шага ошибки варианта
    if len(error_idx) != 1:
        problems.append(f"сообщений error {len(error_idx)} (ожидалось 1)")
    else:
        prev = msgs[error_idx[0] - 1]
        prev_tp = task_progress(prev)
        prev_step = prev_tp.get("currentStep") if prev_tp else None
        if prev_step != error_step:
            problems.append(f"error пришёл не после шага {error_step}, а после шага {prev_step}")
        if error_sub.lower() not in msgs[error_idx[0]]["error"].lower():
            problems.append(f"текст ошибки: {msgs[error_idx[0]]['error']!r}")
    # хвостовое сообщение — снапшот tasks [] по снятию (finish): ровер idle
    tail = msgs[-1]
    if tail.get("tasks") != []:
        problems.append(f"хвостовое сообщение не снапшот tasks []: {tail}")
    else:
        try:
            tail_status = rover_status(tail, ROVER_TASK)
        except KeyError as ex:
            problems.append(str(ex))
        else:
            if (tail_status.get("state") != "idle" or tail_status.get("task_id") is not None
                    or tail_status.get("taskNum") != 0):
                problems.append(f"ровер в хвостовом снапшоте не сброшен: {tail_status}")
    if charges and charges[0] != CHARGE_FULL:
        problems.append(f"заряд в начале задачи {charges[0]} (ожидался {CHARGE_FULL})")
    check(desc, not problems, problems if problems else "цикл варианта соответствует протоколу")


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

        # 2. Неверная команда
        print("\n2) Неверная команда: {'foo': 1}")
        await ws.send(json.dumps({"foo": 1}))
        msg = await recv_snapshot(ws, 5)
        check("сервер ответил ошибкой", "error" in msg, msg)

        # 3. Невалидный JSON — ошибка, соединение не рвётся
        print("\n3) Невалидный JSON: сырой текст {setTask: 1}")
        await ws.send("{setTask: 1}")
        msg = await recv_snapshot(ws, 5)
        check("сервер ответил ошибкой на невалидный JSON", "error" in msg, msg)
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("соединение живо: getStatus вернул снапшот",
              "tasks" in msg and "rovers" in msg, msg)

        # 4. setTask без обязательных полей — ошибка, задача не началась
        print("\n4) setTask с пустым payload: {'setTask': {}}")
        await ws.send(json.dumps({"setTask": {}}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про отсутствующее поле",
              "error" in msg and "Отсутствует поле" in msg["error"], msg)
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check("задача не началась: tasks пуст", msg.get("tasks") == [], msg.get("tasks"))

        # 5. setTask с номером другой задачи
        print("\n5) setTask с taskNum 2 (заглушка выполняет только задачу 1)")
        payload = dict(TASK_PAYLOAD, taskNum=2)
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про номер задачи", "error" in msg and "задачу 1" in msg["error"], msg)

        # 6. setTask с весом вне диапазона 0-150 кг
        print("\n6) setTask с cargoWeight 200 (вне диапазона 0-150 кг)")
        payload = dict(TASK_PAYLOAD, cargoWeight=200.0)
        await ws.send(json.dumps({"setTask": payload}))
        msg = await recv_snapshot(ws, 5)
        check("ошибка про диапазон веса", "error" in msg and "cargoWeight" in msg["error"], msg)

        # 7. Полный цикл задачи: шаги каждые 12 с, заряд -1 каждые 20 с
        print("\n7) Полный цикл задачи 1 (около 110 с): шаги 0,1,2,3,4,6,7,8,9,14")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task_state("шаг 0 сразу после setTask: ровер busy, заряд 100", msg, 0,
                         busy=True, charge=CHARGE_FULL)

        # повторный setTask во время выполнения отклоняется
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check("повторный setTask отклонён",
              "error" in msg and "уже выполняется" in msg["error"], msg)

        # сбор пушей до финального шага: время шагов и ход заряда
        started = time.monotonic()
        step_times: dict[int, float] = {0: started}
        charge_seen: list[int] = [CHARGE_FULL]
        last_step = 0
        while last_step != FINAL_STEP:
            msg = await recv_snapshot(ws, RECV_TIMEOUT_SEC)
            tp = task_progress(msg)
            step = tp["currentStep"] if tp else None
            status = rover_status(msg, ROVER_TASK)
            # ход заряда: каждое новое значение — ровно -1 от предыдущего
            if status["charge"] != charge_seen[-1]:
                if status["charge"] != charge_seen[-1] - 1:
                    violations.append(
                        f"заряд скакнул: {charge_seen[-1]} -> {status['charge']}")
                charge_seen.append(status["charge"])
            if step != last_step:
                next_step = TASK_SEQUENCE[TASK_SEQUENCE.index(last_step) + 1]
                if step != next_step:
                    violations.append(f"лишний шаг: {last_step} -> {step}")
                    last_step = step  # не зацикливаться
                else:
                    step_times[step] = time.monotonic()
                    last_step = step
                check_task_state(f"шаг {step}", msg, step,
                                 busy=(step != FINAL_STEP),
                                 charge=charge_seen[-1])
        # последовательность шагов: ровно TASK_SEQUENCE, без веток ошибок
        check("последовательность шагов", list(step_times) == TASK_SEQUENCE, list(step_times))
        # интервалы между шагами: 12 с +/- допуск
        bad_intervals = [
            f"{a}->{b}: {step_times[b] - step_times[a]:.1f} с"
            for a, b in zip(TASK_SEQUENCE, TASK_SEQUENCE[1:])
            if abs(step_times[b] - step_times[a] - STEP_INTERVAL_SEC) > STEP_TOLERANCE_SEC
        ]
        check(f"интервалы шагов {STEP_INTERVAL_SEC:.0f} +/- {STEP_TOLERANCE_SEC:.0f} с",
              not bad_intervals, bad_intervals)
        # заряд: 100 в начале, тик -1 каждые 20 с, к финалу (108 с) — 95
        check("ход заряда: 100 -> 99 -> ... без скачков",
              charge_seen == list(range(CHARGE_FULL, charge_seen[-1] - 1, -1)), charge_seen)
        final_charge = charge_seen[-1]
        check("заряд к финалу задачи 93-95 (5 тиков по 20 с за 108 с)",
              93 <= final_charge <= 95, final_charge)

        # 8. После финала: задача остаётся в списке, авто-снапшота tasks []
        #    нет; снапшот tasks [] приходит только по снятию (finish)
        print(f"\n8) После финала: задача остаётся в списке, авто-снапшота нет; "
              f"снятие finish -> tasks [] и {QUIET_SEC:.0f} с тишины")
        # нет автоматического снапшота tasks [] после финального шага
        no_auto_msgs = await collect_for(ws, 5.0)
        check("после финального шага нет автоматического снапшота tasks []",
              no_auto_msgs == [], no_auto_msgs)
        # getStatus: завершённая задача в списке на финальном шаге
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        tp = task_progress(msg)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus: завершённая задача в списке на шаге 14, ровер idle",
              tp is not None and tp.get("currentStep") == FINAL_STEP
              and status.get("state") == "idle"
              and status.get("charge") == final_charge, msg)
        # повторная постановка при задаче в списке (пусть и завершённой)
        # отклоняется: задача удаляется только снятием
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check("повторный setTask при завершённой задаче отклонён",
              "error" in msg and "завершена" in msg["error"], msg)
        # снятие — единственный способ очистить список: снапшот tasks []
        await ws.send(json.dumps({
            "setTask": {"task_id": TASK_PAYLOAD["task_id"], "taskNum": 1, "finish": True}
        }))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("по finish пришёл снапшот tasks [], ровер idle, заряд зафиксирован",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == final_charge, msg)
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

    # 9. Переподключение: состояние KRS_MOCK переживает переподключения
    print("\n9) Переподключение: getStatus после снятия задачи — tasks []")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("переподключение: tasks [], ровер idle, заряд прежний",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == final_charge, msg)

        # 10. Новая задача после снятия: шаг 0, заряд снова 100
        print("\n10) setTask после снятия: новая задача с зарядом 100")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task_state("новая задача: шаг 0, ровер busy, заряд снова 100",
                         msg, 0, busy=True, charge=CHARGE_FULL)

        # 11. Снятие задачи: флаг finish без полей постановки
        print("\n11) Снятие задачи: {'setTask': {'task_id': ..., 'taskNum': 1, "
              "'finish': true}} — без basket_id/cargoWeight")
        await ws.send(json.dumps({
            "setTask": {"task_id": TASK_PAYLOAD["task_id"], "taskNum": 1, "finish": True}
        }))
        msg = await recv_snapshot(ws, 5)
        check("снятие не выдаёт аварийного сообщения (нет error)",
              "error" not in msg and "tasks" in msg, msg)
        status = rover_status(msg, ROVER_TASK)
        check("после снятия: tasks [], ровер idle, в АСС, без задачи, заряд 100",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("navigation") == 7 and status.get("task_id") is None
              and status.get("charge") == CHARGE_FULL, msg)

        # повторное снятие — no-op: ни ошибки, ни пуша; окно тишины
        # доказывает, что шаги (шаг 1 через 12 с) и заряд (тик через 20 с)
        # остановлены
        await ws.send(json.dumps({
            "setTask": {"task_id": TASK_PAYLOAD["task_id"], "taskNum": 1, "finish": True}
        }))
        print(f"тишина {QUIET_SEC:.0f} с после снятия: шаги и заряд не идут, "
              "повторный finish — no-op")
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после снятия нет пушей (шаг 1 и тик заряда не приходят)",
              quiet_msgs == [], quiet_msgs)

        # соединение живо: getStatus после снятия отвечает tasks []
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        status = rover_status(msg, ROVER_TASK)
        check("getStatus после снятия: tasks [], ровер idle, заряд 100",
              msg.get("tasks") == [] and status.get("state") == "idle"
              and status.get("charge") == CHARGE_FULL, msg)

        # 12. Вариант 2 (task_id "2"): ровер не смог поднять груз
        print('\n12) Вариант 2 (task_id "2"): шаги 0,1,2,3,5,13,14, ошибка после шага 5')
        msgs = await run_task_cycle(ws, "2")
        check_variant_cycle('вариант 2: ровер не смог поднять груз', "2", msgs)

        # 13. Вариант 3 (task_id "3"): тяжёлый груз — вес на весах вне допуска
        print('\n13) Вариант 3 (task_id "3"): шаги 0,1,2,3,4,6,7,10,11,12,13,14, '
              'ошибка после шага 10, weightedLoad > 150 кг')
        msgs = await run_task_cycle(ws, "3")
        check_variant_cycle('вариант 3: тяжёлый груз (вес на весах вне допуска)', "3", msgs)

        # 14. Вариант 4 (task_id "4"): центр масс не в норме
        print('\n14) Вариант 4 (task_id "4"): шаги 0,1,2,3,4,6,7,10,11,12,13,14, '
              'ошибка после шага 10')
        msgs = await run_task_cycle(ws, "4")
        check_variant_cycle('вариант 4: центр масс не в норме', "4", msgs)

    # 15. Первое сообщение — не getStatus: ошибка и аккуратное закрытие
    print("\n15) Первое сообщение {'foo': 1}: ошибка и закрытие соединения")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"foo": 1}))
        msg = await recv_snapshot(ws, 5)
        check("сервер ответил ошибкой", "error" in msg, msg)
        try:
            await asyncio.wait_for(ws.recv(), timeout=5)
            check("соединение закрыто сервером", False, "пришло ещё одно сообщение")
        except websockets.ConnectionClosed as ex:
            check("соединение закрыто сервером", True, f"code={ex.code}")

    # Итог: нарушения инвариантов во всех сообщениях теста
    print("\nИнварианты протокола во всех сообщениях теста")
    if violations:
        print(f"[FAIL] нарушения: {violations}")
    else:
        print("[OK] нарушений нет: аварий не было, R002 не менялся, "
              "заряд и шаги соответствуют протоколу")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())