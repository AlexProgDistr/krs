"""Тестовый websocket-клиент для проверки заглушки КРС (probe_for_server_v2.py).

Особенность протокола эндпоинта /api/v1/krs: каждое сообщение сервера —
полный снапшот ответа getStatus {"tasks": [...], "rovers": [...]} (не
накопительный словарь, как в gates/light/conditioning). Заглушка КРС
(services/mock_krs.py) имитирует по llm/info_krs.md задачу 1 «Приём груза
в АСС» для ровера R001 при весе и центре масс груза в зоне допуска: шаги
проходят последовательно 0-1-2-3-4-6-7-8-9-14 с интервалом STEP_INTERVAL_SEC
(12 с), аварийные ветки (шаги 5 и 10-13) не выполняются — taskAlarms и
faults всегда пусты. Заряд батареи R001 — 100% в начале задачи и -1%
каждые CHARGE_INTERVAL_SEC (20 с) до её окончания.

ВНИМАНИЕ: тест меняет глобальное состояние заглушки (KRS_MOCK переживает
переподключения). Сценарий 10 ставит новую задачу, которая продолжает
выполняться на сервере ещё ~110 с после конца теста: повторный прогон
раньше этого срока упадёт на постановке задачи («Задача уже выполняется»).
Перед повторным запуском перезапустите сервер или выждите ~2 минуты.

Сценарии (llm/info_microclimat.md -> llm/info_krs.md):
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
8. тишина после финала -> за 25 с нет пушей: заряд и статус зафиксированы
9. переподключение     -> новое соединение: тот же завершённый шаг 14
                          (состояние KRS_MOCK переживает переподключения)
10. новая задача       -> setTask после завершения: шаг 0, заряд снова 100
11. не getStatus первым сообщением -> ошибка и аккуратное закрытие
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
LIFT_STEPS = (3, 4, 6, 8)

# Таблица (navigation, lift, loaded) ровера R001 по шагам (llm/info_krs.md)
STEP_ROVER = {
    0: (7, 0, 0),
    1: (39, 0, 0),
    2: (32, 0, 0),
    3: (32, 1, 2),
    4: (38, 1, 2),
    6: (7, 1, 2),
    7: (7, 0, 0),
    8: (7, 1, 2),
    9: (7, 0, 0),
    14: (7, 0, 0),
}

# Описания шагов последовательности (llm/info_krs.md)
STEP_DESC = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера в зону погрузки (ПВХ)",
    2: "Ровер в зоне погрузки. Поиск корзины",
    3: "Корзина найдена. Взятие груза и оценка веса",
    4: "Вес груза в норме. Перемещение ровера с грузом в АСС",
    6: "Груз привезён в АСС. Установка груза на весы",
    7: "Взвешивание и проверка развесовки",
    8: "Вес и центр масс груза в допустимых пределах. Помещение груза в ячейку хранения",
    9: "Ровер в АСС. Груз принят",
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

        # 8. Тишина после финала: заряд и статус больше не меняются
        print(f"\n8) Тишина после финала: {QUIET_SEC:.0f} с без пушей "
              f"(заряд {final_charge} зафиксирован)")
        quiet_msgs = await collect_for(ws, QUIET_SEC)
        check("после финала нет пушей (заряд не уменьшается)",
              quiet_msgs == [], quiet_msgs)

    # 9. Переподключение: состояние KRS_MOCK переживает переподключения
    print("\n9) Переподключение: новое соединение видит завершённую задачу")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        msg = await recv_snapshot(ws, 5)
        check_task_state("переподключение: шаг 14, ровер idle, заряд прежний",
                         msg, FINAL_STEP, busy=False, charge=final_charge)

        # 10. Новая задача после завершения: шаг 0, заряд снова 100
        print("\n10) setTask после завершения: новая задача с зарядом 100")
        await ws.send(json.dumps({"setTask": TASK_PAYLOAD}))
        msg = await recv_snapshot(ws, 5)
        check_task_state("новая задача: шаг 0, ровер busy, заряд снова 100",
                         msg, 0, busy=True, charge=CHARGE_FULL)
        print("ВНИМАНИЕ: хвостовая задача продолжает выполняться на сервере "
              "ещё ~110 с (см. docstring теста)")

    # 11. Первое сообщение — не getStatus: ошибка и аккуратное закрытие
    print("\n11) Первое сообщение {'foo': 1}: ошибка и закрытие соединения")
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