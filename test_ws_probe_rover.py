"""Тестовый websocket-клиент для проверки заглушки ровера (probe_for_server_v2.py).

Протокол ровера (llm/info_rover.md): getStatus отвечает снапшотом статуса,
команды pause/continue меняют состояние ровера. Заглушка (services/mock_rover.py)
пушит снапшот статуса в каждое открытое соединение при изменении любого
поля ровера; команда, не меняющая состояние (повторный pause), пуша
не вызывает. Задачные поля статуса (navigation, lift, loaded, state,
task_id, taskNum, charge) пишет только заглушка КРС (services/mock_krs.py):
состояние роверов одинаково в /api/v1/krs и /api/v1/rovers/{id_rover}.
Ровер должен быть зарегистрирован в реестре ROVERS сервера
(ключ реестра — id ровера в пути): подключение к незарегистрированному id
отклоняется при коннекте сообщением {"REQUEST_ERROR": "Нет зарегистрированного
ровера"} без чтения первого сообщения. Состояние ровера переживает
переподключения клиента.

Сценарии:
1. getStatus:0      -> стартовый снапшот ROO1: все 9 ключей со значениями
                       по умолчанию (charge 100, ready true, faults [],
                       navigation 7 (в АСС), loaded 0, lift 0, state "idle",
                       task_id null, taskNum 0)
2. pause:0          -> сервер сам пушит новый снапшот: ready false, faults [1]
3. повторный pause   -> состояние не меняется: пуша нет (тишина)
4. continue:0       -> сервер пушит снапшот: ready true, faults []
5. {foo: 1}         -> неверная команда: {"error": ...}, соединение живо
6. невалидный JSON  -> сырой текст {pause: 0}: {"error": ...}, соединение живо
7. переподключение  -> состояние ровера сохраняется между соединениями
8. незарегистрированный id -> при коннекте без чтения первого сообщения
                       приходит {"REQUEST_ERROR": "Нет зарегистрированного
                       ровера"}, соединение закрывается
9. повторный getStatus в одном соединении — каждый раз свежий снапшот
10. первое сообщение без getStatus -> {"error": ...}, соединение закрыто
11. невалидный JSON первым сообщением -> {"error": ...}, соединение закрыто
12. два соединения  -> пуш изменения статуса приходит в оба открытых
                       соединения одного ровера
13. задача КРС       -> setTask в соединении /api/v1/krs переводит ровер
                        в busy (шаг 0, затем шаг 1: navigation 7 -> 33),
                        robotStatus в снапшоте КРС совпадает со статусом
                        ровера; pause замораживает прогресс задачи
                        (тишина 16 с > интервала шага 12 с), continue
                        возобновляет; finish возвращает исходное
                        состояние ровера, в КРС tasks []
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/rovers"

# URL эндпоинта КРС (для сценария влияния задачи КРС на ровера)
URL_KRS = "ws://127.0.0.1:8000/api/v1/krs"

# Зарегистрированный в ROVERS сервера id ровера (probe_for_server_v2.py)
ROVER_ID = "R001"

# Незарегистрированный id — для проверки REQUEST_ERROR
UNREGISTERED_ID = "R99"

# Стартовый снапшот ровера (services/mock_rover.py, llm/info_rover.md,
# llm/info_krs.md: navigation 7 — ровер в АСС, task_id null)
DEFAULT_STATUS = {
    "charge": 100,
    "ready": True,
    "faults": [],
    "navigation": 7,
    "loaded": 0,
    "lift": 0,
    "state": "idle",
    "task_id": None,
    "taskNum": 0,
}

# Снапшот ровера в паузе (llm/info_rover.md): ready false, faults [1]
PAUSED_STATUS = dict(DEFAULT_STATUS, ready=False, faults=[1])

# taskInputPayload задачи 1 (llm/info_krs.md) — для сценария влияния КРС
KRS_TASK_PAYLOAD = {
    "task_id": "uuid-12",
    "taskNum": 1,
    "basket_id": "А-222",
    "cargoWeight": 56.7,
}

# Ровер на шаге 0 задачи КРС: busy, в АСС, с задачей
BUSY_STEP0 = dict(DEFAULT_STATUS, state="busy",
                  task_id=KRS_TASK_PAYLOAD["task_id"], taskNum=1)
# Ровер в паузе во время задачи: busy + ready false, faults [1]
PAUSED_BUSY = dict(BUSY_STEP0, ready=False, faults=[1])
# Ровер на шаге 1 задачи КРС: движение АСС -> ПВХ (navigation 33)
BUSY_STEP1 = dict(BUSY_STEP0, navigation=33)

# Ответ на подключение к незарегистрированному роверу
REQUEST_ERROR = {"REQUEST_ERROR": "Нет зарегистрированного ровера"}

# Ожидание ответа/пуша от сервера, с
RECV_TIMEOUT = 5.0

# Интервал шагов задачи КРС (services/mock_krs.py), с
STEP_INTERVAL_SEC = 12.0
# Ожидание пуша шага задачи (интервал шага + запас), с
STEP_TIMEOUT = 16.0
# Окно тишины для проверки заморозки задачи (больше интервала шага), с
FREEZE_SILENCE_SEC = 16.0

# Пауза, в течение которой пуша быть не должно, с
SILENCE_SEC = 1.0

# Ожидание закрытия соединения сервером, с
CLOSE_TIMEOUT = 5.0


async def recv_status(ws: websockets.ClientConnection,
                      timeout: float = RECV_TIMEOUT) -> dict:
    """Принимает одно сообщение сервера и печатает его.

    :param ws:      открытое websocket-соединение
    :param timeout: таймаут ожидания сообщения, с
    """
    msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))
    print(f"  <- {msg}")
    return msg


async def check(desc: str, actual: dict, expected: dict) -> bool:
    """Сравнивает ответ с ожидаемым по всем ключам expected."""
    ok = all(actual.get(k) == v for k, v in expected.items())
    verdict = "OK" if ok else "FAIL"
    print(f"[{verdict}] {desc}: ожидалось {expected}, получено {actual}")
    return ok


async def check_silence(ws: websockets.ClientConnection, desc: str) -> None:
    """Проверяет, что за SILENCE_SEC не приходит ни одного сообщения."""
    try:
        msg = await asyncio.wait_for(ws.recv(), timeout=SILENCE_SEC)
        print(f"[FAIL] {desc}: пришёл неожиданный пуш: {msg}")
    except asyncio.TimeoutError:
        print(f"[OK] {desc}")


async def check_silence_for(ws: websockets.ClientConnection, seconds: float,
                            desc: str) -> bool:
    """Проверяет, что за seconds секунд не приходит ни одного сообщения.

    :param ws:      открытое websocket-соединение
    :param seconds: длительность окна тишины, с
    :param desc:    описание проверки
    :return:        True — тишина подтверждена
    """
    try:
        msg = await asyncio.wait_for(ws.recv(), timeout=seconds)
    except asyncio.TimeoutError:
        print(f"[OK] {desc}")
        return True
    print(f"[FAIL] {desc}: пришёл неожиданный пуш: {msg}")
    return False


def krs_robot_status(msg: dict, rover_id: str) -> dict | None:
    """Возвращает robotStatus ровера из снапшота ответа getStatus КРС.

    :param msg:      снапшот ответа getStatus эндпоинта /api/v1/krs
    :param rover_id: идентификатор ровера (R001/R002)
    :return:         robotStatus ровера или None, если его нет в снапшоте
    """
    for rover in msg.get("rovers", []):
        if rover.get("id") == rover_id:
            return rover.get("robotStatus")
    return None


async def connect(rover_id: str) -> websockets.ClientConnection:
    """Открывает соединение и подписывается getStatus-ом."""
    ws = await websockets.connect(f"{URL}/{rover_id}")
    await ws.send(json.dumps({"getStatus": 0}))
    print(f"  -> {{'getStatus': 0}} (ровер {rover_id})")
    return ws


async def get_status(ws: websockets.ClientConnection) -> dict:
    """Шлёт getStatus и возвращает снапшот статуса."""
    await ws.send(json.dumps({"getStatus": 0}))
    print("  -> {'getStatus': 0}")
    return await recv_status(ws)


async def main() -> None:
    failures = 0

    # 1. Стартовый снапшот со значениями по умолчанию
    print(f"1) Подписка: стартовый снапшот ровера {ROVER_ID}")
    async with await connect(ROVER_ID) as ws:
        status = await recv_status(ws)
        if set(DEFAULT_STATUS) <= set(status):
            print("[OK] в снапшоте все ключи протокола")
        else:
            missing = set(DEFAULT_STATUS) - set(status)
            print(f"[FAIL] в снапшоте нет ключей: {sorted(missing)}")
            failures += 1
        failures += not await check("значения по умолчанию", status, DEFAULT_STATUS)

        # 2. pause — сервер сам пушит изменившийся статус
        print("\n2) Пауза: {'pause': 0}")
        await ws.send(json.dumps({"pause": 0}))
        print("  -> {'pause': 0}")
        status = await recv_status(ws)
        failures += not await check("пуш статуса в паузе", status, PAUSED_STATUS)

        # 3. Повторный pause — состояние не меняется, пуша быть не должно
        print("\n3) Повторный pause")
        await ws.send(json.dumps({"pause": 0}))
        print("  -> {'pause': 0}")
        await check_silence(ws, "повторный pause не меняет состояние — пуша нет")
        status = await get_status(ws)
        failures += not await check("getStatus подтверждает паузу", status, PAUSED_STATUS)

        # 4. continue — сервер пушит возврат в готовность
        print("\n4) Снятие с паузы: {'continue': 0}")
        await ws.send(json.dumps({"continue": 0}))
        print("  -> {'continue': 0}")
        status = await recv_status(ws)
        failures += not await check("пуш статуса после снятия с паузы", status, DEFAULT_STATUS)

        # 5. Неверная команда — ошибка, соединение живо
        print("\n5) Неверная команда: {'foo': 1}")
        await ws.send(json.dumps({"foo": 1}))
        print("  -> {'foo': 1}")
        msg = await recv_status(ws)
        if "error" in msg:
            print(f"[OK] сервер ответил ошибкой: {msg['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
            failures += 1
        status = await get_status(ws)
        failures += not await check("соединение живо после неверной команды", status,
                                    DEFAULT_STATUS)

        # 6. Невалидный JSON — ошибка, соединение живо
        #    (в документации llm/info_rover.md примеры команд записаны
        #    без кавычек у ключей — клиент мог послать именно такой текст)
        print("\n6) Невалидный JSON: сырой текст {pause: 0}")
        await ws.send("{pause: 0}")
        print("  -> {pause: 0}")
        msg = await recv_status(ws)
        if "error" in msg:
            print(f"[OK] сервер ответил ошибкой: {msg['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
            failures += 1
        status = await get_status(ws)
        failures += not await check("соединение живо после невалидного JSON", status,
                                    DEFAULT_STATUS)

        # 9. Повторный getStatus в том же соединении — свежий снапшот
        print("\n9) Повторный getStatus в том же соединении")
        status2 = await get_status(ws)
        failures += not await check("повторный снапшот не изменился", status2, DEFAULT_STATUS)

    # 7. Переподключение: состояние ровера сохраняется
    print(f"\n7) Переподключение: состояние ровера {ROVER_ID} сохраняется")
    async with await connect(ROVER_ID) as ws:
        status = await recv_status(ws)
        failures += not await check("ровер жив и готов после снятия с паузы", status,
                                    DEFAULT_STATUS)
        # пауза перед отключением: пуш подтверждает, состояние должно
        # пережить reconnect
        await ws.send(json.dumps({"pause": 0}))
        print("  -> {'pause': 0}")
        status = await recv_status(ws)
        failures += not await check("пуш паузы перед отключением", status, PAUSED_STATUS)
    async with await connect(ROVER_ID) as ws:
        status = await recv_status(ws)
        failures += not await check("после переподключения ровер всё ещё в паузе", status,
                                    PAUSED_STATUS)
        # возвращаем ровер в исходное состояние для повторных прогонов теста
        await ws.send(json.dumps({"continue": 0}))
        print("  -> {'continue': 0}")
        status = await recv_status(ws)
        failures += not await check("пуш снятия с паузы", status, DEFAULT_STATUS)

    # 8. Незарегистрированный ровер: REQUEST_ERROR при коннекте,
    #    первое сообщение отправлять не нужно
    print(f"\n8) Незарегистрированный ровер: подключение к {UNREGISTERED_ID}")
    async with websockets.connect(f"{URL}/{UNREGISTERED_ID}") as ws:
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT))
        print(f"  <- {msg}")
        if msg == REQUEST_ERROR:
            print("[OK] при коннекте получен REQUEST_ERROR")
        else:
            print(f"[FAIL] ожидалось {REQUEST_ERROR}, получено: {msg}")
            failures += 1
        try:
            await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT)
            print("[FAIL] соединение не закрыто")
            failures += 1
        except websockets.ConnectionClosed as ex:
            print(f"[OK] соединение закрыто сервером: code={ex.code}")

    # 10. Первое сообщение без getStatus — ошибка и закрытие соединения
    print("\n10) Первое сообщение без getStatus: {'pause': 0}")
    async with websockets.connect(f"{URL}/{ROVER_ID}") as ws:
        await ws.send(json.dumps({"pause": 0}))
        print("  -> {'pause': 0}")
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT))
        print(f"  <- {msg}")
        if "error" in msg:
            print("[OK] сервер ответил ошибкой на первую команду без getStatus")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
            failures += 1
        try:
            await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT)
            print("[FAIL] соединение не закрыто")
            failures += 1
        except websockets.ConnectionClosed as ex:
            print(f"[OK] соединение закрыто сервером: code={ex.code}")

    # 11. Невалидный JSON первым сообщением — ошибка и закрытие соединения
    print("\n11) Первое сообщение — невалидный JSON: {getStatus: 0}")
    async with websockets.connect(f"{URL}/{ROVER_ID}") as ws:
        await ws.send("{getStatus: 0}")
        print("  -> {getStatus: 0}")
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT))
        print(f"  <- {msg}")
        if "error" in msg:
            print("[OK] сервер ответил ошибкой на невалидный JSON")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
            failures += 1
        try:
            await asyncio.wait_for(ws.recv(), timeout=CLOSE_TIMEOUT)
            print("[FAIL] соединение не закрыто")
            failures += 1
        except websockets.ConnectionClosed as ex:
            print(f"[OK] соединение закрыто сервером: code={ex.code}")

    # 12. Два одновременных соединения к одному роверу: пуш изменения
    #     приходит в оба
    print(f"\n12) Два соединения к {ROVER_ID}: пуш приходит в оба")
    async with await connect(ROVER_ID) as ws_a:
        status_a = await recv_status(ws_a)
        failures += not await check("соединение A: снапшот по умолчанию", status_a,
                                    DEFAULT_STATUS)
        async with await connect(ROVER_ID) as ws_b:
            status_b = await recv_status(ws_b)
            failures += not await check("соединение B: снапшот по умолчанию", status_b,
                                        DEFAULT_STATUS)
            # пауза из соединения B — пуш должен прийти и в A, и в B
            await ws_b.send(json.dumps({"pause": 0}))
            print("  -> {'pause': 0} (соединение B)")
            status_b = await recv_status(ws_b)
            failures += not await check("пуш в соединение B", status_b, PAUSED_STATUS)
            status_a = await recv_status(ws_a)
            failures += not await check("пуш в соединение A", status_a, PAUSED_STATUS)
            # снятие с паузы для повторных прогонов теста
            await ws_b.send(json.dumps({"continue": 0}))
            print("  -> {'continue': 0} (соединение B)")
            status_b = await recv_status(ws_b)
            failures += not await check("снятие с паузы в B", status_b, DEFAULT_STATUS)
            status_a = await recv_status(ws_a)
            failures += not await check("снятие с паузы в A", status_a, DEFAULT_STATUS)

    # 13. Задача КРС управляет состоянием ровера: setTask в соединении КРС
    #     меняет статус R001 (busy, шаги 0 и 1) одинаково в обоих
    #     эндпоинтах; pause замораживает прогресс задачи, continue
    #     возобновляет; finish возвращает ровер в исходное состояние
    print("\n13) Задача КРС управляет состоянием ровера (setTask/pause/continue/finish)")
    async with websockets.connect(URL_KRS) as ws_krs:
        await ws_krs.send(json.dumps({"getStatus": 0}))
        print("  -> {'getStatus': 0} (соединение КРС)")
        await recv_status(ws_krs)  # стартовый снапшот КРС
        async with await connect(ROVER_ID) as ws:
            status = await recv_status(ws)
            failures += not await check("стартовый снапшот ровера", status, DEFAULT_STATUS)

            # постановка задачи: ровер становится busy на шаге 0
            await ws_krs.send(json.dumps({"setTask": KRS_TASK_PAYLOAD}))
            print("  -> setTask (соединение КРС)")
            status = await recv_status(ws)
            failures += not await check("ровер busy на шаге 0", status, BUSY_STEP0)
            krs_msg = await recv_status(ws_krs)
            failures += not await check("robotStatus R001 в снапшоте КРС совпадает",
                                        krs_robot_status(krs_msg, ROVER_ID) or {}, BUSY_STEP0)

            # pause: ровер в паузе, прогресс задачи заморожен
            await ws.send(json.dumps({"pause": 0}))
            print("  -> {'pause': 0}")
            status = await recv_status(ws)
            failures += not await check("ровер в паузе во время задачи", status, PAUSED_BUSY)
            krs_msg = await recv_status(ws_krs)
            failures += not await check("пауза видна в robotStatus КРС",
                                        krs_robot_status(krs_msg, ROVER_ID) or {}, PAUSED_BUSY)
            # заморозка: за окно больше интервала шага (12 с) нет пушей
            failures += not await check_silence_for(
                ws, FREEZE_SILENCE_SEC,
                f"в паузе шаги не идут (тишина {FREEZE_SILENCE_SEC:.0f} с > 12 с)")

            # continue: пауза снята, отсчёт шага продолжается с места остановки
            await ws.send(json.dumps({"continue": 0}))
            print("  -> {'continue': 0}")
            status = await recv_status(ws)
            failures += not await check("ровер готов, задача продолжается", status, BUSY_STEP0)
            krs_msg = await recv_status(ws_krs)
            failures += not await check("готовность видна в robotStatus КРС",
                                        krs_robot_status(krs_msg, ROVER_ID) or {}, BUSY_STEP0)

            # шаг 1 возобновился: navigation 33 (движение АСС -> ПВХ)
            status = await recv_status(ws, timeout=STEP_TIMEOUT)
            failures += not await check("шаг 1 после снятия паузы: navigation 33",
                                        status, BUSY_STEP1)
            krs_msg = await recv_status(ws_krs, timeout=STEP_TIMEOUT)
            failures += not await check("шаг 1 в robotStatus КРС",
                                        krs_robot_status(krs_msg, ROVER_ID) or {}, BUSY_STEP1)

            # снятие задачи через КРС: ровер возвращается в исходное состояние
            await ws_krs.send(json.dumps({
                "setTask": {"task_id": KRS_TASK_PAYLOAD["task_id"],
                            "taskNum": 1, "finish": True}
            }))
            print("  -> setTask finish (соединение КРС)")
            status = await recv_status(ws)
            failures += not await check("после снятия задачи ровер в исходном состоянии",
                                        status, DEFAULT_STATUS)
            krs_msg = await recv_status(ws_krs)
            tasks_empty = krs_msg.get("tasks") == []
            verdict = "OK" if tasks_empty else "FAIL"
            print(f"[{verdict}] в КРС после снятия задачи tasks []: {krs_msg.get('tasks')}")
            failures += not tasks_empty

    print(f"\nТест завершён: {'все проверки OK' if not failures else f'провалено проверок: {failures}'}")


if __name__ == "__main__":
    asyncio.run(main())
