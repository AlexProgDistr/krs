"""Тестовый websocket-клиент для проверки заглушки ПЛК микроклимата (probe_for_server_v2.py).

Особенность протокола сервера: сервер отправляет накопительный словарь статусов.
Заглушка микроклимата (services/mock_microclimat.py) по llm/info_microclimat_v2.md
меняет температуру плавно со скоростью 0.2 °C/с в диапазоне 12.0-18.0 °C
«туда и обратно» и пересчитывает биты статуса (0 и 2-5) от уставки с гистерезисом;
шаг имитации — 1 с (SIM_STEP_SEC). Поэтому канал никогда не «затихает»: пуши
приходят примерно раз в секунду, и сбор сообщений ведётся фиксированными окнами
COLLECT_SEC, а не «до тишины», как в test_ws_probe_light.py; сценарий 2 отдельно
проверяет плавность хода температуры.

Сценарии (по llm/info_microclimat_v2.md, раздел «Важно»):
1. getStatus:0      -> стартовый снапшот: ключи microclimate, temp, setTemp;
                       уставка setTemp == 15.0 (значение по умолчанию),
                       температура стартует с 15.0 °C
2. плавность        -> температура меняется на 0.2 °C за шаг (раз в 1 с),
                       направление меняется только у границ 12.0 / 18.0 °C
3. {setTemp: 18.5}  -> уставка изменена и возвращается в ключе setTemp
4. {setTemp: 20}    -> целочисленная уставка тоже принимается
5. {setTemp: 10.0}  -> уставка ниже диапазона температуры принимается
6. {foo: 1}         -> неверная команда: сервер отвечает {"error": ...}
7. {getStatus: 0}   -> повторный getStatus: error сбрасывается,
                       уставка сохраняется в снапшоте
8. {setTemp: 12.5}  -> команда после сброса: пуши без error
9. невалидный JSON  -> сырой текст {setTemp: 20.0}: сервер отвечает
                       {"error": ...}, соединение не рвётся
10. setTemp строкой -> {"setTemp": "20.0"}: ясная ошибка «значение
                        должно быть числом», соединение живо
11. инварианты      -> temp в [12.0, 18.0]; в microclimate равны нулю
                        биты 1, 6-14 (разрешены только биты 0 и 2-5)
                        во всех сообщениях теста
12. переподключение -> новое соединение: свежая заглушка, уставка снова 15.0,
                        температура снова стартует с 15.0 °C
13. невалидный JSON -> сырое {getStatus: 0} первым сообщением: сервер
                        отвечает {"error": ...} и аккуратно закрывает
                        соединение (без ASGI-исключения)
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/conditioning"

# Диапазоны протокола (llm/info_microclimat_v2.md, раздел «Важно»)
TEMP_MIN = 12.0
TEMP_MAX = 18.0
TEMP_STEP = 0.2          # изменение температуры за шаг имитации, °C
TEMP_START = 15.0        # стартовая температура заглушки, °C
STATUS_ALLOWED_BITS = 0b111101  # биты 0, 2-5; биты 1, 6-14 всегда равны 0

# Стартовая уставка заглушки (services/mock_microclimat.py)
SET_TEMP_DEFAULT = 15.0

# Окно сбора сообщений: шаг имитации 1 с + период подписки 0.5 с + запас
COLLECT_SEC = 2.5

# Окно наблюдения плавного хода температуры, с
SMOOTH_SEC = 12.0

# История значений temp (сценарии 2 и 11) и нарушения диапазонов (сценарий 11)
temp_history: list = []
microclimate_history: list = []
range_violations: list[str] = []


def check_message(msg: dict) -> None:
    """Проверяет протокольные диапазоны в одном сообщении, ведёт историю значений."""
    if "temp" in msg:
        temp = msg["temp"]
        temp_history.append(temp)
        if not (isinstance(temp, (int, float)) and TEMP_MIN <= temp <= TEMP_MAX):
            range_violations.append(f"temp вне диапазона 12.0-18.0: {temp}")
    if "microclimate" in msg:
        microclimate = msg["microclimate"]
        microclimate_history.append(microclimate)
        if not (isinstance(microclimate, int) and 0 <= microclimate <= 0b111111111111111):
            range_violations.append(f"microclimate вне битов 0-14: {microclimate}")
        if microclimate & ~STATUS_ALLOWED_BITS:
            range_violations.append(
                f"в microclimate есть запрещённые биты 1, 6-14: {microclimate:#b}")


async def collect_for(ws: websockets.ClientConnection, seconds: float) -> tuple[dict, dict]:
    """Собирает сообщения фиксированное время; возвращает накопленный статус.

    Каждое сообщение сервера — накопительный словарь статусов, поэтому
    последнее сообщение уже содержит все накопленные ключи.
    :param ws:       открытое websocket-соединение
    :param seconds:  длительность окна сбора, с
    :return:         (накопленный статус, последнее сообщение)
    """
    status: dict = {}
    last: dict = {}
    loop = asyncio.get_event_loop()
    deadline = loop.time() + seconds
    while True:
        timeout = deadline - loop.time()
        if timeout <= 0:
            return status, last
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
        except asyncio.TimeoutError:
            return status, last
        msg = json.loads(raw)
        print(f"  <- {msg}")
        status.update(msg)
        last = msg
        check_message(msg)


def check_smooth(temps: list) -> list[str]:
    """Проверяет плавность хода температуры по истории значений.

    Последовательные (с дедупликацией равных соседей) значения должны
    отличаться ровно на TEMP_STEP, а направление (знак шага) может
    меняться только на границах диапазона TEMP_MIN-TEMP_MAX.
    :param temps: значения temp в порядке прихода
    :return:      список строк-нарушений (пустой, если ход плавный)
    """
    violations: list[str] = []
    # дедупликация: статус и температура одного шага могут уйти двумя пушами
    dedup = [t for i, t in enumerate(temps) if i == 0 or t != temps[i - 1]]
    for prev, cur in zip(dedup, dedup[1:]):
        diff = cur - prev
        if abs(abs(diff) - TEMP_STEP) > 1e-6:
            violations.append(f"шаг не {TEMP_STEP} °C: {prev} -> {cur}")
    # смена направления допустима только на границах диапазона
    for (t0, t1), (t2, t3) in zip(zip(dedup, dedup[1:]), zip(dedup[1:], dedup[2:])):
        if (t1 - t0) * (t3 - t2) < 0 and t1 not in (TEMP_MIN, TEMP_MAX):
            violations.append(f"разворот вне границ 12.0/18.0: {t0} -> {t1} -> {t2} -> {t3}")
    return violations


async def check(desc: str, actual: dict, expected: dict) -> None:
    """Сравнивает накопленный статус с ожидаемым по нужным ключам."""
    ok = all(actual.get(k) == v for k, v in expected.items())
    verdict = "OK" if ok else "FAIL"
    print(f"[{verdict}] {desc}: ожидалось {expected}, накоплено {actual}")


async def main() -> None:
    async with websockets.connect(URL) as ws:
        # 1. Подписка и стартовый снапшот
        print("1) Подписка: отправляю {'getStatus': 0}")
        await ws.send(json.dumps({"getStatus": 0}))
        # индекс истории temp: первое значение окна — стартовая температура
        temp_idx = len(temp_history)
        status, last = await collect_for(ws, COLLECT_SEC)
        missing = [k for k in ("microclimate", "temp", "setTemp") if k not in status]
        if missing:
            print(f"[FAIL] в стартовом снапшоте нет ключей: {missing}")
        else:
            print("[OK] в снапшоте все ключи: microclimate, temp, setTemp")
        await check("уставка по умолчанию 15.0", last, {"setTemp": SET_TEMP_DEFAULT})
        first_temp = temp_history[temp_idx] if len(temp_history) > temp_idx else None
        await check("температура стартует с 15.0", {"temp": first_temp}, {"temp": TEMP_START})

        # 2. Плавность: температура меняется на 0.2 °C за шаг,
        #    направление меняется только у границ 12.0 / 18.0 °C
        print(f"\n2) Плавность: собираю значения temp {SMOOTH_SEC:.0f} с")
        smooth_start = len(temp_history)
        status, last = await collect_for(ws, SMOOTH_SEC)
        smooth = temp_history[smooth_start:]
        print(f"  значения temp: {smooth}")
        violations = check_smooth(smooth)
        if len(smooth) < 2:
            print(f"[FAIL] за {SMOOTH_SEC} с пришло меньше двух значений temp: {smooth}")
        elif violations:
            print(f"[FAIL] нарушения плавности: {violations}")
        else:
            print(f"[OK] {len(smooth)} значений: шаг {TEMP_STEP} °C, "
                  "развороты только у границ диапазона")

        # 3. Уставка (вещественное число)
        print("\n3) Уставка (float): {'setTemp': 18.5}")
        await ws.send(json.dumps({"setTemp": 18.5}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("уставка изменена на 18.5", last, {"setTemp": 18.5})

        # 4. Уставка (целое число)
        print("\n4) Уставка (int): {'setTemp': 20}")
        await ws.send(json.dumps({"setTemp": 20}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("целочисленная уставка принята", last, {"setTemp": 20})

        # 5. Уставка ниже диапазона температуры
        print("\n5) Уставка ниже диапазона: {'setTemp': 10.0}")
        await ws.send(json.dumps({"setTemp": 10.0}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("уставка 10.0 принята", last, {"setTemp": 10.0})

        # 6. Неверная команда — сервер отвечает ошибкой
        print("\n6) Неверная команда: {'foo': 1}")
        await ws.send(json.dumps({"foo": 1}))
        status, last = await collect_for(ws, COLLECT_SEC)
        if "error" in status:
            print(f"[OK] сервер ответил ошибкой: {status['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")

        # 7. Повторный getStatus — накопленная ошибка сбрасывается,
        #    клиент получает чистый снапшот статусов
        print("\n7) Повторный getStatus: {'getStatus': 0} — ошибка должна сброситься")
        await ws.send(json.dumps({"getStatus": 0}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("снапшот без error, уставка сохранена", last, {"setTemp": 10.0})
        if "error" in last:
            print(f"[FAIL] ошибка не сброшена: {last['error']}")
        else:
            print("[OK] ключ error отсутствует")

        # 8. Команда после сброса — пуши без error
        print("\n8) Уставка после сброса: {'setTemp': 12.5}")
        await ws.send(json.dumps({"setTemp": 12.5}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("уставка изменена на 12.5", last, {"setTemp": 12.5})
        if "error" in last:
            print(f"[FAIL] error вернулся: {last['error']}")
        else:
            print("[OK] ключ error отсутствует")

        # 9. Невалидный JSON — сервер отвечает ошибкой, не отключая клиента
        #    (в документации llm/info_microclimat.md примеры команд записаны
        #    без кавычек у ключей — клиент мог послать именно такой текст)
        print("\n9) Невалидный JSON: сырой текст {setTemp: 20.0}")
        await ws.send("{setTemp: 20.0}")
        status, last = await collect_for(ws, COLLECT_SEC)
        if "error" in status:
            print(f"[OK] сервер ответил ошибкой: {status['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
        # соединение должно остаться живым: следующая команда обрабатывается
        await ws.send(json.dumps({"setTemp": 12.5}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("соединение живо, команда после невалидного JSON принята", last,
                    {"setTemp": 12.5})

        # 10. Уставка строкой — сервер отвечает ясной ошибкой, соединение живо
        print("\n10) Значение строкой: {'setTemp': '20.0'}")
        await ws.send(json.dumps({"setTemp": "20.0"}))
        status, last = await collect_for(ws, COLLECT_SEC)
        err = status.get("error", "")
        if err:
            print(f"[OK] сервер ответил ошибкой: {err}")
            if "referenced before assignment" in err:
                print("[FAIL] ошибка без изменений: старый баг с 'dv'")
            elif "должно быть числом" not in err:
                print("[FAIL] неожиданный текст ошибки")
            else:
                print("[OK] текст ошибки ясный")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
        # соединение должно остаться живым: следующая команда обрабатывается
        await ws.send(json.dumps({"setTemp": 16.0}))
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("соединение живо, команда после строковой уставки принята", last,
                    {"setTemp": 16.0})

    # 11. Инварианты протокольных диапазонов во всех сообщениях теста
    print("\n11) Диапазоны протокола во всех сообщениях теста")
    if range_violations:
        print(f"[FAIL] нарушения: {range_violations}")
    else:
        print(f"[OK] все {len(temp_history)} значений temp в [12.0, 18.0] и "
              f"{len(microclimate_history)} значений microclimate "
              "только из битов 0, 2-5")

    # 12. Переподключение: новое соединение — свежая заглушка
    #     (FakeMicroclimatClient создаётся на каждое соединение)
    print("\n12) Переподключение: новое соединение получает свежие значения")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        temp_idx = len(temp_history)
        status, last = await collect_for(ws, COLLECT_SEC)
        await check("новое соединение: уставка снова 15.0", last, {"setTemp": SET_TEMP_DEFAULT})
        first_temp = temp_history[temp_idx] if len(temp_history) > temp_idx else None
        await check("новое соединение: температура снова 15.0",
                    {"temp": first_temp}, {"temp": TEMP_START})

    # 13. Невалидный JSON первым сообщением — сервер отвечает ошибкой
    #     и закрывает соединение без ASGI-исключения
    print("\n13) Первое сообщение — невалидный JSON: {getStatus: 0}")
    async with websockets.connect(URL) as ws:
        await ws.send("{getStatus: 0}")
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
        print(f"  <- {msg}")
        if "error" in msg:
            print("[OK] сервер ответил ошибкой на невалидный JSON")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
        # после ошибки сервер должен аккуратно закрыть соединение
        try:
            await asyncio.wait_for(ws.recv(), timeout=5)
            print("[FAIL] соединение не закрыто")
        except websockets.ConnectionClosed as ex:
            print(f"[OK] соединение закрыто сервером: code={ex.code}")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
