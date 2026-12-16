"""Тестовый websocket-клиент для проверки заглушки ПЛК микроклимата (probe_for_server_v2.py).

Особенность протокола сервера: сервер отправляет накопительный словарь статусов.
Заглушка микроклимата (services/mock_microclimat.py) обновляет случайные теги
temp (10.0-20.0 °C) и microclimate (биты 0-14) фоновым циклом раз в 10 с
(RANDOM_UPDATE_SEC), поэтому канал спокоен: пуши приходят только на команды,
ошибки и обновления случайных тегов. Сбор сообщений — «до тишины», как в
test_ws_probe_light.py; сценарий 2 отдельно ждёт обновления случайных значений.

Сценарии (по llm/info_microclimat.md):
1. getStatus:0      -> стартовый снапшот: ключи microclimate, temp, setTemp;
                       уставка setTemp == 15.0 (значение по умолчанию)
2. случайность      -> temp и microclimate обновляются раз в 10 с
                       (сценарий ждёт до 15 с)
3. {setTemp: 18.5}  -> уставка изменена и возвращается в ключе setTemp
4. {setTemp: 20}    -> целочисленная уставка тоже принимается
5. {setTemp: 10.0}  -> нижняя граница диапазона принимается
6. {foo: 1}         -> неверная команда: сервер отвечает {"error": ...}
7. {getStatus: 0}   -> повторный getStatus: error сбрасывается,
                       уставка сохраняется в снапшоте
8. {setTemp: 12.5}  -> команда после сброса: пуши без error
9. невалидный JSON  -> сырой текст {setTemp: 20.0}: сервер отвечает
                       {"error": ...}, соединение не рвётся
10. setTemp строкой -> {"setTemp": "20.0"}: ясная ошибка «значение
                        должно быть числом», соединение живо
11. инварианты      -> temp в [10.0, 20.0], microclimate в битах 0-14
                        во всех сообщениях теста
12. переподключение -> новое соединение: свежая заглушка, уставка снова 15.0
13. невалидный JSON -> сырое {getStatus: 0} первым сообщением: сервер
                        отвечает {"error": ...} и аккуратно закрывает
                        соединение (без ASGI-исключения)
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/conditioning"

# Диапазоны протокола (llm/info_microclimat.md)
TEMP_MIN = 10.0
TEMP_MAX = 20.0
STATUS_MASK = 0b111111111111111  # биты 0-14 статуса microclimate

# Стартовая уставка заглушки (services/mock_microclimat.py)
SET_TEMP_DEFAULT = 15.0

# Пауза тишины для сбора сообщений: период подписки 0.5 с + запас
QUIET_SEC = 2.0

# Ожидание обновления случайных тегов: цикл заглушки — 10 с + запас
REGEN_WAIT_SEC = 15.0

# История значений случайных тегов (сценарий 2) и нарушения диапазонов (сценарий 9)
temp_history: list = []
microclimate_history: list = []
range_violations: list[str] = []


def check_message(msg: dict) -> None:
    """Проверяет протокольные диапазоны в одном сообщении, ведёт историю значений."""
    if "temp" in msg:
        temp = msg["temp"]
        temp_history.append(temp)
        if not (isinstance(temp, (int, float)) and TEMP_MIN <= temp <= TEMP_MAX):
            range_violations.append(f"temp вне диапазона 10.0-20.0: {temp}")
    if "microclimate" in msg:
        microclimate = msg["microclimate"]
        microclimate_history.append(microclimate)
        if not (isinstance(microclimate, int) and 0 <= microclimate <= STATUS_MASK):
            range_violations.append(f"microclimate вне битов 0-14: {microclimate}")


async def collect_until_quiet(ws: websockets.ClientConnection, quiet: float = QUIET_SEC) -> tuple[dict, dict]:
    """Собирает сообщения, пока они приходят; возвращает накопленный статус.

    Каждое сообщение сервера — накопительный словарь статусов, поэтому
    последнее сообщение уже содержит все накопленные ключи.
    :param ws:    открытое websocket-соединение
    :param quiet: пауза тишины, после которой сбор завершается, с
    :return:      (накопленный статус, последнее сообщение)
    """
    status: dict = {}
    last: dict = {}
    while True:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=quiet)
        except asyncio.TimeoutError:
            return status, last
        msg = json.loads(raw)
        print(f"  <- {msg}")
        status.update(msg)
        last = msg
        check_message(msg)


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
        status, last = await collect_until_quiet(ws)
        missing = [k for k in ("microclimate", "temp", "setTemp") if k not in status]
        if missing:
            print(f"[FAIL] в стартовом снапшоте нет ключей: {missing}")
        else:
            print("[OK] в снапшоте все ключи: microclimate, temp, setTemp")
        await check("уставка по умолчанию 15.0", last, {"setTemp": SET_TEMP_DEFAULT})

        # 2. Случайность: случайные теги обновляются фоновым циклом раз в 10 с
        print("\n2) Случайность: жду обновления случайных значений (раз в 10 с)")
        temp0, mc0 = last.get("temp"), last.get("microclimate")
        regenerated = False
        try:
            while not regenerated:
                raw = await asyncio.wait_for(ws.recv(), timeout=REGEN_WAIT_SEC)
                msg = json.loads(raw)
                print(f"  <- {msg}")
                status.update(msg)
                last = msg
                check_message(msg)
                regenerated = (msg.get("temp", temp0) != temp0
                               or msg.get("microclimate", mc0) != mc0)
        except asyncio.TimeoutError:
            pass
        # досбор до тишины: оба случайных тега обновляются одним циклом заглушки
        if regenerated:
            status, last = await collect_until_quiet(ws)
        if regenerated and (last.get("temp") != temp0 or last.get("microclimate") != mc0):
            print(f"[OK] значения обновились: temp {temp0} -> {last.get('temp')}, "
                  f"microclimate {mc0} -> {last.get('microclimate')}")
        else:
            print(f"[FAIL] за {REGEN_WAIT_SEC} с случайные значения не обновились")

        # 3. Уставка (вещественное число)
        print("\n3) Уставка (float): {'setTemp': 18.5}")
        await ws.send(json.dumps({"setTemp": 18.5}))
        status, last = await collect_until_quiet(ws)
        await check("уставка изменена на 18.5", last, {"setTemp": 18.5})

        # 4. Уставка (целое число)
        print("\n4) Уставка (int): {'setTemp': 20}")
        await ws.send(json.dumps({"setTemp": 20}))
        status, last = await collect_until_quiet(ws)
        await check("целочисленная уставка принята", last, {"setTemp": 20})

        # 5. Нижняя граница диапазона уставки
        print("\n5) Граница диапазона: {'setTemp': 10.0}")
        await ws.send(json.dumps({"setTemp": 10.0}))
        status, last = await collect_until_quiet(ws)
        await check("граничная уставка принята", last, {"setTemp": 10.0})

        # 6. Неверная команда — сервер отвечает ошибкой
        print("\n6) Неверная команда: {'foo': 1}")
        await ws.send(json.dumps({"foo": 1}))
        status, last = await collect_until_quiet(ws)
        if "error" in status:
            print(f"[OK] сервер ответил ошибкой: {status['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")

        # 7. Повторный getStatus — накопленная ошибка сбрасывается,
        #    клиент получает чистый снапшот статусов
        print("\n7) Повторный getStatus: {'getStatus': 0} — ошибка должна сброситься")
        await ws.send(json.dumps({"getStatus": 0}))
        status, last = await collect_until_quiet(ws)
        await check("снапшот без error, уставка сохранена", last, {"setTemp": 10.0})
        if "error" in last:
            print(f"[FAIL] ошибка не сброшена: {last['error']}")
        else:
            print("[OK] ключ error отсутствует")

        # 8. Команда после сброса — пуши без error
        print("\n8) Уставка после сброса: {'setTemp': 12.5}")
        await ws.send(json.dumps({"setTemp": 12.5}))
        status, last = await collect_until_quiet(ws)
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
        status, last = await collect_until_quiet(ws)
        if "error" in status:
            print(f"[OK] сервер ответил ошибкой: {status['error']}")
        else:
            print("[FAIL] сообщение об ошибке не пришло")
        # соединение должно остаться живым: следующая команда обрабатывается
        await ws.send(json.dumps({"setTemp": 12.5}))
        status, last = await collect_until_quiet(ws)
        await check("соединение живо, команда после невалидного JSON принята", last,
                    {"setTemp": 12.5})

        # 10. Уставка строкой — сервер отвечает ясной ошибкой, соединение живо
        print("\n10) Значение строкой: {'setTemp': '20.0'}")
        await ws.send(json.dumps({"setTemp": "20.0"}))
        status, last = await collect_until_quiet(ws)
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
        status, last = await collect_until_quiet(ws)
        await check("соединение живо, команда после строковой уставки принята", last,
                    {"setTemp": 16.0})

    # 11. Инварианты протокольных диапазонов во всех сообщениях теста
    print("\n11) Диапазоны протокола во всех сообщениях теста")
    if range_violations:
        print(f"[FAIL] нарушения: {range_violations}")
    else:
        print(f"[OK] все {len(temp_history)} значений temp в [10.0, 20.0] и "
              f"{len(microclimate_history)} значений microclimate в битах 0-14")

    # 12. Переподключение: новое соединение — свежая заглушка
    #     (FakeMicroclimatClient создаётся на каждое соединение)
    print("\n12) Переподключение: новое соединение получает свежие значения")
    async with websockets.connect(URL) as ws:
        await ws.send(json.dumps({"getStatus": 0}))
        status, last = await collect_until_quiet(ws)
        await check("новое соединение: уставка снова 15.0", last, {"setTemp": SET_TEMP_DEFAULT})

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
