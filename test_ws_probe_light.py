"""Тестовый websocket-клиент для проверки заглушки ПЛК освещения (probe_for_server_v2.py).

Особенность протокола сервера: каждое уведомление несёт один изменённый тег,
сервер отправляет накопительный словарь статусов. Поэтому тест после каждой
команды собирает сообщения до «тишины» в канале (quiet-период) и проверяет
итоговый накопленный статус.

Сценарии (по llm/info_light.md):
1. getStatus:0           -> стартовые статусы: inside 0 (выключено, авто),
                            outside 16 (ручной режим — бит 4 всегда 1)
2. {light:0, cmdMode:1}  -> ручной режим для всего освещения: inside 16
                            (наружное всегда в ручном и не меняется)
3. {light:1, cmdLight:1} -> внутреннее включено: inside 17 (биты 0 и 4)
4. {light:2, cmdLight:1} -> наружное включено: outside 17 (биты 0 и 4)
5. {light:0, cmdLight:0} -> всё выключено: inside 16, outside 16
6. {light:2, cmdMode:0}  -> наружное игнорирует смену режима: уведомлений быть не должно
7. {light:1, cmdMode:0}  -> внутреннее в автоматическом режиме: inside 0
8. {light:1, foo:1}      -> неверная команда: сервер отвечает {"error": ...}
9. {getStatus:0}         -> повторный getStatus: error сбрасывается,
                            клиент получает чистый снапшот статусов
10. {light:1, cmdLight:1} -> включение после сброса: пуши статусов без error
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/light"

# Ожидаемые битовые статусы (llm/info_light.md)
BIT_CONTACTOR = 1  # бит 0: контактор (1 — включен)
BIT_MANUAL = 16  # бит 4: ручное управление от СВП

QUIET_SEC = 2.0  # пауза тишины: период подписки 0.5 с + запас


async def collect_until_quiet(ws: websockets.ClientConnection, quiet: float = QUIET_SEC) -> dict:
    """Собирает накопительный статус, пока сообщения приходят; печатает каждое."""
    status: dict = {}
    while True:
        try:
            msg = await asyncio.wait_for(ws.recv(), timeout=quiet)
        except asyncio.TimeoutError:
            return status
        delta = json.loads(msg)
        print(f"  <- {delta}")
        status.update(delta)


async def check(desc: str, actual: dict, expected: dict) -> None:
    """Сравнивает накопленный статус с ожидаемым по нужным ключам."""
    ok = all(actual.get(k) == v for k, v in expected.items())
    verdict = "OK" if ok else "FAIL"
    print(f"[{verdict}] {desc}: ожидалось {expected}, накоплено {actual}")


async def main() -> None:
    async with websockets.connect(URL) as ws:
        # 1. Подписка на состояние
        print("1) Подписка: отправляю {'getStatus': 0}")
        await ws.send(json.dumps({"getStatus": 0}))
        status = await collect_until_quiet(ws)
        await check("стартовые статусы (всё выключено, наружное — ручной режим)", status,
                    {"inside": 0, "outside": BIT_MANUAL})

        # 2. Ручной режим для всего освещения
        print("\n2) Ручной режим для всего: {'light': 0, 'cmdMode': 1}")
        await ws.send(json.dumps({"light": 0, "cmdMode": 1}))
        status = await collect_until_quiet(ws)
        await check("внутреннее — ручной режим, наружное не изменилось", status,
                    {"inside": BIT_MANUAL, "outside": BIT_MANUAL})

        # 3. Включение внутреннего освещения
        print("\n3) Включение внутреннего: {'light': 1, 'cmdLight': 1}")
        await ws.send(json.dumps({"light": 1, "cmdLight": 1}))
        status = await collect_until_quiet(ws)
        await check("внутреннее включено (биты 0 и 4)", status,
                    {"inside": BIT_CONTACTOR | BIT_MANUAL, "outside": BIT_MANUAL})

        # 4. Включение наружного освещения
        print("\n4) Включение наружного: {'light': 2, 'cmdLight': 1}")
        await ws.send(json.dumps({"light": 2, "cmdLight": 1}))
        status = await collect_until_quiet(ws)
        await check("наружное включено", status,
                    {"inside": BIT_CONTACTOR | BIT_MANUAL, "outside": BIT_CONTACTOR | BIT_MANUAL})

        # 5. Выключение всего освещения
        print("\n5) Выключение всего: {'light': 0, 'cmdLight': 0}")
        await ws.send(json.dumps({"light": 0, "cmdLight": 0}))
        status = await collect_until_quiet(ws)
        await check("всё выключено, режимы не изменились", status,
                    {"inside": BIT_MANUAL, "outside": BIT_MANUAL})

        # 6. Смена режима наружного освещения — игнорируется
        print("\n6) Автоматический режим для наружного: {'light': 2, 'cmdMode': 0} — ждём, уведомлений быть не должно")
        await ws.send(json.dumps({"light": 2, "cmdMode": 0}))
        status = await collect_until_quiet(ws)
        if status:
            print(f"[FAIL] пришли уведомления при смене режима наружного освещения: {status}")
        else:
            print("[OK] уведомлений нет, режим наружного не изменился")

        # 7. Автоматический режим внутреннего освещения
        print("\n7) Автоматический режим внутреннего: {'light': 1, 'cmdMode': 0}")
        await ws.send(json.dumps({"light": 1, "cmdMode": 0}))
        status = await collect_until_quiet(ws)
        await check("внутреннее — автоматический режим (бит 4 снят)", status,
                    {"inside": 0, "outside": BIT_MANUAL})

        # 8. Неверная команда — сервер отвечает ошибкой
        print("\n8) Неверная команда: {'light': 1, 'foo': 1}")
        await ws.send(json.dumps({"light": 1, "foo": 1}))
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=QUIET_SEC))
        print(f"  <- {msg}")
        if "error" in msg:
            print("[OK] сервер ответил сообщением об ошибке")
        else:
            print("[FAIL] сообщение об ошибке не пришло")

        # 9. Повторный getStatus — накопленная ошибка сбрасывается,
        #    клиент получает чистый снапшот статусов
        print("\n9) Повторный getStatus: {'getStatus': 0} — ошибка должна сброситься")
        await ws.send(json.dumps({"getStatus": 0}))
        status = await collect_until_quiet(ws)
        await check("снапшот без error (режимы не изменились)", status,
                    {"inside": 0, "outside": BIT_MANUAL})
        if "error" in status:
            print(f"[FAIL] ошибка не сброшена: {status}")
        else:
            print("[OK] ключ error отсутствует")

        # 10. Корректная команда после сброса — пуши статусов без error
        print("\n10) Включение внутреннего после сброса: {'light': 1, 'cmdLight': 1}")
        await ws.send(json.dumps({"light": 1, "cmdLight": 1}))
        status = await collect_until_quiet(ws)
        await check("внутреннее включено, пуши без error", status,
                    {"inside": BIT_CONTACTOR, "outside": BIT_MANUAL})
        if "error" in status:
            print(f"[FAIL] error вернулся: {status}")
        else:
            print("[OK] ключ error отсутствует")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
