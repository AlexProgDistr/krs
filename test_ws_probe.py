"""Тестовый websocket-клиент для проверки заглушки ПЛК (probe_for_server_v2.py).

Особенность протокола сервера: каждое уведомление несёт один изменённый тег,
серот отправляет накопительный словарь статусов. Поэтому тест после каждой
команды собирает сообщения до «тишины» в канале (quiet-период) и проверяет
итоговый накопленный статус.

Сценарии (по llm/info.md):
1. getStatus:0            -> стартовые статусы (все рольставни закрыты, бит 0 = 1)
2. {gate:1, cmdGate:1}    -> ворот 1: открытие (бит 3 = 8), затем открыта (бит 1 = 2)
3. {gate:0, cmdGate:2}    -> ворот 1 закрывается (4) и закрыта (1);
                             ворота 2, 3 уже закрыты — движения нет
4. {gate:2, cmdGate:1} + {gate:2, cmdGate:0} -> останов в движении (статус 0)
5. {gate:1, cmdMode:1}    -> смена на ручной режим: уведомлений быть не должно (бит 8 уже 0)
6. {gate:1, cmdMode:0}    -> автоматический режим: бит 8 устанавливается (256 + текущий статус)
7. {gate:1, cmdMode:1}    -> ручной режим: бит 8 сбрасывается
8. {gate:1, foo:1}        -> неверная команда: error попадает в накопительный статус
9. {getStatus:0}          -> повторный getStatus: error сбрасывается,
                             клиент получает чистый снапшот статусов
10. {gate:1, cmdGate:1}   -> открытие после сброса: пуши статусов без error
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/gates"

# Ожидаемые битовые статусы (llm/info.md)
BIT_CLOSED = 1    # бит 0
BIT_OPENED = 2    # бит 1
BIT_CLOSING = 4   # бит 2
BIT_OPENING = 8   # бит 3
BIT_AUTO = 256    # бит 8: автоматическое управление

QUIET_SEC = 11.0  # пауза тишины: время движения ворот 10 с + период подписки 0.5 с + запас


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
        await check("стартовые статусы (все закрыты)", status,
                    {"gate1": BIT_CLOSED, "gate2": BIT_CLOSED, "gate3": BIT_CLOSED})

        # 2. Открытие ворот 1
        print("\n2) Открытие ворот 1: {'gate': 1, 'cmdGate': 1}")
        await ws.send(json.dumps({"gate": 1, "cmdGate": 1}))
        status = await collect_until_quiet(ws)
        await check("ворот 1 открыт", status, {"gate1": BIT_OPENED,
                                               "gate2": BIT_CLOSED, "gate3": BIT_CLOSED})

        # 3. Закрытие всех ворот (2 и 3 уже закрыты — движения по ним быть не должно)
        print("\n3) Закрытие всех: {'gate': 0, 'cmdGate': 2}")
        await ws.send(json.dumps({"gate": 0, "cmdGate": 2}))
        status = await collect_until_quiet(ws)
        await check("ворот 1 закрыта, ворота 2/3 не двигались", status,
                    {"gate1": BIT_CLOSED, "gate2": BIT_CLOSED, "gate3": BIT_CLOSED})

        # 4. Останов ворот 2 в движении
        print("\n4) Останов в движении: {'gate': 2, 'cmdGate': 1}, затем {'gate': 2, 'cmdGate': 0}")
        await ws.send(json.dumps({"gate": 2, "cmdGate": 1}))
        await ws.send(json.dumps({"gate": 2, "cmdGate": 0}))
        status = await collect_until_quiet(ws)
        await check("ворот 2 остановлена между положениями (статус 0)", status,
                    {"gate2": 0, "gate1": BIT_CLOSED, "gate3": BIT_CLOSED})

        # 5. Смена режима управления — уведомлений быть не должно
        print("\n5) Смена режима: {'gate': 1, 'cmdMode': 1} — ждём, уведомлений быть не должно")
        await ws.send(json.dumps({"gate": 1, "cmdMode": 1}))
        status = await collect_until_quiet(ws)
        if status:
            print(f"[FAIL] пришли уведомления при смене режима: {status}")
        else:
            print("[OK] уведомлений нет, рольставни не двигались")

        # 6. Автоматический режим — бит 8 устанавливается в статусе
        print("\n6) Автоматический режим: {'gate': 1, 'cmdMode': 0}")
        await ws.send(json.dumps({"gate": 1, "cmdMode": 0}))
        status = await collect_until_quiet(ws)
        await check("ворот 1 в автоматическом режиме (бит 8 установлен)", status,
                    {"gate1": BIT_AUTO | BIT_CLOSED, "gate2": 0, "gate3": BIT_CLOSED})

        # 7. Ручной режим — бит 8 сбрасывается
        print("\n7) Ручной режим: {'gate': 1, 'cmdMode': 1}")
        await ws.send(json.dumps({"gate": 1, "cmdMode": 1}))
        status = await collect_until_quiet(ws)
        await check("ворот 1 в ручном режиме (бит 8 сброшен)", status,
                    {"gate1": BIT_CLOSED, "gate2": 0, "gate3": BIT_CLOSED})

        # 8. Неверная команда — копит ошибку в накопительном статусе
        print("\n8) Неверная команда: {'gate': 1, 'foo': 1}")
        await ws.send(json.dumps({"gate": 1, "foo": 1}))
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
        await check("снапшот без error (ворота не двигались)", status,
                    {"gate1": BIT_CLOSED, "gate2": 0, "gate3": BIT_CLOSED})
        if "error" in status:
            print(f"[FAIL] ошибка не сброшена: {status}")
        else:
            print("[OK] ключ error отсутствует")

        # 10. Корректная команда после сброса — пуши статусов без error
        print("\n10) Открытие ворот 1 после сброса: {'gate': 1, 'cmdGate': 1}")
        await ws.send(json.dumps({"gate": 1, "cmdGate": 1}))
        status = await collect_until_quiet(ws)
        await check("ворот 1 открыт, пуши без error", status,
                    {"gate1": BIT_OPENED, "gate2": 0, "gate3": BIT_CLOSED})
        if "error" in status:
            print(f"[FAIL] error вернулся: {status}")
        else:
            print("[OK] ключ error отсутствует")

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
