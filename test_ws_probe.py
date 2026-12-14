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
5. {gate:1, cmdMode:1}    -> смена режима: уведомлений быть не должно
"""

import asyncio
import json

import websockets

URL = "ws://127.0.0.1:8000/api/v1/gates"

# Ожидаемые битовые статусы (llm/info.md)
BIT_CLOSED = 1   # бит 0
BIT_OPENED = 2   # бит 1
BIT_CLOSING = 4  # бит 2
BIT_OPENING = 8  # бит 3

QUIET_SEC = 3.0  # пауза тишины: время движения ворот 2 с + период подписки 0.5 с + запас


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

    print("\nТест завершён")


if __name__ == "__main__":
    asyncio.run(main())
