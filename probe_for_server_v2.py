import asyncio
import json
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator
from typing import Union

from asyncua import Client, ua, Node
from asyncua.common.subscription import DataChangeNotif
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn
from pydantic import TypeAdapter, ValidationError

from models.models import GetStatus, TaskInputPayload, TaskInputPayloadCancel, RoverResponse
from services.subscribe import GateSubsriber, LightSubsriber, ClimateSubsriber, TagsSubsriber
from services.logger import Logger
from utils.write_tag import write_tag_gates, write_tag_light, write_tag_climate
from settings import URL_PLC, BASE_NODE_ID, PUBLISH_INTERVAL_MS, TAGS_SUBSCRIBE
from services.mock_light_plc import FakeLightClient
from services.mock_microclimat import FakeMicroclimatClient
from services.mock_plc import FakeClient

# Теги подписок на состояния ворот
TAGS_GATE_SUBSCRIBE = {}
# Теги команд управления воротами
TAGS_GATE_CONTROL = {}
# Теги подписок на состояния освещения
TAGS_LIGHT_SUBSCRIBE = {}
# Теги команд управления освещением
TAGS_LIGHT_CONTROL = {}
# Теги подписок на состояния микроклимата
TAGS_CLIMATE_SUBSCRIBE = {}
# Теги команд управления микроклиматом
TAGS_CLIMATE_CONTROL = {}

# Зарегистрированные роверы
ROVERS = {}

logger = Logger()


# Выполнение при пуске и остановке приложения
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    print("Приложение запущено")  # TODO переделать на логирование
    logger.log_info("[приложение запущено]")
    # Теги подписки состояния ворот
    global TAGS_GATE_SUBSCRIBE
    with open("./json/gates_subscribe.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_GATE_SUBSCRIBE = {gate: BASE_NODE_ID + data[gate] for gate in data}

    # Теги команд управления воротами
    global TAGS_GATE_CONTROL
    with open("./json/gates.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_GATE_CONTROL = data

    # Теги подписки состояния освещения
    global TAGS_LIGHT_SUBSCRIBE
    with open("./json/light_subscribe.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_LIGHT_SUBSCRIBE = {light: BASE_NODE_ID + data[light] for light in data}

    # Теги команд управления освещением
    global TAGS_LIGHT_CONTROL
    with open("./json/light.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_LIGHT_CONTROL = data

    # Теги подписки состояния микроклимата
    global TAGS_CLIMATE_SUBSCRIBE
    with open("./json/microclimat_subscriber.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_CLIMATE_SUBSCRIBE = {gate: BASE_NODE_ID + data[gate] for gate in data}

    # Теги команд управления микроклиматом
    global TAGS_CLIMATE_CONTROL
    with open("./json/microclimat.json", "r", encoding="utf-8") as file:
        data = json.load(file)
    TAGS_CLIMATE_CONTROL = data

    # Подписка на теги которые мониторятся
    queue: asyncio.Queue = asyncio.Queue()
    statuses: dict = {}

    # ЗАГЛУШКА: имитация ПЛК (вместо async with Client(url=URL_PLC) as client:)
    client = FakeClient(url=URL_PLC)
    nodes = {name: client.get_node(node_id) for name, node_id in TAGS_SUBSCRIBE.items()}
    print("ноды подписки")
    print(nodes)
    names_by_nodeid = {node.nodeid: name for name, node in nodes.items()}
    print(names_by_nodeid)

    handler = TagsSubsriber(queue, names_by_nodeid)
    subscription = await client.create_subscription(period=PUBLISH_INTERVAL_MS, handler=handler)
    await subscription.subscribe_data_change(list(nodes.values()))

    # Опрос очереди вынесен в фоновую задачу, чтобы yield был достижим
    # (в оригинале бесконечный цикл до yield не допускал запуск сервера)

    async def tags_poller() -> None:
        """Фоновая задача чтения очереди изменений тегов."""
        while True:
            name, value = await queue.get()
            statuses[name] = value
            print(statuses)

    poller_task = asyncio.create_task(tags_poller())

    yield
    logger.log_info("[приложение остановлено]")
    poller_task.cancel()
    await subscription.delete()


app = FastAPI(lifespan=lifespan)


@app.websocket("/api/v1/gates")
async def gates(websocket: WebSocket):
    await websocket.accept()

    # логгирование подключения по websocket
    logger.log_info(f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подключен]")

    # первый запрос должен быть валидным JSON: невалидный JSON не должен
    # ронять соединение с traceback — клиенту отправляется ошибка
    try:
        request = await websocket.receive_json()
    except json.JSONDecodeError as ex:
        await websocket.send_json({"error": f"Неверный формат JSON: {ex}"})
        # логгирование невалидного первого сообщения
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [невалидный JSON: {ex}]")
        await websocket.close()
        return

    if "getStatus" not in request:
        await websocket.send_json({"error": "Отсутвует сообщение {'getStatus': 0}"})
        # логгирование не верной первой команды
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [отсутствует сообщение getStatus: 0]")
        await websocket.close()
        return
    else:
        logger.log_info(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подписка на состояние ворот]")

    queue: asyncio.Queue = asyncio.Queue()
    statuses: dict = {}

    # 2. Подключаемся к ПЛК и подписываемся на теги
    # ЗАГЛУШКА: имитация ПЛК (вместо async with Client(url=URL_PLC) as client:)
    async with FakeClient(url=URL_PLC) as client:
        nodes = {name: client.get_node(node_id) for name, node_id in TAGS_GATE_SUBSCRIBE.items()}
        # print("ноды подписки ворот")
        # print(nodes)
        names_by_nodeid = {node.nodeid: name for name, node in nodes.items()}
        # print(names_by_nodeid)

        handler = GateSubsriber(queue, names_by_nodeid)
        subscription = await client.create_subscription(period=PUBLISH_INTERVAL_MS, handler=handler)
        await subscription.subscribe_data_change(list(nodes.values()))

        # 3. Читаем команды клиента websocket (запись тегов)
        receiver_task = asyncio.create_task(write_tag_gates(
            websocket=websocket,
            client=client,
            queue=queue,
            data=TAGS_GATE_CONTROL,
            logger=logger
        )
        )

        # 4. Отправляем изменения клиенту, пока он не отключится
        try:
            while True:
                get_task = asyncio.create_task(queue.get())
                done, _ = await asyncio.wait(
                    {get_task, receiver_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if receiver_task in done:
                    get_task.cancel()
                    break

                name, value = get_task.result()
                if name == "getStatus":
                    # повторный getStatus: сброс накопленной ошибки и отправка
                    # снапшота текущих состояний
                    statuses.pop("error", None)
                    await websocket.send_json(statuses)
                    continue
                statuses[name] = value
                await websocket.send_json(statuses)
        finally:
            receiver_task.cancel()
            await subscription.delete()


@app.websocket("/api/v1/light")
async def light(websocket: WebSocket):
    await websocket.accept()

    # логгирование подключения по websocket
    logger.log_info(f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подключен]")

    # первый запрос должен быть валидным JSON: невалидный JSON не должен
    # ронять соединение с traceback — клиенту отправляется ошибка
    try:
        request = await websocket.receive_json()
    except json.JSONDecodeError as ex:
        await websocket.send_json({"error": f"Неверный формат JSON: {ex}"})
        # логгирование невалидного первого сообщения
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [невалидный JSON: {ex}]")
        await websocket.close()
        return

    if "getStatus" not in request:
        await websocket.send_json({"error": "Отсутвует сообщение {'getStatus': 0}"})
        # логгирование не верной первой команды
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [отсутствует сообщение getStatus: 0]")
        await websocket.close()
        return
    else:
        logger.log_info(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подписка на состояние освещения]")

    queue: asyncio.Queue = asyncio.Queue()
    statuses: dict = {}

    # 2. Подключаемся к ПЛК и подписываемся на теги
    # ЗАГЛУШКА: имитация ПЛК (вместо async with Client(url=URL_PLC) as client:)
    async with FakeLightClient(url=URL_PLC) as client:
        nodes = {name: client.get_node(node_id) for name, node_id in TAGS_LIGHT_SUBSCRIBE.items()}
        names_by_nodeid = {node.nodeid: name for name, node in nodes.items()}

        handler = LightSubsriber(queue, names_by_nodeid)
        subscription = await client.create_subscription(period=PUBLISH_INTERVAL_MS, handler=handler)
        await subscription.subscribe_data_change(list(nodes.values()))

        # 3. Читаем команды клиента websocket (запись тегов)
        receiver_task = asyncio.create_task(write_tag_light(
            websocket=websocket,
            client=client,
            queue=queue,
            data=TAGS_LIGHT_CONTROL,
            logger=logger
        )
        )

        # 4. Отправляем изменения клиенту, пока он не отключится
        try:
            while True:
                get_task = asyncio.create_task(queue.get())
                done, _ = await asyncio.wait(
                    {get_task, receiver_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if receiver_task in done:
                    get_task.cancel()
                    break

                name, value = get_task.result()
                if name == "getStatus":
                    # повторный getStatus: сброс накопленной ошибки и отправка
                    # снапшота текущих состояний
                    statuses.pop("error", None)
                    await websocket.send_json(statuses)
                    continue
                statuses[name] = value
                await websocket.send_json(statuses)
        finally:
            receiver_task.cancel()
            await subscription.delete()


@app.websocket("/api/v1/conditioning")
async def climate(websocket: WebSocket):

    await websocket.accept()

    # логгирование подключения по websocket
    logger.log_info(f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подключен]")

    # первый запрос должен быть валидным JSON: невалидный JSON не должен
    # ронять соединение с traceback — клиенту отправляется ошибка
    try:
        request = await websocket.receive_json()
    except json.JSONDecodeError as ex:
        await websocket.send_json({"error": f"Неверный формат JSON: {ex}"})
        # логгирование невалидного первого сообщения
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [невалидный JSON: {ex}]")
        await websocket.close()
        return

    if "getStatus" not in request:
        await websocket.send_json({"error": "Отсутвует сообщение {'getStatus': 0}"})
        # логгирование не верной первой команды
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [отсутствует сообщение getStatus: 0]")
        await websocket.close()
        return
    else:
        logger.log_info(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подписка на состояние микроклимата]")

    queue: asyncio.Queue = asyncio.Queue()
    statuses: dict = {}

    # 2. Подключаемся к ПЛК и подписываемся на теги
    # ЗАГЛУШКА: имитация ПЛК (вместо async with Client(url=URL_PLC) as client:)
    async with FakeMicroclimatClient(url=URL_PLC) as client:
        nodes = {name: client.get_node(node_id) for name, node_id in TAGS_CLIMATE_SUBSCRIBE.items()}
        names_by_nodeid = {node.nodeid: name for name, node in nodes.items()}

        handler = ClimateSubsriber(queue, names_by_nodeid)
        subscription = await client.create_subscription(period=PUBLISH_INTERVAL_MS, handler=handler)
        await subscription.subscribe_data_change(list(nodes.values()))

        # 3. Читаем команды клиента websocket (запись тегов)
        receiver_task = asyncio.create_task(write_tag_climate(
            websocket=websocket,
            client=client,
            queue=queue,
            data=TAGS_CLIMATE_CONTROL,
            logger=logger
        )
        )

        # 4. Отправляем изменения клиенту, пока он не отключится
        try:
            while True:
                get_task = asyncio.create_task(queue.get())
                done, _ = await asyncio.wait(
                    {get_task, receiver_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if receiver_task in done:
                    get_task.cancel()
                    break

                name, value = get_task.result()
                if name == "getStatus":
                    # повторный getStatus: сброс накопленной ошибки и отправка
                    # снапшота текущих состояний
                    statuses.pop("error", None)
                    await websocket.send_json(statuses)
                    continue
                statuses[name] = value
                await websocket.send_json(statuses)
        finally:
            receiver_task.cancel()
            await subscription.delete()

#
# #############################################################################################
# @app.websocket("/api/v1/krs")
# async def krs(websocket: WebSocket):
#     await websocket.accept()
#     # логгирование подключения по websocket
#     logger.log_info(f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подключен]")
#     request = await websocket.receive_json()
#
#     incoming_request = Union[TaskInputPayload, TaskInputPayloadCancel]
#
#     print(request)
#
#     validated_message = TypeAdapter(incoming_request).validate_python(request)
#     if isinstance(validated_message, TaskInputPayload):
#         print("TaskInputPayload")
#         print(validated_message)
#         await websocket.send_json(request)
#     if isinstance(validated_message, TaskInputPayloadCancel):
#         print("TaskInputPayloadCancel")
#         print(validated_message)
#         await websocket.send_json(request)
#
#
# #############################################################################################
# @app.websocket("/api/v1/rovers/{id_rover}")
# async def rover(websocket: WebSocket, id_rover: str):
#     global ROVERS
#     validated_message = {}
#     await websocket.accept()
#     try:
#         while True:
#             request = await websocket.receive_json()
#             incoming_request = Union[RoverResponse]
#             try:
#                 validated_message = TypeAdapter(incoming_request).validate_python(request)
#             except ValidationError:
#                 pass
#             else:
#                 ROVERS[validated_message.src] = {"role": validated_message.role, "rtype": validated_message.rtype}
#                 print(validated_message)
#                 print(ROVERS)
#     except WebSocketDisconnect:
#         del ROVERS[validated_message.src]
#         print(ROVERS)


if __name__ == '__main__':
    # uvicorn.run("probe_for_server_v2:app", host="127.0.0.1", port=8000, reload=True)
    uvicorn.run("probe_for_server_v2:app", host="0.0.0.0", port=8000, reload=True)