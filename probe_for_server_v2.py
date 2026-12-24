import asyncio
import json
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator

from asyncua import Client, ua, Node
from asyncua.common.subscription import DataChangeNotif
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn

from services.subscribe import GateSubsriber, LightSubsriber, ClimateSubsriber, TagsSubsriber
from services.logger import Logger
from utils.write_tag import write_tag_gates, write_tag_light, write_tag_climate
from settings import URL_PLC, BASE_NODE_ID, PUBLISH_INTERVAL_MS, TAGS_SUBSCRIBE
from services.mock_light_plc import FakeLightClient
from services.mock_microclimat import FakeMicroclimatClient
from services.mock_plc import FakeClient
from services.mock_rover import FakeRover
from services.mock_krs import FakeKrsClient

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

# Реестр роверов: ключи — id зарегистрированных роверов (путь
# /api/v1/rovers/{id_rover}); значения — заглушки FakeRover, создаваемые
# при старте приложения (lifespan), — состояние переживает переподключения
# клиента. Те же объекты получает заглушка КРС: статус роверов един для
# эндпоинтов /api/v1/krs и /api/v1/rovers/{id_rover}. Подключение к
# незарегистрированному id отклоняется сообщением REQUEST_ERROR
ROVERS = {"R001": "R001", "R002": "R002"}
# ЗАГЛУШКА: объект КРС для /api/v1/krs создаётся при старте приложения
# (lifespan) и переживает переподключения клиента
KRS_MOCK: FakeKrsClient | None = None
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

    # ЗАГЛУШКИ: роверы и КРС создаются при старте. Реестр ROVERS получает
    # объекты FakeRover (плейсхолдеры-значения заменяются), заглушка КРС
    # получает те же объекты: задачные поля статуса роверов (navigation,
    # lift, loaded, state, task_id, taskNum, charge) пишет только заглушка
    # КРС, поэтому эндпоинты /api/v1/krs и /api/v1/rovers/{id_rover} видят
    # одинаковое состояние роверов
    global ROVERS, KRS_MOCK
    ROVERS = {rover_id: FakeRover(rover_id) for rover_id in ROVERS}
    KRS_MOCK = FakeKrsClient(rovers=ROVERS)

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
@app.websocket("/api/v1/krs")
async def krs(websocket: WebSocket):
    """Эндпоинт задач КРС: подписка на статус, постановка задачи командой setTask."""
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

    # ЗАГЛУШКА: объект КРС (задачи 1 «Приём груза в АСС», 2 «Выдача груза
    # из МХЗ (на площадку)», 3 «Подготовка БВС к вылету», 4 «Приём БВС» и 5
    # «Проведение очистки территории», роверы R001/R002) создаётся при
    # старте приложения и переживает переподключения клиента
    krs_mock = KRS_MOCK

    logger.log_info(
        f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подписка на состояние КРС]")

    # первое сообщение — getStatus: сразу отвечаем снапшотом статуса
    await websocket.send_json(krs_mock.status())

    # очередь пушей: заглушка кладёт сюда снапшот при изменении любого поля
    # задач или роверов; сюда же приёмник кладёт маркер getStatus и ошибки
    push_queue: asyncio.Queue = krs_mock.subscribe()

    # приём команд по протоколу КРС (llm/info_krs.md): setTask ставит задачу
    # (изменения уйдут из заглушки в общую очередь), getStatus и ошибки
    # обрабатывает главный цикл эндпоинта
    async def krs_receiver() -> None:
        """Фоновый приём команд клиента КРС."""
        try:
            while True:
                try:
                    msg = await websocket.receive_json()
                except json.JSONDecodeError as ex:
                    # невалидный JSON не должен рвать соединение: ошибка
                    # уходит клиенту через общую очередь
                    push_queue.put_nowait(("error", f"Неверный формат JSON: {ex}"))
                    continue

                if "getStatus" in msg:
                    push_queue.put_nowait(("getStatus", 0))
                elif "setTask" in msg:
                    try:
                        krs_mock.start_task(msg["setTask"])
                    except ValueError as ex:
                        push_queue.put_nowait(("error", str(ex)))
                else:
                    push_queue.put_nowait(("error", "Неверная команда"))
        except WebSocketDisconnect:
            pass

    receiver_task = asyncio.create_task(krs_receiver())

    # отправляем клиенту пуши изменений статуса, пока он не отключится
    try:
        while True:
            get_task = asyncio.create_task(push_queue.get())
            done, _ = await asyncio.wait(
                {get_task, receiver_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if receiver_task in done:
                get_task.cancel()
                break

            item = get_task.result()
            if isinstance(item, tuple) and item[0] == "getStatus":
                # повторный getStatus: свежий снапшот статуса
                await websocket.send_json(krs_mock.status())
            elif isinstance(item, tuple) and item[0] == "error":
                await websocket.send_json({"error": item[1]})
            else:
                # снапшот статуса: одно из полей задач/роверов изменилось
                await websocket.send_json(item)
    finally:
        receiver_task.cancel()
        krs_mock.unsubscribe(push_queue)


@app.websocket("/api/v1/rovers/{id_rover}")
async def rover(websocket: WebSocket, id_rover: str):
    await websocket.accept()

    # логгирование подключения по websocket
    logger.log_info(f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подключен]")

    # проверка регистрации при коннекте: соединение обслуживается, только
    # если ровер с таким id есть в реестре ROVERS
    if id_rover not in ROVERS:
        await websocket.send_json({"REQUEST_ERROR": "Нет зарегистрированного ровера"})
        # логгирование подключения к незарегистрированному роверу
        logger.log_error(
            f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [нет зарегистрированного ровера {id_rover}]")
        await websocket.close()
        return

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

    # ЗАГЛУШКА: заглушка ровера создаётся при старте приложения (lifespan)
    # и переживает переподключения; задачные поля статуса пишет только
    # заглушка КРС — состояние едино с эндпоинтом /api/v1/krs
    rover_mock = ROVERS[id_rover]

    logger.log_info(
        f"{websocket.client.host}:{websocket.client.port}  WebSocket {websocket.url.path} [подписка на состояние ровера {id_rover}]")

    # первое сообщение — getStatus: сразу отвечаем снапшотом статуса
    await websocket.send_json(rover_mock.status())

    # очередь пушей: заглушка кладёт сюда снапшот при изменении любого
    # поля ровера; сюда же приёмник кладёт маркер getStatus и ошибки
    push_queue: asyncio.Queue = rover_mock.subscribe()

    # приём команд по протоколу ровера (llm/info_rover.md): pause/continue
    # меняют состояние заглушки (пуш уйдёт из заглушки в общую очередь),
    # getStatus и ошибки обрабатывает главный цикл эндпоинта
    async def rover_receiver() -> None:
        """Фоновый приём команд клиента ровера."""
        try:
            while True:
                try:
                    msg = await websocket.receive_json()
                except json.JSONDecodeError as ex:
                    # невалидный JSON не должен рвать соединение: ошибка
                    # уходит клиенту через общую очередь
                    push_queue.put_nowait(("error", f"Неверный формат JSON: {ex}"))
                    continue

                if "getStatus" in msg:
                    push_queue.put_nowait(("getStatus", 0))
                elif "pause" in msg:
                    rover_mock.pause()
                elif "continue" in msg:
                    rover_mock.resume()
                else:
                    push_queue.put_nowait(("error", "Неверная команда"))
        except WebSocketDisconnect:
            pass

    receiver_task = asyncio.create_task(rover_receiver())

    # отправляем клиенту пуши изменений статуса, пока он не отключится
    try:
        while True:
            get_task = asyncio.create_task(push_queue.get())
            done, _ = await asyncio.wait(
                {get_task, receiver_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if receiver_task in done:
                get_task.cancel()
                break

            item = get_task.result()
            if isinstance(item, tuple) and item[0] == "getStatus":
                # повторный getStatus: свежий снапшот статуса
                await websocket.send_json(rover_mock.status())
            elif isinstance(item, tuple) and item[0] == "error":
                await websocket.send_json({"error": item[1]})
            else:
                # снапшот статуса: одно из полей ровера изменилось
                await websocket.send_json(item)
    finally:
        receiver_task.cancel()
        rover_mock.unsubscribe(push_queue)


if __name__ == '__main__':
    # uvicorn.run("probe_for_server_v2:app", host="127.0.0.1", port=8000, reload=True)
    uvicorn.run("probe_for_server_v2:app", host="0.0.0.0", port=8000, reload=True)
