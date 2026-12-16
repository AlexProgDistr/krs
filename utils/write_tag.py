import json
import asyncio

from asyncua import Client, ua
from fastapi import WebSocket, WebSocketDisconnect

from services.logger import Logger
from settings import BASE_NODE_ID


async def write_tag_gates(websocket: WebSocket, client: Client, queue: asyncio.Queue, data: dict, logger: Logger) -> None:
    """
    Запись тегов управления воротами в ПЛК.
    Повторный запрос getStatus не является командой управления: в очередь
    кладётся маркер ("getStatus", 0), по которому эндпоинт сбрасывает
    накопленную ошибку и отправляет клиенту снапшот статусов.
    :param websocket: объект websocket соединения
    :param client:    клиент связи OPCUA с ПЛК
    :param queue:     очередь сообщений в websocket
    :param data:      сырые данные из команд отправки и переменных
    :param logger:    объект логгера
    :return:
    """
    try:
        while True:
            try:
                msg = await websocket.receive_json()
            except json.JSONDecodeError as ex:
                # невалидный JSON не должен рвать соединение: ошибка уходит
                # клиенту через общую очередь, приём команд продолжается
                queue.put_nowait(("error", f"Неверный формат JSON: {ex}"))
                continue

            # повторный getStatus — не команда управления: маркер для эндпоинта
            # (сброс накопленной ошибки и отправка снапшота статусов)
            if "getStatus" in msg:
                queue.put_nowait(("getStatus", 0))
                continue

            try:
                if "cmdMode" in msg:
                    command = "cmdMode"
                elif "cmdGate" in msg:
                    command = "cmdGate"
                else:
                    raise ValueError("Неверная команда")
                tag_gate_id = data["gate"][command]
                tag_gate_cmd = data[command]
                values = [msg["gate"], msg[command]]
                nodes_id = [BASE_NODE_ID + tag_gate_id, BASE_NODE_ID + tag_gate_cmd]
                await write_plc_opcua(nodes_id=nodes_id, values=values, client=client, logger=logger)
            except Exception as ex:
                queue.put_nowait(("error", str(ex)))
    except WebSocketDisconnect:
        pass


async def write_tag_light(websocket: WebSocket, client: Client, queue: asyncio.Queue, data: dict, logger: Logger) -> None:
    """
    Запись тегов управления освещением в ПЛК.
    Повторный запрос getStatus не является командой управления: в очередь
    кладётся маркер ("getStatus", 0), по которому эндпоинт сбрасывает
    накопленную ошибку и отправляет клиенту снапшот статусов.
    :param websocket: объект websocket соединения
    :param client:    клиент связи OPCUA с ПЛК
    :param queue:     очередь сообщений в websocket
    :param data:      сырые данные из команд отправки и переменных
    :param logger:    объект логгера
    :return:
    """
    try:
        while True:
            try:
                msg = await websocket.receive_json()
            except json.JSONDecodeError as ex:
                # невалидный JSON не должен рвать соединение: ошибка уходит
                # клиенту через общую очередь, приём команд продолжается
                queue.put_nowait(("error", f"Неверный формат JSON: {ex}"))
                continue

            # повторный getStatus — не команда управления: маркер для эндпоинта
            # (сброс накопленной ошибки и отправка снапшота статусов)
            if "getStatus" in msg:
                queue.put_nowait(("getStatus", 0))
                continue

            try:
                if "cmdMode" in msg:
                    command = "cmdMode"
                elif "cmdLight" in msg:
                    command = "cmdLight"
                else:
                    raise ValueError("Неверная команда")
                tag_light_id = data["light"][command]
                tag_light_cmd = data[command]
                values = [msg["light"], msg[command]]
                nodes_id = [BASE_NODE_ID + tag_light_id, BASE_NODE_ID + tag_light_cmd]
                await write_plc_opcua(nodes_id=nodes_id, values=values, client=client, logger=logger)
            except Exception as ex:
                queue.put_nowait(("error", str(ex)))
    except WebSocketDisconnect:
        pass


async def write_tag_climate(websocket: WebSocket, client: Client, queue: asyncio.Queue, data: dict, logger: Logger) -> None:
    """
    Запись тегов управления микроклиматом в ПЛК.
    Повторный запрос getStatus не является командой управления: в очередь
    кладётся маркер ("getStatus", 0), по которому эндпоинт сбрасывает
    накопленную ошибку и отправляет клиенту снапшот статусов.
    :param websocket: объект websocket соединения
    :param client:    клиент связи OPCUA с ПЛК
    :param queue:     очередь сообщений в websocket
    :param data:      сырые данные из команд отправки и переменных
    :param logger:    объект логгера
    :return:
    """
    try:
        while True:
            try:
                msg = await websocket.receive_json()
            except json.JSONDecodeError as ex:
                # невалидный JSON не должен рвать соединение: ошибка уходит
                # клиенту через общую очередь, приём команд продолжается
                queue.put_nowait(("error", f"Неверный формат JSON: {ex}"))
                continue

            # повторный getStatus — не команда управления: маркер для эндпоинта
            # (сброс накопленной ошибки и отправка снапшота статусов)
            if "getStatus" in msg:
                queue.put_nowait(("getStatus", 0))
                continue

            try:
                if "setTemp" in msg:
                    command = "setTemp"
                else:
                    raise ValueError("Неверная команда")
                tag_climate_cmd = data[command]
                values = [msg[command]]
                nodes_id = [BASE_NODE_ID + tag_climate_cmd]
                await write_plc_opcua(nodes_id=nodes_id, values=values, client=client, logger=logger)
            except Exception as ex:
                queue.put_nowait(("error", str(ex)))
    except WebSocketDisconnect:
        pass


async def write_plc_opcua(nodes_id: list[str], values: list, client: Client, logger: Logger) -> None:
    """
    Получение объектов нод и запись в них значений
    :param nodes_id: список ID нод для записи в ПЛК
    :param values:   список значений, которые необходимо записать
    :param client:   клиент связи OPCUA с ПЛК
    :param logger:   объект логгера
    :return:
    """
    nodes = []
    data_values = []
    for node_id, value in zip(nodes_id, values,):
        # Получение объекта ноды
        node = client.get_node(node_id)
        # Упаковка записываемого в значения в требуемый тип в ПЛК
        if isinstance(value, int):
            dv = ua.DataValue(ua.Variant(value, ua.VariantType.Int16))
        elif isinstance(value, float):
            dv = ua.DataValue(ua.Variant(value, ua.VariantType.Float))
        else:
            # нечисловое значение (например, setTemp строкой) нельзя упаковать
            # в тип ПЛК — ясная ошибка клиенту вместо падения на распаковке
            # ("local variable 'dv' referenced before assignment")
            raise ValueError(
                f"Неверный тип значения {type(value).__name__}: значение должно быть числом")

        nodes.append(node)
        data_values.append(dv)

    try:
        # Запись значений в ПЛК
        await client.write_values(nodes=nodes, values=data_values)
    except ua.UaStatusCodeError as ex:
        print(f"ПЛК отклонил запись: {ex}")  # TODO переделать на логирование и генерацию raise
        logger.log_error(f"{list(zip(nodes_id, values))} [ПЛК отклонил запись: {ex}]")
        # raise RuntimeError(f"ПЛК отклонил запись: {ex}") from ex
    except (TimeoutError, OSError) as ex:
        print(f"Нет связи с ПЛК: {ex}")  # TODO переделать на логирование и генерацию raise
        logger.log_error(f"{list(zip(nodes_id, values))} [нет связи с ПЛК: {ex}]")
        # raise RuntimeError(f"Нет связи с ПЛК: {ex}") from ex
    else:
        print("Значение записано")  # TODO переделать на логирование
        logger.log_info(f"{list(zip(nodes_id, values))} [записано в ПЛК]")