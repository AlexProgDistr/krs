
# URL ПЛК
URL_PLC = "opc.tcp://192.168.188.100:4840"

# Базовый адрес нод OPCUA в ПЛК
BASE_NODE_ID = "ns=4;s=|var|HCFA-PLC.Application.GVL."

# период опроса подписки
PUBLISH_INTERVAL_MS = 500

# имя лог файла
FILE_LOG = "./logs/krs_log.log"

# теги подписки в котроллере без управления
TAGS_SUBSCRIBE = {
    "m1": BASE_NODE_ID + "rMass1",
    "m2": BASE_NODE_ID + "rMass2",
    "m3": BASE_NODE_ID + "rMass3",
    "m4": BASE_NODE_ID + "rMass4",
}
