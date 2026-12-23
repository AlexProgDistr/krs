"""Заглушка КРС — имитация контроллера задач приёма груза (llm/info_krs.md).

Класс FakeKrsClient хранит состояние задач КРС (статус роверов — в их
заглушках, services/mock_rover.py) и обрабатывает команды протокола:
- getStatus — снапшот: список задач (taskInput + taskProgress) и роверы;
- setTask — постановка задачи 1 «Приём груза в АСС», задачи 3
  «Подготовка БВС к вылету» (llm/info_krs_task3.md), задачи 4
  «Приём БВС» (llm/info_krs_task4.md) или задачи 5 «Проведение очистки
  территории» (llm/info_krs_task5.md); тем же флагом передаются команды
  оператора: approved — подтверждение шага (задачи 3 и 4);
- finish — флаг в taskInputPayload команды setTask: снятие задачи —
  единственный способ удалить её из списка (валидация полей постановки
  не выполняется, поэтому команда остановки не выдаёт аварийного
  сообщения); задача снимается — состояние сбрасывается, и ответ на
  следующий getStatus содержит "tasks": [].

Имитируется задача 1 для ровера R001: шаги проходят последовательно с
интервалом STEP_INTERVAL_SEC, вариант последовательности выбирается по
полю task_id постановки (llm/info_krs_task1_mod.md):
- вариант 1 (task_id "01" и любой другой): вес и центр масс груза в зоне
  допуска — шаги 0-1-2-3-4-6-7-8-9-14, без ошибок;
- вариант 2 (task_id "02"): ровер не смог поднять груз — шаги
  0-1-2-3-5-13-14, после шага 5 в сокет выдаётся сообщение error;
- вариант 3 (task_id "03"): тяжёлый груз — вес на весах вне допустимых
  пределов (более 150 кг): шаги 0-1-2-3-4-6-7-10-11-12-13-14 (аварийная
  ветка, как у варианта 4), после шага 10 сообщение error, weightedLoad —
  фактический вес вне допуска;
- вариант 4 (task_id "04"): развесовка (центр масс) груза не в норме —
  шаги 0-1-2-3-4-6-7-10-11-12-13-14, после шага 10 сообщение error
  «Ошибка центра масс».
Короткие формы task_id без ведущего нуля ("1"-"4") означают те же
варианты, что и "01"-"04" (task1_variant).
Аварии задачи (taskAlarms) и роверов (faults) не имитируются: ошибки
вариантов выдаются только сообщением error в сокет.

Имитируется задача 3 «Подготовка БВС к вылету» (llm/info_krs_task3.md):
шаги 0-16 с тем же интервалом STEP_INTERVAL_SEC. На шагах 3, 5, 10, 12
переход к следующему шагу стоит до подтверждения оператора — команды
setTask с флагом approved и совпадающими с задачей task_id/taskNum;
подтверждение чужой задачи либо шага, не требующего подтверждения, —
ошибка. Ветка на шаге 7 зависит от CargoPresent: 0 — шаги 8-14
пропускаются (за шагом 7 следует шаг 15), 1 — полная последовательность.
Вариантов и ошибок у задачи 3 нет; поля weightedLoad в taskProgress нет —
оно присутствует только в задаче приёма груза. Поле Refueling в payload
постановки необязательное: при отсутствии берётся значение по умолчанию
REFUELING_DEFAULT (1 — с дозаправкой), реакции на отсутствие поля нет.

Имитируется задача 4 «Приём БВС» (llm/info_krs_task4.md): шаги 0-29
(totalSteps 30). Ветки последовательности: CargoFromBVS = 0 — шаги 2-9
(съём полезной нагрузки с БВС) пропускаются (за шагом 1 — шаг 10);
Refueling = 1 — за шагом 12 идут шаги 18-20 (заправка БВС у МХГ,
подготовка к взлёту) и далее ветка CargoPresent (0 — шаги 21-27
пропускаются, за шагом 20 — шаг 28), иначе — шаги 13-17 (слив топлива,
место хранения БВС) и сразу финальный шаг 29. Подтверждения оператора
(setTask с approved) — на шагах 2, 4, 6, 11, 13, 18, 23, 25. Навигация
ровера на шагах 1-12 определяется ВПП приёма (VPPin_id), на шагах
19-27 — ВПП взлёта (VPPout_id), прочие шаги — фиксированные значения
(таблица STEP_ROVER_4 парами «ВПП1 (ВПП2)»). При Refueling = 0 поле
VPPout_id должно быть "FF" (взлёт не производится), basket_id — null
при CargoPresent = 0. Вариантов, ошибок и взвешивания нет.

Имитируется задача 5 «Проведение очистки территории»
(llm/info_krs_task5.md): шаги 0-4 (totalSteps 5) для ровера очистки R002
(ROVER_CLEANUP) — задачи 1/3/4 исполняет R001, задачу 5 — R002.
Шаг 2 «Выполняется очистка территории» проходит по одному разу на каждую
зону из списка zones payload — на обработку одной зоны закладывается
ZONE_CLEAN_INTERVAL_SEC (12 с): navigation ровера принимает номер текущей
зоны очистки, а в taskProgress поле zones — полный каталог из 7 зон
(ALL_ZONES) со статусами 0-3 («не в очереди»/«в очереди»/«идёт
очистка»/«выполнено»). На остальных шагах navigation — 6 (база МХЗ
ворота 2), lift и loaded всегда 0. Вариантов, ошибок, взвешивания и
подтверждений оператора нет; task_id в payload необязательный (в
примерах протокола задачи 5 отсутствует): при постановке без него
task_id ровера — null, taskInput возвращается клиенту как есть.

Статус роверов хранится в их заглушках (services/mock_rover.py): заглушка
КРС — единственный инициатор задачных полей ровера (navigation, lift,
loaded, state, task_id, taskNum, charge) — при каждом событии задачи она
записывает значения в объекты роверов, поэтому эндпоинты /api/v1/krs и
/api/v1/rovers/{id_rover} видят одинаковое состояние. Команда pause ровера,
исполняющего задачу, замораживает прогресс шагов и расход заряда
(отсчёт интервалов стоит), continue возобновляет с места остановки.

Завершённая (финальный шаг: 14 — задача 1, 16 — задача 3, 29 — задача 4,
4 — задача 5) задача
остаётся в списке: пуш финального шага — последнее сообщение,
автоматический снапшот "tasks": [] не отправляется (шаги и расход
заряда остановлены), повторная постановка отклоняется. Задача удаляется
из списка только снятием (команда finish): состояние сбрасывается и
подписчикам рассылается снапшот как при команде getStatus с
"tasks": [] (ровер idle). Снятие при отсутствии задачи в списке —
молчаливый no-op без ошибки.

Во время выполнения задачи заряд батареи ровера-исполнителя (задачи 1/3/4 —
R001, задача 5 — R002) уменьшается на 1% каждые CHARGE_INTERVAL_SEC; в
начале задачи заряд всегда 100%.

При изменении любого поля заглушка кладёт снапшот в очередь каждого
подписчика (соединения) — сервер пушит ответ getStatus клиенту. Экземпляр
живёт в глобальной переменной сервера и переживает переподключения клиента:
состояние задач привязано к заглушке, а не к соединению.
"""

import asyncio

from services.mock_rover import FakeRover

# Интервал перехода по шагам задачи, с
STEP_INTERVAL_SEC = 12.0
# Интервал уменьшения заряда батареи ровера при выполнении задачи, с
CHARGE_INTERVAL_SEC = 20.0

# Номер задачи 1 «Приём груза в АСС» — единственная, исполняемая заглушкой
TASK_NUM_RECEIVE = 1
# Общее количество шагов задачи (шаги 0-14)
TOTAL_STEPS = 15
# Шаг взвешивания: с него результат взвешивания weightedLoad не null
WEIGHT_STEP = 7
# Финальный шаг: задача окончена
FINAL_STEP = 14

# Последовательности шагов задачи 1 по вариантам (llm/info_krs_task1_mod.md)
SEQUENCE_OK: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 8, 9, 14)
SEQUENCE_LIFT_FAIL: tuple[int, ...] = (0, 1, 2, 3, 5, 13, 14)
# Вариант 3 «Тяжёлый груз» и вариант 4 «Развесовка груза не та» идут по
# одинаковой аварийной ветке 10-11-12-13-14 (различие вариантов — текст
# ошибки и weightedLoad)
SEQUENCE_HEAVY: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 10, 11, 12, 13, 14)
SEQUENCE_COM_FAIL: tuple[int, ...] = (0, 1, 2, 3, 4, 6, 7, 10, 11, 12, 13, 14)

# Параметры вариантов задачи 1: выбираются по полю task_id постановки.
# error_step — шаг, после которого в сокет выдаётся сообщение error
# (None — ошибок нет); weighted_heavy — показывает ли вес на весах
# фактический вес груза вне допустимых пределов (вариант 3 «Тяжёлый груз»)
KRS_VARIANTS: dict[str, dict] = {
    # вариант 1: вес и центр масс груза в допуске, ветки ошибок не проходят
    "01": {"sequence": SEQUENCE_OK, "error_step": None, "error_text": None,
           "weighted_heavy": False},
    # вариант 2: ровер не смог поднять груз
    "02": {"sequence": SEQUENCE_LIFT_FAIL, "error_step": 5,
           "error_text": "Ровер не смог поднять груз", "weighted_heavy": False},
    # вариант 3 «Тяжёлый груз»: вес на весах вне допуска (более 150 кг) —
    # аварийная ветка, как у варианта 4
    "03": {"sequence": SEQUENCE_HEAVY, "error_step": 10,
           "error_text": "Тяжёлый груз", "weighted_heavy": True},
    # вариант 4: развесовка (центр масс) груза не в норме
    "04": {"sequence": SEQUENCE_COM_FAIL, "error_step": 10,
           "error_text": "Ошибка центра масс", "weighted_heavy": False},
}
# Вариант по умолчанию для task_id вне KRS_VARIANTS (например, "uuid-12"):
# поведение как у варианта 1
VARIANT_DEFAULT: dict = KRS_VARIANTS["01"]


def task1_variant(task_id: str) -> dict:
    """Параметры варианта задачи 1 по task_id постановки.

    Варианты различаются полем task_id (llm/info_krs_task1_mod.md):
    "01"-"04"; короткие формы без ведущего нуля ("1"-"4") — те же
    варианты. Любой другой task_id (например, "uuid-12") — поведение
    варианта 1 (VARIANT_DEFAULT).

    :param task_id: id задачи из taskInputPayload постановки
    :return:        словарь параметров варианта (sequence/error_step/...)
    """
    if task_id in KRS_VARIANTS:
        return KRS_VARIANTS[task_id]
    if task_id.isdigit():
        # короткая форма без ведущего нуля ("2" -> "02") — тот же вариант
        return KRS_VARIANTS.get(task_id.zfill(2), VARIANT_DEFAULT)
    return VARIANT_DEFAULT

# Превышение фактического веса над пределом для варианта 3 «Тяжёлый
# груз»: весы показывают фактический вес груза вне допустимых
# пределов (более 150 кг)
WEIGHT_HEAVY_OVER = 10.0

# Ровер, исполняющий задачи 1/3/4
ROVER_TASK = "R001"
# Ровер очистки — исполняет задачу 5 «Проведение очистки территории»
ROVER_CLEANUP = "R002"

# Период опроса флага паузы (freeze) в циклах ожидания, с
FREEZE_POLL_SEC = 0.2

# navigation ровера: 7 — в АСС, 32 — на ПВХ, 38 — движение ПВХ -> АСС,
# 33 — движение АСС -> ПВХ (llm/info_krs.md)
NAV_ASS = 7

# lift ровера: 0 — опущена, 1 — поднята
LIFT_DOWN = 0
LIFT_UP = 1

# loaded ровера: 0 — пустой, 1 — с БВС, 2 — с полезной нагрузкой
LOADED_EMPTY = 0
LOADED_UAV = 1
LOADED_USEFUL = 2

# Заряд батареи в начале задачи, %
CHARGE_FULL = 100
# Допустимый вес груза в taskInputPayload, кг
CARGO_WEIGHT_MIN = 0.0
CARGO_WEIGHT_MAX = 150.0

# Описание шагов задачи 1 (llm/info_krs.md; тексты шагов 4, 5, 7, 8, 9 —
# по таблице llm/info_krs_task1.md); шаги 5 и 10-13 — аварийные ветки
# (исполняются в вариантах 2 и 4)
STEP_DESC: dict[int, str] = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера в зону погрузки (ПВХ)",
    2: "Ровер в зоне погрузки. Поиск корзины",
    3: "Корзина найдена. Взятие груза и оценка веса",
    4: "Вес груза в норме. Перемещение ровера с грузом в АСС далее шаг 6. Если не в норме то шаг 5",
    5: "Вес груза слишком большой. Формирование сообщения об ошибке и передача его в СВП. "
       "Оставление груза на ПВХ. Перемещение ровера без груза в АСС. Далее шаг 13",
    6: "Груз привезён в АСС. Установка груза на весы",
    7: "Взвешивание и проверка развесовки. Если груз и развесовка в норме то далее шаг 8 иначе шаг 10.",
    8: "Вес и центр масс груза в допустимых пределах. Помещение груза в ячейку хранения.",
    9: "Ровер в АСС. Груз принят. Далее шаг 14.",
    10: "Вес или центр масс груза не в допустимых пределах. Формирование сообщения об ошибке "
        "и передача его в СВП. Перемещение груза на площадку временного хранения (ПВХ)",
    11: "Разгрузка на площадку временного хранения (ПВХ)",
    12: "Перемещение ровера в АСС",
    13: "Ровер в АСС. Груз не принят",
    14: "Задача приёма груза в АСС окончена",
}

# Значения полей ровера (navigation, lift, loaded) по шагам задачи 1
# (таблица «Значение полей на разных этапах (шагах) задачи», llm/info_krs.md)
STEP_ROVER: dict[int, tuple[int, int, int]] = {
    0: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    1: (33, LIFT_DOWN, LOADED_EMPTY),
    2: (32, LIFT_DOWN, LOADED_EMPTY),
    3: (32, LIFT_UP, LOADED_USEFUL),
    4: (38, LIFT_UP, LOADED_USEFUL),
    5: (38, LIFT_DOWN, LOADED_EMPTY),
    6: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    7: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    8: (NAV_ASS, LIFT_UP, LOADED_USEFUL),
    9: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    10: (33, LIFT_UP, LOADED_USEFUL),
    11: (32, LIFT_UP, LOADED_USEFUL),
    12: (38, LIFT_DOWN, LOADED_EMPTY),
    13: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    14: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
}


# --- Задача 3 «Подготовка БВС к вылету» (llm/info_krs_task3.md) ---

# Номер задачи 3
TASK_NUM_UAV_PREP = 3
# Общее количество шагов задачи 3 (шаги 0-16)
TOTAL_STEPS_3 = 17
# Финальный шаг задачи 3: задача окончена
FINAL_STEP_3 = 16
# Шаги задачи 3, требующие подтверждения оператора: переход к следующему
# шагу стоит, пока по setTask не придёт подтверждение (флаг approved)
APPROVAL_STEPS_3 = (3, 5, 10, 12)
# Refueling в payload постановки задачи 3 — поле необязательное:
# при отсутствии берётся значение по умолчанию (1 — с дозаправкой)
REFUELING_DEFAULT = 1

# Последовательности шагов задачи 3: на шаге 7 ветка по CargoPresent —
# без полезной нагрузки (0) шаги 8-14 пропускаются (за шагом 7 — шаг 15)
SEQUENCE_3_FULL: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)
SEQUENCE_3_NO_CARGO: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6, 7, 15, 16)

# Описание шагов задачи 3 (llm/info_krs_task3.md)
STEP_DESC_3: dict[int, str] = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера к месту хранения БВС",
    2: "Ровер у места хранения БВС. Забирает БВС",
    3: "Ожидание подтверждения оператора что ровер забрал БВС из места хранения БВС. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 3: Подготовка БВС к вылету»",
    4: "Перемещение БВС к МХГ",
    5: "БВС у МХГ. Ожидание окончания заправки. Для перехода к следующему шагу "
       "ждем подтверждения согласно описанному в пункте «Постановка и снятие задачи "
       "номер 3: Подготовка БВС к вылету»",
    6: "Перемещение ровера с БВС на ВПП",
    7: "БВС на ВПП. Перемещение ровера в МХЗ. (если CargoPresent = 0 далее шаг 15)",
    8: "Ровер в МХЗ. Ожидание получение груза ровером",
    9: "Перемещение ровера с грузом на ВПП",
    10: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
        "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 3: "
        "Подготовка БВС к вылету»",
    11: "Ровер поднимает рохлю",
    12: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
        "Для перехода к следующему шагу ждем подтверждения согласно описанному "
        "в пункте «Постановка и снятие задачи номер 3: Подготовка БВС к вылету»",
    13: "Ровер опускает рохлю.",
    14: "ПН на БВС. Рохля опущена. Перемещение ровера в МХЗ",
    15: "Ровер в МХЗ",
    16: "Задача подготовки БВС к вылету окончена",
}

# Значения полей ровера (navigation, lift, loaded) по шагам задачи 3
# (таблица «Значение полей на разных этапах (шагах) задачи»,
# llm/info_krs_task3.md): navigation — 7 в АСС, 21 АСС -> место хранения
# БВС, 9 в месте хранения БВС, 15 место хранения БВС -> МХГ, 1 в МХГ,
# 10 МХГ -> ВПП1, 36 ВПП1 -> АСС, 34 АСС -> ВПП1, 3 в ПВВ1; loaded —
# 1 с БВС, 2 с полезной нагрузкой
STEP_ROVER_3: dict[int, tuple[int, int, int]] = {
    0: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    1: (21, LIFT_DOWN, LOADED_EMPTY),
    2: (9, LIFT_DOWN, LOADED_USEFUL),
    3: (9, LIFT_UP, LOADED_UAV),
    4: (15, LIFT_UP, LOADED_UAV),
    5: (1, LIFT_DOWN, LOADED_EMPTY),
    6: (10, LIFT_UP, LOADED_UAV),
    7: (36, LIFT_DOWN, LOADED_EMPTY),
    8: (NAV_ASS, LIFT_DOWN, LOADED_USEFUL),
    9: (34, LIFT_DOWN, LOADED_USEFUL),
    10: (3, LIFT_DOWN, LOADED_USEFUL),
    11: (3, LIFT_UP, LOADED_USEFUL),
    12: (3, LIFT_UP, LOADED_USEFUL),
    13: (3, LIFT_UP, LOADED_EMPTY),
    14: (36, LIFT_DOWN, LOADED_EMPTY),
    15: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
    16: (NAV_ASS, LIFT_DOWN, LOADED_EMPTY),
}


# --- Задача 4 «Приём БВС» (llm/info_krs_task4.md) ---

# Номер задачи 4
TASK_NUM_UAV_RECEIVE = 4
# Общее количество шагов задачи 4 (шаги 0-29)
TOTAL_STEPS_4 = 30
# Финальный шаг задачи 4: задача окончена
FINAL_STEP_4 = 29
# Шаги задачи 4, требующие подтверждения оператора: переход к следующему
# шагу стоит, пока по setTask не придёт подтверждение (флаг approved)
APPROVAL_STEPS_4 = (2, 4, 6, 11, 13, 18, 23, 25)

# Источник значений navigation ровера на шагах задачи 4: по ВПП приёма
# (VPPin_id), по ВПП взлёта (VPPout_id) либо фиксированное значение
NAV_VPP_IN = "in"
NAV_VPP_OUT = "out"

# Описание шагов задачи 4 (llm/info_krs_task4.md)
STEP_DESC_4: dict[int, str] = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Перемещение ровера к ВПП. (если CargoFromBVS = 0 далее шаг 10)",
    2: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
       "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
       "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    3: "Ровер поднимает рохлю",
    4: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    5: "Ровер опускает рохлю",
    6: "Рохля опущена. Ожидание разрешения на переход к следующему шагу. "
       "Для перехода к следующему шагу ждем подтверждения согласно описанному "
       "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    7: "ПН не на БВС. Перемещение ровера с ПН в МХЗ.",
    8: "Ровер в МХЗ. Ожидание принятия ПН АСС",
    9: "Груз принят. Перемещение ровера к ВПП",
    10: "Ровер на ВПП. Подцепляет БВС",
    11: "Ожидание подтверждения оператором, что ровер подцепил БВС, винт довернут "
        "и зафиксирован. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    12: "Перемещение ровера с БВС к МХ. (если Refueling = 1 далее шаг 18)",
    13: "БВС у МХГ. Ожидание окончания слива топлива и разрешения от оператора "
        "двигаться дальше. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    14: "Топливо слито. Перемещение ровера с БВС в место хранения БВС",
    15: "Ровер в месте хранения БВС.",
    16: "БВС в месте хранения. Перемещение ровера в МХЗ",
    17: "Ровер в МХЗ. БВС принят. Далее шаг 29",
    18: "БВС у МХГ. Ожидание окончания заправки и разрешения от оператора "
        "двигаться дальше. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    19: "Перемещение ровера с БВС на ВПП",
    20: "БВС на ВПП. Перемещение ровера в МХЗ. (если CargoPresent = 0 далее шаг 28)",
    21: "Ровер в МХЗ. Ожидание получение груза ровером от АСС",
    22: "Перемещение ровера с грузом на ВПП",
    23: "Ровер на ВПП и спозиционировался под БВС. Ожидание разрешения на переход "
        "к следующему шагу. Для перехода к следующему шагу ждем подтверждения "
        "согласно описанному в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    24: "Ровер поднимает рохлю",
    25: "Рохля поднята, ожидание разрешения на переход к следующему шагу. "
        "Для перехода к следующему шагу ждем подтверждения согласно описанному "
        "в пункте «Постановка и снятие задачи номер 4: Приём БВС»",
    26: "Ровер опускает рохлю.",
    27: "ПН на БВС. Рохля опущена. Перемещение ровера в МХЗ",
    28: "Ровер в МХЗ. БВС готов к взлёту.",
    29: "Задача принять БВС с грузом окончена",
}


# Значения полей ровера задачи 4 по шагам: пары «ВПП1 (ВПП2)» из таблицы
# «Значение полей на разных этапах (шагах) задачи» (llm/info_krs_task4.md).
# Формат: (navigation ВПП1, navigation ВПП2, lift, loaded, источник):
# шаги 1-12 — по ВПП приёма (NAV_VPP_IN), шаги 19-27 — по ВПП взлёта
# (NAV_VPP_OUT), прочие — фиксированные значения (None). navigation —
# 34/35 АСС -> ВПП1/2, 3/4 в ВПП1/2, 36/37 ВПП1/2 -> АСС, 12/13
# ВПП1/2 -> МХГ, 10/11 МХГ -> ВПП1/2, 7 АСС, 1 МХГ, 14 МХГ -> место
# хранения БВС, 9 место хранения БВС
STEP_ROVER_4: dict[int, tuple[int, int, int, int, str | None]] = {
    0: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
    1: (34, 35, LIFT_DOWN, LOADED_EMPTY, NAV_VPP_IN),
    2: (3, 4, LIFT_UP, LOADED_EMPTY, NAV_VPP_IN),
    3: (3, 4, LIFT_UP, LOADED_USEFUL, NAV_VPP_IN),
    4: (3, 4, LIFT_UP, LOADED_USEFUL, NAV_VPP_IN),
    5: (3, 4, LIFT_DOWN, LOADED_USEFUL, NAV_VPP_IN),
    6: (3, 4, LIFT_DOWN, LOADED_USEFUL, NAV_VPP_IN),
    7: (36, 37, LIFT_DOWN, LOADED_USEFUL, NAV_VPP_IN),
    8: (7, 7, LIFT_DOWN, LOADED_USEFUL, None),
    9: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
    10: (3, 4, LIFT_UP, LOADED_EMPTY, NAV_VPP_IN),
    11: (3, 4, LIFT_UP, LOADED_UAV, NAV_VPP_IN),
    12: (12, 13, LIFT_UP, LOADED_UAV, NAV_VPP_IN),
    13: (1, 1, LIFT_DOWN, LOADED_EMPTY, None),
    14: (14, 14, LIFT_UP, LOADED_UAV, None),
    15: (9, 9, LIFT_UP, LOADED_UAV, None),
    16: (9, 9, LIFT_DOWN, LOADED_EMPTY, None),
    17: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
    18: (1, 1, LIFT_DOWN, LOADED_EMPTY, None),
    19: (10, 11, LIFT_UP, LOADED_UAV, NAV_VPP_OUT),
    20: (36, 37, LIFT_DOWN, LOADED_EMPTY, NAV_VPP_OUT),
    21: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
    22: (34, 35, LIFT_DOWN, LOADED_USEFUL, NAV_VPP_OUT),
    23: (3, 4, LIFT_DOWN, LOADED_USEFUL, NAV_VPP_OUT),
    24: (3, 4, LIFT_UP, LOADED_USEFUL, NAV_VPP_OUT),
    25: (3, 4, LIFT_UP, LOADED_USEFUL, NAV_VPP_OUT),
    26: (3, 4, LIFT_DOWN, LOADED_EMPTY, NAV_VPP_OUT),
    27: (36, 37, LIFT_DOWN, LOADED_EMPTY, NAV_VPP_OUT),
    28: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
    29: (7, 7, LIFT_DOWN, LOADED_EMPTY, None),
}


# --- Задача 5 «Проведение очистки территории» (llm/info_krs_task5.md) ---

# Номер задачи 5
TASK_NUM_CLEANUP = 5
# Общее количество шагов задачи 5 (шаги 0-4)
TOTAL_STEPS_5 = 5
# Финальный шаг задачи 5: задача окончена
FINAL_STEP_5 = 4
# Шаг очистки территории: проходит по одному разу на каждую зону из zones
CLEAN_STEP_5 = 2
# Время очистки одной зоны, с: каждый проход шага 2 длится STEP_INTERVAL_SEC
ZONE_CLEAN_INTERVAL_SEC = STEP_INTERVAL_SEC
# Полный каталог зон очистки (7 зон протокола): только эти зоны могут быть
# указаны в списке zones постановки задачи 5
ALL_ZONES: tuple[int, ...] = (3, 4, 9, 26, 27, 28, 29)
# Статусы зон в taskProgress (llm/info_krs_task5.md)
ZONE_NOT_QUEUED = 0  # зона не указана в списке zones постановки
ZONE_QUEUED = 1     # указана, но ровер до неё ещё не доехал
ZONE_CLEANING = 2   # ровер очищает зону
ZONE_DONE = 3        # ровер очистил зону
# navigation ровера очистки вне шага 2: база МХЗ ворота 2
NAV_MHZ_GATE2 = 6

# Описание шагов задачи 5 (llm/info_krs_task5.md)
STEP_DESC_5: dict[int, str] = {
    0: "Ожидание начала выполнения задачи. Контрольная проверка систем, выбор ровера и т.п.",
    1: "Выезд ровера очистки с базы МХЗ ворота 2",
    2: "Выполняется очистка территории. Если в объекте taskInputPayload в ключе zones "
       "указано несколько зон очистки, то при завершении очистки одной зоны следует "
       "перейти к очистке следующей до окончания списка зон очистки. После завершения "
       "всего списка переход к шагу 3",
    3: "Возврат ровера очистки в МХЗ ворота 2",
    4: "Ровер в МХЗ ворота 2. Очистка завершена",
}

# Значения полей ровера (navigation, lift, loaded) по шагам задачи 5
# (таблица «Значение полей на разных этапах (шагах) задачи»,
# llm/info_krs_task5.md): на шаге 2 navigation — номер текущей зоны
# очистки (подставляется заглушкой в _resolve_step_rover_5), на остальных
# шагах — 6 (база МХЗ ворота 2); lift и loaded всегда 0
STEP_ROVER_5: dict[int, tuple[int, int, int]] = {
    0: (NAV_MHZ_GATE2, LIFT_DOWN, LOADED_EMPTY),
    1: (NAV_MHZ_GATE2, LIFT_DOWN, LOADED_EMPTY),
    2: (NAV_MHZ_GATE2, LIFT_DOWN, LOADED_EMPTY),  # navigation — текущая зона
    3: (NAV_MHZ_GATE2, LIFT_DOWN, LOADED_EMPTY),
    4: (NAV_MHZ_GATE2, LIFT_DOWN, LOADED_EMPTY),
}


# Определения задач, исполняемых заглушкой: поля taskProgress и ровера
# вычисляются по таблицам выполняемой задачи (её taskNum)
TASKS: dict[int, dict] = {
    # задача 1 «Приём груза в АСС»: взвешивание на шаге 7, подтверждения
    # оператора не требуются
    TASK_NUM_RECEIVE: {
        "total_steps": TOTAL_STEPS,
        "final_step": FINAL_STEP,
        "weight_step": WEIGHT_STEP,   # None — задача без взвешивания
        "step_desc": STEP_DESC,
        "step_rover": STEP_ROVER,
        "approval_steps": (),
    },
    # задача 3 «Подготовка БВС к вылету»: без взвешивания, шаги 3, 5, 10, 12
    # требуют подтверждения оператора
    TASK_NUM_UAV_PREP: {
        "total_steps": TOTAL_STEPS_3,
        "final_step": FINAL_STEP_3,
        "weight_step": None,
        "step_desc": STEP_DESC_3,
        "step_rover": STEP_ROVER_3,
        "approval_steps": APPROVAL_STEPS_3,
    },
    # задача 4 «Приём БВС»: без взвешивания, шаги 2, 4, 6, 11, 13, 18,
    # 23, 25 требуют подтверждения оператора; таблица полей ровера
    # зависит от ВПП приёма/взлёта — конкретные значения navigation
    # собираются по VPPin_id/VPPout_id (step_rover_vpp + _resolve_step_rover_4)
    TASK_NUM_UAV_RECEIVE: {
        "total_steps": TOTAL_STEPS_4,
        "final_step": FINAL_STEP_4,
        "weight_step": None,
        "step_desc": STEP_DESC_4,
        "step_rover": None,  # не используется: зависит от ВПП
        "step_rover_vpp": STEP_ROVER_4,
        "approval_steps": APPROVAL_STEPS_4,
    },
    # задача 5 «Проведение очистки территории»: без взвешивания и
    # подтверждений оператора; шаг 2 проходит по одному разу на каждую
    # зону списка zones — navigation и статусы зон вычисляются по счётчику
    # проходов (step_rover_cleanup + _resolve_step_rover_5 / _cleanup_zones)
    TASK_NUM_CLEANUP: {
        "total_steps": TOTAL_STEPS_5,
        "final_step": FINAL_STEP_5,
        "weight_step": None,
        "step_desc": STEP_DESC_5,
        "step_rover": None,  # не используется: зависит от текущей зоны
        "step_rover_cleanup": STEP_ROVER_5,
        "approval_steps": (),
    },
}


class FakeKrsClient:
    """Имитация КРС: задачи 1 «Приём груза в АСС», 3 «Подготовка БВС
    к вылету», 4 «Приём БВС» и 5 «Проведение очистки территории»,
    роверы R001/R002, пуши изменений."""

    def __init__(self, rovers: dict[str, FakeRover]) -> None:
        """
        :param rovers: заглушки роверов (services/mock_rover.py) — единое
                       хранилище статуса для эндпоинтов /api/v1/krs и
                       /api/v1/rovers/{id_rover}; заглушка КРС регистрируется
                       у них контроллером (инициатором задачных полей)
        """
        self.task_input: dict | None = None        # taskInputPayload поставленной задачи
        self.variant: dict = VARIANT_DEFAULT       # параметры варианта задачи (по task_id)
        self.current_step: int | None = None       # текущий шаг задачи
        self.weighted_load: float | None = None   # результат взвешивания на весах
        # сколько раз применён шаг 2 задачи 5 (сколько зон очистки начато);
        # зона с индексом cleanup_pass - 1 очищается, зоны до неё — выполнены
        self.cleanup_pass: int = 0
        # id ровера-исполнителя текущей/последней задачи (задачи 1/3/4 — R001,
        # задача 5 — ровер очистки R002): определяется один раз при постановке
        # (_exec_rover) и используется до следующей постановки — при снятии
        # статус сбрасывается именно у исполнителя, а не у фолбэка
        self.exec_rover_id: str = ROVER_TASK
        self.finished: bool = True                # задача не выполняется
        self._rovers: dict[str, FakeRover] = rovers  # заглушки роверов (единое состояние)
        self._frozen: bool = False                    # пауза ровера: шаги и заряд заморожены
        self._queues: list[asyncio.Queue] = []    # очереди пушей соединений
        self._steps_task: asyncio.Task | None = None  # фоновая задача перехода по шагам
        self._charge_task: asyncio.Task | None = None  # фоновая задача уменьшения заряда
        # подтверждение оператора шага задач 3 и 4 (setTask с флагом approved)
        self._approval: asyncio.Event = asyncio.Event()
        for rover in rovers.values():
            rover.set_controller(self)

    # --- подписки на изменения статуса ---
    def subscribe(self) -> asyncio.Queue:
        """Регистрирует очередь соединения для пушей статуса КРС.

        :return: очередь, в которую заглушка кладёт снапшот ответа getStatus
                 при изменении любого поля
        """
        queue: asyncio.Queue = asyncio.Queue()
        self._queues.append(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        """Отменяет пуш статуса в соединение (при отключении клиента)."""
        if queue in self._queues:
            self._queues.remove(queue)

    def _notify(self) -> None:
        """Кладёт снапшот ответа getStatus в очередь каждого подписчика."""
        snapshot = self.status()
        for queue in self._queues:
            queue.put_nowait(snapshot)

    def _notify_error(self, text: str) -> None:
        """Кладёт сообщение об ошибке варианта в очередь каждого подписчика.

        Эндпоинт отправит его клиенту как {"error": text} (в том же формате,
        что и ошибки приёмника команд), не разрывая соединения.

        :param text: текст сообщения об ошибке
        """
        for queue in self._queues:
            queue.put_nowait(("error", text))

    # --- статус КРС ---
    def status(self) -> dict:
        """Снапшот — формат ответа на getStatus (llm/info_krs.md)."""
        return {
            "tasks": [self._task_progress()] if self.task_input is not None else [],
            "rovers": [
                {"id": rover_id, "robotStatus": rover.status()}
                for rover_id, rover in self._rovers.items()
            ],
        }

    def _task_def(self) -> dict:
        """Определение выполняемой задачи (таблицы шагов и полей ровера).

        Задача определяется по taskNum выполняемой taskInputPayload;
        вызывается только пока задача поставлена (task_input не None).
        Для задачи 4 таблица полей ровера зависит от ВПП приёма и взлёта:
        конкретные значения navigation собираются по VPPin_id/VPPout_id
        (пары «ВПП1 (ВПП2)» в STEP_ROVER_4). Для задачи 5 navigation на
        шаге 2 — номер текущей зоны очистки (по счётчику проходов
        cleanup_pass).

        :return: словарь из TASKS для текущей задачи (с готовой таблицей
                 step_rover)
        """
        task_def = TASKS[self.task_input["taskNum"]]
        if "step_rover_vpp" in task_def:
            return dict(task_def, step_rover=self._resolve_step_rover_4())
        if "step_rover_cleanup" in task_def:
            return dict(task_def, step_rover=self._resolve_step_rover_5())
        return task_def

    def _resolve_step_rover_4(self) -> dict[int, tuple[int, int, int]]:
        """Таблица (navigation, lift, loaded) ровера задачи 4 для выбранных ВПП.

        Шаги 1-12 проходят по ВПП приёма (VPPin_id), шаги 19-27 — по ВПП
        взлёта (VPPout_id; при Refueling = 0 эти шаги не проходят, значение
        роли не играет), прочие шаги — фиксированные значения. Значения
        navigation для ВПП2 указаны в скобках в таблице протокола
        (llm/info_krs_task4.md).

        :return: словарь шаг -> (navigation, lift, loaded)
        """
        vpp_in = self.task_input["VPPin_id"]
        vpp_out = self.task_input["VPPout_id"]
        table: dict[int, tuple[int, int, int]] = {}
        for step, (nav1, nav2, lift, loaded, source) in STEP_ROVER_4.items():
            if source == NAV_VPP_IN:
                navigation = nav2 if vpp_in == 2 else nav1
            elif source == NAV_VPP_OUT:
                navigation = nav2 if vpp_out == 2 else nav1
            else:
                navigation = nav1
            table[step] = (navigation, lift, loaded)
        return table

    def _resolve_step_rover_5(self) -> dict[int, tuple[int, int, int]]:
        """Таблица (navigation, lift, loaded) ровера задачи 5 очистки.

        На шаге 2 navigation — номер текущей зоны очистки: зоны из списка
        zones постановки обрабатываются последовательно, по одному
        проходу шага 2 на зону (ZONE_CLEAN_INTERVAL_SEC на зону); текущая
        зона — по счётчику проходов cleanup_pass. На остальных шагах
        navigation — 6 (база МХЗ ворота 2), lift и loaded всегда 0
        (таблица STEP_ROVER_5).

        :return: словарь шаг -> (navigation, lift, loaded)
        """
        zones = self.task_input["zones"]
        # индекс текущей зоны: на шаге 2 счётчик проходов уже не ноль
        zone_index = min(self.cleanup_pass, len(zones)) - 1 if self.cleanup_pass else 0
        table: dict[int, tuple[int, int, int]] = {}
        for step, (_, lift, loaded) in STEP_ROVER_5.items():
            navigation = zones[zone_index] if step == CLEAN_STEP_5 else NAV_MHZ_GATE2
            table[step] = (navigation, lift, loaded)
        return table

    def _task_progress(self) -> dict:
        """Элемент массива tasks: taskInput + taskProgress выполняемой/завершённой задачи."""
        task_def = self._task_def()
        step = self.current_step
        _, lift, _ = task_def["step_rover"][step]
        task_progress: dict = {
            "currentStep": step,
            "totalSteps": task_def["total_steps"],
            "stepDesc": task_def["step_desc"][step],
            "taskAlarms": [],  # аварий по задаче не бывает
        }
        # результат взвешивания присутствует только в задаче приёма груза
        # (llm/info_krs_task3.md); в задаче 3 поля weightedLoad нет
        if task_def["weight_step"] is not None:
            task_progress["weightedLoad"] = self.weighted_load
        # зоны: у задачи 5 — полный каталог из 7 зон со статусами по ходу
        # очистки (llm/info_krs_task5.md), у остальных задач — плейсхолдер
        if self.task_input.get("taskNum") == TASK_NUM_CLEANUP:
            task_progress["zones"] = self._cleanup_zones()
        else:
            task_progress["zones"] = [{"zone": 0, "status": 0}]
        # lift присутствует только на шагах, где ровер поднял рохлю
        if lift == LIFT_UP:
            task_progress["lift"] = lift
        return {"taskInput": dict(self.task_input), "taskProgress": task_progress}

    def _cleanup_zones(self) -> list[dict]:
        """Каталог статусов зон очистки задачи 5 для taskProgress.

        Полный каталог из 7 зон протокола (ALL_ZONES): зоны вне списка
        zones постановки — ZONE_NOT_QUEUED (0); на шагах до очистки зоны
        из списка — ZONE_QUEUED (1); зона, которую ровер очищает на
        текущем проходе шага 2, — ZONE_CLEANING (2); очищенные —
        ZONE_DONE (3). После шага 2 (шаги 3-4) все зоны списка выполнены.

        :return: список {"zone": <номер>, "status": <0-3>} по каталогу зон
        """
        zones = self.task_input["zones"]
        # сколько зон полностью очищено к текущему моменту: на шаге 2
        # текущая зона ещё очищается (не в числе выполненных)
        done = self.cleanup_pass - (1 if self.current_step == CLEAN_STEP_5 else 0)
        catalog: list[dict] = []
        for zone in ALL_ZONES:
            if zone not in zones:
                status = ZONE_NOT_QUEUED
            else:
                index = zones.index(zone)
                if index < done:
                    status = ZONE_DONE
                elif index == done and self.current_step == CLEAN_STEP_5:
                    status = ZONE_CLEANING
                else:
                    status = ZONE_QUEUED
            catalog.append({"zone": zone, "status": status})
        return catalog

    def _exec_rover(self) -> str:
        """id ровера, исполняющего ставящуюся задачу.

        Задачу 5 «Проведение очистки территории» исполняет ровер очистки
        R002 (ROVER_CLEANUP), задачи 1/3/4 — R001 (ROVER_TASK). Вызывается
        один раз при постановке (task_input уже назначен), результат
        хранится в exec_rover_id до следующей постановки: снятие задачи
        сбрасывает статус именно у исполнителя.

        :return: id ровера — исполнителя задачи
        """
        if self.task_input is not None and self.task_input.get("taskNum") == TASK_NUM_CLEANUP:
            return ROVER_CLEANUP
        return ROVER_TASK

    def _sync_rover(self) -> None:
        """Синхронизирует статус ровера, исполняющего задачу, с её состоянием.

        navigation/lift/loaded вычисляются по текущему шагу (задачи нет —
        значения по умолчанию: ровер в АСС, рохля опущена, пустой);
        state/task_id/taskNum — по признаку выполнения задачи. Вызывается
        при постановке задачи, переходе шага, завершении и снятии перед
        рассылкой снапшотов: ровер сам пушит изменение своим подписчикам,
        снапшот КРС читает тот же объект (единое состояние роверов).
        """
        rover = self._rovers[self.exec_rover_id]
        if self.current_step is not None:
            navigation, lift, loaded = self._task_def()["step_rover"][self.current_step]
        else:
            navigation, lift, loaded = NAV_ASS, LIFT_DOWN, LOADED_EMPTY
        busy = not self.finished
        rover.apply_task(
            # task_id берётся через get: у задачи 5 поле необязательное
            # (в примерах протокола отсутствует) — тогда ровер без задачи
            task_id=self.task_input.get("task_id") if busy else None,
            task_num=self.task_input["taskNum"] if busy else 0,
            state="busy" if busy else "idle",
            navigation=navigation, lift=lift, loaded=loaded,
        )

    # --- команда setTask (llm/info_krs.md, llm/info_krs_task3.md,
    #     llm/info_krs_task4.md) ---
    def start_task(self, payload: dict) -> None:
        """Постановка задачи 1 «Приём груза в АСС», задачи 3
        «Подготовка БВС к вылету», задачи 4 «Приём БВС» или задачи 5
        «Проведение очистки территории» для ровера-исполнителя:
        задачи 1/3/4 — R001, задача 5 — ровер очистки R002.

        Если в payload присутствует истиный флаг finish, это команда
        снятия выполняемой задачи: валидация полей постановки не
        выполняется, выполняется stop_task(). Если присутствует истиный
        флаг approved, это подтверждение оператора шага задачи
        (подтверждения есть у задач 3 и 4): выполняется _approve_step().

        Задача сбрасывается на шаг 0, заряд ровера становится 100% и
        запускаются фоновые циклы перехода по шагам (интервал
        STEP_INTERVAL_SEC) и уменьшения заряда (CHARGE_INTERVAL_SEC).
        Для задачи 1 вариант последовательности шагов и ошибка варианта
        выбираются по полю task_id (llm/info_krs_task1_mod.md). Для
        задачи 3 вариантов нет: CargoPresent = 1 — полная
        последовательность шагов 0-16, CargoPresent = 0 — шаги 8-14
        пропускаются (за шагом 7 следует шаг 15); на шагах 3, 5, 10, 12
        переход стоит до подтверждения оператора (setTask с approved).
        Для задачи 4 последовательность собирается по веткам протокола
        (llm/info_krs_task4.md): CargoFromBVS = 0 — шаги 2-9 пропускаются,
        Refueling = 1 — за шагом 12 шаги 18-20 и далее ветка CargoPresent
        (0 — шаги 21-27 пропускаются), иначе шаги 13-17 и сразу финальный
        шаг 29; подтверждения оператора — на шагах 2, 4, 6, 11, 13, 18,
        23, 25; навигация ровера на шагах 1-12 — по VPPin_id, на шагах
        19-27 — по VPPout_id. Для задачи 5 (llm/info_krs_task5.md)
        вариантов и подтверждений нет: шаг 2 «Выполняется очистка
        территории» проходит по одному разу на каждую зону списка zones
        (ZONE_CLEAN_INTERVAL_SEC на зону, navigation — номер текущей
        зоны, в taskProgress — полный каталог зон со статусами), поле
        task_id необязательное.
        Изменение рассылается подписчикам. Повторная постановка при наличии
        задачи в списке (выполняется или завершена) отклоняется ошибкой
        ValueError: завершённая задача удаляется из списка только снятием.

        :param payload: taskInputPayload — поля постановки задачи 1
                        (task_id, taskNum, basket_id, cargoWeight),
                        задачи 3 (task_id, taskNum, VPP_id, Refueling
                        (необязательное), CargoPresent, basket_id),
                        задачи 4 (task_id, taskNum, VPPin_id, VPPout_id,
                        Refueling (необязательное), CargoPresent,
                        CargoFromBVS, basket_id) или задачи 5 (taskNum,
                        zones; task_id — необязательное); либо объект
                        с флагом finish (снятие) или approved
                        (подтверждение шага)
        :raises ValueError: невалидный payload или задача уже в списке
        """
        # команда остановки: флаг finish не требует полей постановки задачи
        if isinstance(payload, dict) and payload.get("finish"):
            self.stop_task()
            return
        # подтверждение шага задач 3 и 4: флаг approved обрабатывается
        # отдельно от постановки
        if isinstance(payload, dict) and payload.get("approved"):
            self._approve_step(payload)
            return
        # задача в списке (выполняется или завершена): постановка отклоняется
        if self.task_input is not None:
            raise ValueError("Задача уже выполняется или завершена, "
                             "повторная постановка отклоняется (снимите задачу командой finish)")
        # валидация и параметры — по номеру задачи в payload
        if isinstance(payload, dict) and payload.get("taskNum") == TASK_NUM_UAV_PREP:
            self.task_input = self._validate_payload_uav(payload)
            # ветка шага 7: без полезной нагрузки шаги 8-14 пропускаются
            if self.task_input["CargoPresent"] == 1:
                sequence = SEQUENCE_3_FULL
            else:
                sequence = SEQUENCE_3_NO_CARGO
            self.variant = {"sequence": sequence, "error_step": None,
                           "error_text": None, "weighted_heavy": False}
        elif isinstance(payload, dict) and payload.get("taskNum") == TASK_NUM_UAV_RECEIVE:
            self.task_input = self._validate_payload_uav_receive(payload)
            # последовательность собирается по веткам протокола:
            # CargoFromBVS, Refueling, CargoPresent
            self.variant = {"sequence": self._build_sequence_uav_receive(
                self.task_input["CargoFromBVS"], self.task_input["Refueling"],
                self.task_input["CargoPresent"]),
                "error_step": None, "error_text": None, "weighted_heavy": False}
        elif isinstance(payload, dict) and payload.get("taskNum") == TASK_NUM_CLEANUP:
            self.task_input = self._validate_payload_cleanup(payload)
            # задача 5: шаг 2 проходит по одному разу на каждую зону списка
            # zones (ZONE_CLEAN_INTERVAL_SEC на зону), затем возврат на
            # базу (шаги 3-4)
            self.variant = {"sequence": (0, 1) + (CLEAN_STEP_5,) * len(self.task_input["zones"])
                            + (3, FINAL_STEP_5),
                            "error_step": None, "error_text": None, "weighted_heavy": False}
        else:
            self.task_input = self._validate_payload(payload)
            # вариант последовательности шагов задачи 1 выбирается по task_id
            # ("01"-"04" и короткие формы "1"-"4" — task1_variant)
            self.variant = task1_variant(self.task_input["task_id"])
        self.current_step = self.variant["sequence"][0]
        self.weighted_load = None
        self.cleanup_pass = 0
        # ровер-исполнитель фиксируется на время задачи (задача 5 — R002,
        # задачи 1/3/4 — R001), чтобы снятие сбрасывало статус исполнителя
        self.exec_rover_id = self._exec_rover()
        self.finished = False
        self._frozen = False
        self._approval.clear()
        # в начале выполнения задачи заряд ровера-исполнителя всегда 100%
        self._rovers[self.exec_rover_id].apply_charge(CHARGE_FULL)
        self._sync_rover()
        self._notify()
        self._steps_task = asyncio.create_task(self._run_steps())
        self._charge_task = asyncio.create_task(self._run_charge())

    def _clear_task(self) -> None:
        """Сбрасывает состояние задачи (после снятия).

        taskInput, текущий шаг и результат взвешивания очищаются, поэтому
        ответ getStatus содержит пустой массив tasks. Вызывается только
        снятием (команда finish): завершённая задача остаётся в списке
        до снятия.
        """
        self.task_input = None
        self.current_step = None
        self.weighted_load = None
        self.cleanup_pass = 0

    def stop_task(self) -> None:
        """Снятие задачи из списка (команда finish) — единственный способ
        её удаления.

        Завершённая (финальный шаг) задача в списке остаётся: снапшот
        "tasks": [] не отправляется автоматически, только снятием. При
        снятии отменяются фоновые циклы перехода по шагам и уменьшения
        заряда (в том числе ожидание подтверждения оператора, если задача
        стояла на шаге, требующем подтверждения) и сбрасывается состояние
        задачи
        (taskInput, текущий шаг, результат взвешивания), поэтому ответ на
        следующий getStatus содержит пустой массив tasks, а ровер
        переходит в idle. Подписчикам рассылается снапшот как при команде
        getStatus. Снятие при отсутствии задачи в списке — молчаливый
        no-op: команда остановки никогда не выдаёт аварийного сообщения.
        """
        if self.task_input is None:
            return
        for task in (self._steps_task, self._charge_task):
            if task is not None:
                task.cancel()
        self._steps_task = None
        self._charge_task = None
        self._frozen = False
        self._approval.clear()
        self._clear_task()
        self.finished = True
        self._sync_rover()
        self._notify()

    @staticmethod
    def _validate_payload(payload: dict) -> dict:
        """Проверка taskInputPayload задачи 1 (llm/info_krs.md).

        :raises ValueError: отсутствует поле, неверный тип или значение
        """
        if not isinstance(payload, dict):
            raise ValueError("taskInputPayload должен быть объектом")
        try:
            task_id = str(payload["task_id"])
            task_num = int(payload["taskNum"])
            basket_id = str(payload["basket_id"])
            cargo_weight = float(payload["cargoWeight"])
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        if task_num != TASK_NUM_RECEIVE:
            raise ValueError(f"Заглушка выполняет только задачу 1 (Приём груза в АСС), "
                             f"задачу 3 (Подготовка БВС к вылету), задачу 4 (Приём БВС) "
                             f"или задачу 5 (Проведение очистки территории), "
                             f"получена задача {task_num}")
        if not CARGO_WEIGHT_MIN <= cargo_weight <= CARGO_WEIGHT_MAX:
            raise ValueError(
                f"cargoWeight должен быть в диапазоне {CARGO_WEIGHT_MIN}-{CARGO_WEIGHT_MAX} кг")
        return {
            "task_id": task_id,
            "taskNum": task_num,
            "basket_id": basket_id,
            "cargoWeight": cargo_weight,
        }

    @staticmethod
    def _validate_payload_uav(payload: dict) -> dict:
        """Проверка taskInputPayload задачи 3 «Подготовка БВС к вылету»
        (llm/info_krs_task3.md).

        Поле Refueling необязательное: при отсутствии берётся значение
        по умолчанию REFUELING_DEFAULT (1 — с дозаправкой) и реакции на
        отсутствие поля нет; ограничение «CargoPresent всегда 0, если
        Refueling = 0» проверяется по итоговому значению.

        :raises ValueError: отсутствует поле, неверный тип или значение
        """
        if not isinstance(payload, dict):
            raise ValueError("taskInputPayload должен быть объектом")
        try:
            task_id = str(payload["task_id"])
            task_num = int(payload["taskNum"])
            vpp_id = int(payload["VPP_id"])
            refueling = int(payload.get("Refueling", REFUELING_DEFAULT))
            cargo_present = int(payload["CargoPresent"])
            basket_id = str(payload["basket_id"])
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        if task_num != TASK_NUM_UAV_PREP:
            raise ValueError(f"Заглушка выполняет только задачу {TASK_NUM_UAV_PREP} "
                             f"(Подготовка БВС к вылету)")
        if vpp_id not in (1, 2):
            raise ValueError("VPP_id должен быть 1 (ВПП № 1) или 2 (ВПП № 2)")
        if refueling not in (0, 1):
            raise ValueError("Refueling должен быть 0 (без дозаправки) или 1 (с дозаправкой)")
        if cargo_present not in (0, 1):
            raise ValueError("CargoPresent должен быть 0 (без полезной нагрузки) "
                             "или 1 (с полезной нагрузкой)")
        # CargoPresent всегда принимает 0, если Refueling = 0 (протокол)
        if refueling == 0 and cargo_present != 0:
            raise ValueError("CargoPresent всегда принимает 0, если Refueling = 0")
        return {
            "task_id": task_id,
            "taskNum": task_num,
            "VPP_id": vpp_id,
            "Refueling": refueling,
            "CargoPresent": cargo_present,
            "basket_id": basket_id,
        }

    @staticmethod
    def _build_sequence_uav_receive(cargo_from_bvs: int, refueling: int,
                                    cargo_present: int) -> tuple[int, ...]:
        """Собирает последовательность шагов задачи 4 по веткам протокола
        (llm/info_krs_task4.md).

        Ветки: CargoFromBVS = 0 — шаги 2-9 (съём полезной нагрузки с БВС)
        пропускаются (за шагом 1 — шаг 10); Refueling = 1 — за шагом 12
        идут шаги 18-20 (заправка БВС, подготовка к взлёту) и далее ветка
        CargoPresent (0 — шаги 21-27 пропускаются, за шагом 20 — шаг 28),
        иначе — шаги 13-17 (слив топлива, место хранения БВС) и сразу
        финальный шаг 29.

        :param cargo_from_bvs: CargoPresent-подобный флаг наличия ПН на БВС (0/1)
        :param refueling:     флаг дозаправки (0/1)
        :param cargo_present: флаг необходимости взятия ПН (0/1)
        :return:              кортеж шагов последовательности
        """
        sequence: list[int] = [0, 1]
        if cargo_from_bvs == 1:
            # съём полезной нагрузки с БВС на ВПП приёма (шаги 2-9)
            sequence.extend(range(2, 10))
        sequence.extend((10, 11, 12))
        if refueling == 1:
            # заправка БВС у МХГ и подготовка к взлёту (шаги 18-20)
            sequence.extend((18, 19, 20))
            if cargo_present == 1:
                # погрузка полезной нагрузки на БВС (шаги 21-27)
                sequence.extend(range(21, 28))
            sequence.append(28)
        else:
            # слив топлива и размещение БВС в месте хранения (шаги 13-17)
            sequence.extend(range(13, 18))
        sequence.append(FINAL_STEP_4)
        return tuple(sequence)

    @staticmethod
    def _validate_payload_uav_receive(payload: dict) -> dict:
        """Проверка taskInputPayload задачи 4 «Приём БВС»
        (llm/info_krs_task4.md).

        Поле Refueling необязательное: при отсутствии берётся
        REFUELING_DEFAULT (1 — с дозаправкой) и реакции на отсутствие поля
        нет. При Refueling = 1 поле VPPout_id — номер ВПП взлёта (1 или 2),
        при Refueling = 0 — "FF" (взлёт не производится). При
        CargoPresent = 1 обязателен basket_id (номер корзины), при
        CargoPresent = 0 basket_id должен быть null.

        :raises ValueError: отсутствует поле, неверный тип или значение
        """
        if not isinstance(payload, dict):
            raise ValueError("taskInputPayload должен быть объектом")
        try:
            task_id = str(payload["task_id"])
            task_num = int(payload["taskNum"])
            vpp_in = int(payload["VPPin_id"])
            refueling = int(payload.get("Refueling", REFUELING_DEFAULT))
            cargo_present = int(payload["CargoPresent"])
            cargo_from_bvs = int(payload["CargoFromBVS"])
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        if task_num != TASK_NUM_UAV_RECEIVE:
            raise ValueError(f"Заглушка выполняет только задачу {TASK_NUM_UAV_RECEIVE} "
                             f"(Приём БВС)")
        if vpp_in not in (1, 2):
            raise ValueError("VPPin_id должен быть 1 (ВПП № 1) или 2 (ВПП № 2)")
        if refueling not in (0, 1):
            raise ValueError("Refueling должен быть 0 (без дозаправки) или 1 (с дозаправкой)")
        if cargo_present not in (0, 1):
            raise ValueError("CargoPresent должен быть 0 (без полезной нагрузки) "
                             "или 1 (с полезной нагрузкой)")
        if cargo_from_bvs not in (0, 1):
            raise ValueError("CargoFromBVS должен быть 0 (нет полезной нагрузки на БВС) "
                             "или 1 (есть полезная нагрузка на БВС)")
        # CargoPresent всегда принимает 0, если Refueling = 0 (протокол)
        if refueling == 0 and cargo_present != 0:
            raise ValueError("CargoPresent всегда принимает 0, если Refueling = 0")
        # VPPout_id: ВПП взлёта при дозаправке, "FF" — если без дозаправки
        # (взлёт БВС не производится)
        try:
            vpp_out_raw = payload["VPPout_id"]
        except KeyError as ex:
            raise ValueError("Отсутствует поле VPPout_id в taskInputPayload") from ex
        if refueling == 1:
            try:
                vpp_out: int | str = int(vpp_out_raw)
            except (TypeError, ValueError) as ex:
                raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
            if vpp_out not in (1, 2):
                raise ValueError("VPPout_id должен быть 1 (ВПП № 1) или 2 (ВПП № 2)")
        elif isinstance(vpp_out_raw, str) and vpp_out_raw.upper() == "FF":
            vpp_out = "FF"
        elif isinstance(vpp_out_raw, int) and vpp_out_raw == 255:
            vpp_out = "FF"
        else:
            raise ValueError('VPPout_id должен быть "FF", если Refueling = 0')
        # basket_id: корзина с грузом нужна только при CargoPresent = 1
        basket_raw = payload.get("basket_id")
        if cargo_present == 1:
            if not isinstance(basket_raw, str) or not basket_raw:
                raise ValueError("basket_id обязателен (номер корзины), если CargoPresent = 1")
            basket_id: str | None = str(basket_raw)
        else:
            if basket_raw is not None:
                raise ValueError("basket_id должен быть null, если CargoPresent = 0")
            basket_id = None
        return {
            "task_id": task_id,
            "taskNum": task_num,
            "VPPin_id": vpp_in,
            "VPPout_id": vpp_out,
            "Refueling": refueling,
            "CargoPresent": cargo_present,
            "CargoFromBVS": cargo_from_bvs,
            "basket_id": basket_id,
        }

    @staticmethod
    def _validate_payload_cleanup(payload: dict) -> dict:
        """Проверка taskInputPayload задачи 5 «Проведение очистки
        территории» (llm/info_krs_task5.md).

        Поле task_id необязательное: в примерах протокола задачи 5 его
        нет — при присутствии сохраняется (taskInput возвращается клиенту
        как есть), при отсутствии не добавляется, а task_id ровера
        остаётся null. zones — непустой список номеров зон очистки из
        полного каталога ALL_ZONES (3, 4, 9, 26, 27, 28, 29) без
        повторов.

        :raises ValueError: отсутствует поле, неверный тип или значение
        """
        if not isinstance(payload, dict):
            raise ValueError("taskInputPayload должен быть объектом")
        try:
            task_num = int(payload["taskNum"])
            zones_raw = payload["zones"]
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        if task_num != TASK_NUM_CLEANUP:
            raise ValueError(f"Заглушка выполняет только задачу {TASK_NUM_CLEANUP} "
                             f"(Проведение очистки территории)")
        if not isinstance(zones_raw, (list, tuple)) or not zones_raw:
            raise ValueError("zones должен быть непустым списком зон очистки, "
                            "например [3, 26, 27]")
        zones: list[int] = []
        for zone_raw in zones_raw:
            try:
                zone = int(zone_raw)
            except (TypeError, ValueError) as ex:
                raise ValueError(f"Неверное значение зоны очистки в taskInputPayload: {ex}") from ex
            if zone not in ALL_ZONES:
                raise ValueError(f"Неизвестная зона очистки {zone}: доступные зоны "
                                 f"{list(ALL_ZONES)}")
            zones.append(zone)
        if len(set(zones)) != len(zones):
            raise ValueError("Зоны очистки не должны повторяться")
        result: dict = {"taskNum": task_num, "zones": zones}
        # task_id необязательное: при отсутствии не добавляется в taskInput
        task_id = payload.get("task_id")
        if task_id is not None:
            result["task_id"] = str(task_id)
        return result

    # --- подтверждение шага оператором (задачи 3 и 4) ---
    def _approve_step(self, payload: dict) -> None:
        """Подтверждение оператором текущего шага задачи (флаг approved).

        Подтверждение принимается только для выполняемой задачи: task_id и
        taskNum команды должны совпадать с постановкой, а текущий шаг —
        входить в число шагов, требующих подтверждения (задача 3: шаги
        3, 5, 10, 12; задача 4: шаги 2, 4, 6, 11, 13, 18, 23, 25).
        Подтверждение не меняет полей задачи: переход к следующему шагу
        произойдёт через STEP_INTERVAL_SEC.

        :param payload: taskInputPayload подтверждения — task_id, taskNum,
                        approved
        :raises ValueError: нет выполняемой задачи, не совпадают task_id/
                            taskNum либо шаг не требует подтверждения
        """
        if self.finished or self.task_input is None:
            raise ValueError("Нет выполняемой задачи: подтверждать нечего")
        try:
            task_id = str(payload["task_id"])
            task_num = int(payload["taskNum"])
        except KeyError as ex:
            raise ValueError(f"Отсутствует поле {ex.args[0]} в taskInputPayload") from ex
        except (TypeError, ValueError) as ex:
            raise ValueError(f"Неверное значение поля в taskInputPayload: {ex}") from ex
        # task_id берётся через get: у задачи 5 поле необязательное
        if task_id != self.task_input.get("task_id"):
            raise ValueError("task_id подтверждения не совпадает с выполняемой задачей")
        if task_num != self.task_input["taskNum"]:
            raise ValueError("taskNum подтверждения не совпадает с выполняемой задачей")
        if self.current_step not in self._task_def()["approval_steps"]:
            raise ValueError(f"Шаг {self.current_step} не требует подтверждения оператора")
        self._approval.set()

    # --- фоновые циклы задачи ---
    async def _run_steps(self) -> None:
        """Переход по шагам последовательности задачи с интервалом STEP_INTERVAL_SEC.

        В паузе (freeze — команда pause ровера) отсчёт интервала стоит:
        после снятия паузы переход продолжается с места остановки. На шагах
        задач 3 и 4, требующих подтверждения оператора, переход к следующему
        шагу стоит до команды setTask с флагом approved.
        """
        try:
            for step in self.variant["sequence"][1:]:
                await self._wait_run(STEP_INTERVAL_SEC)
                self._apply_step(step)
                # шаг, требующий подтверждения: ждём оператора
                if not self.finished and step in self._task_def()["approval_steps"]:
                    await self._wait_approval()
        except asyncio.CancelledError:
            pass

    async def _wait_approval(self) -> None:
        """Ожидание подтверждения оператора текущего шага (флаг approved).

        Событие сбрасывается перед ожиданием: подтверждение, присланное
        после пуша шага, не теряется. Пауза ровера (freeze) на само
        ожидание не влияет — остановленный ровер не переходит по шагам,
        а подтверждённый шаг срабатывает через STEP_INTERVAL_SEC уже
        после снятия паузы (отсчёт стоит в _wait_run). Снятие задачи
        (finish) отменяет ожидание вместе с фоновым циклом шагов.
        """
        self._approval.clear()
        await self._approval.wait()

    def _apply_step(self, step: int) -> None:
        """Устанавливает шаг задачи и обновляет результат взвешивания.

        Шаги, финальный шаг и таблицы полей ровера берутся из определения
        выполняемой задачи (TASKS). На шаге взвешивания WEIGHT_STEP задачи 1
        (если он есть в последовательности варианта) груз взвешен на весах
        АСС: weightedLoad равен весу груза из taskInputPayload, а для
        варианта 3 «Тяжёлый груз» — фактическому весу вне допустимых
        пределов (более 150 кг: CARGO_WEIGHT_MAX + WEIGHT_HEAVY_OVER).
        Вариант 2 не проходит
        взвешивание — weightedLoad остаётся null (задача 3 взвешивания не
        содержит). Финальный шаг помечает задачу оконченной (ровер
        переходит в idle, шаги и расход заряда останавливаются), но сама
        задача в списке остаётся: снапшот "tasks": [] автоматически не
        отправляется — задача удаляется из списка только снятием
        (stop_task, команда finish). На шаге ошибки варианта вслед за
        снапшотом в сокет выдаётся сообщение error. Изменения рассылаются
        подписчикам.
        """
        task_def = self._task_def()
        self.current_step = step
        # задача 5: очередной проход шага 2 — начинается очистка следующей
        # зоны списка zones (navigation ровера и статусы зон в taskProgress
        # вычисляются по счётчику проходов cleanup_pass)
        if self.task_input.get("taskNum") == TASK_NUM_CLEANUP and step == CLEAN_STEP_5:
            self.cleanup_pass += 1
        # взвешивание — только в задаче приёма груза (весы АСС)
        if task_def["weight_step"] is not None and step == task_def["weight_step"]:
            if self.variant["weighted_heavy"]:
                # вариант 3 «Тяжёлый груз»: весы показывают фактический
                # вес груза вне допустимых пределов (более 150 кг)
                self.weighted_load = round(CARGO_WEIGHT_MAX + WEIGHT_HEAVY_OVER, 1)
            else:
                self.weighted_load = self.task_input["cargoWeight"]
        self.finished = step == task_def["final_step"]
        self._sync_rover()
        self._notify()
        # выдача сообщения об ошибке варианта в сокет на шаге ошибки
        if self.variant["error_step"] == step:
            self._notify_error(self.variant["error_text"])

    async def _run_charge(self) -> None:
        """Уменьшает заряд батареи ровера-исполнителя на 1% каждые
        CHARGE_INTERVAL_SEC (задача 5 — R002, задачи 1/3/4 — R001).

        Заряд уменьшается только до окончания выполнения задачи
        (финального шага) и не тикает в паузе (freeze — команда pause
        ровера). Каждое изменение рассылается подписчикам КРС и ровера.
        """
        try:
            while not self.finished:
                await self._wait_run(CHARGE_INTERVAL_SEC)
                if self.finished:
                    break
                rover = self._rovers[self.exec_rover_id]
                rover.apply_charge(rover.charge - 1)
                self._notify()
        except asyncio.CancelledError:
            pass

    # --- пауза задачи (команда pause ровера) ---
    def freeze(self, rover_id: str) -> None:
        """Пауза выполнения задачи (команда pause ровера).

        Прогресс шагов и расход заряда замораживаются: отсчёт интервалов
        стоит, пока ровер не снят с паузы командой continue (состояние
        задачи и текущий шаг не меняются). Действует только для ровера,
        исполняющего задачу, и только пока задача выполняется. Изменение
        рассылается подписчикам КРС (ready/faults ровера уже обновлены
        заглушкой ровера).

        :param rover_id: id ровера, приславшего команду pause
        """
        if self._frozen or rover_id != self.exec_rover_id or self.finished:
            return
        self._frozen = True
        self._notify()

    def unfreeze(self, rover_id: str) -> None:
        """Снятие паузы выполнения задачи (команда continue ровера).

        Отсчёт интервалов шагов и заряда возобновляется с места остановки.

        :param rover_id: id ровера, приславшего команду continue
        """
        if not self._frozen or rover_id != self.exec_rover_id:
            return
        self._frozen = False
        self._notify()

    async def _wait_run(self, seconds: float) -> None:
        """Выжидает интервал с учётом паузы (freeze).

        Время, проведённое в паузе, в отсчёт интервала не засчитывается:
        после снятия паузы интервал продолжается с места остановки.

        :param seconds: длительность интервала, с
        """
        waited = 0.0
        while waited < seconds:
            if self._frozen:
                await asyncio.sleep(FREEZE_POLL_SEC)
                continue
            chunk = min(FREEZE_POLL_SEC, seconds - waited)
            await asyncio.sleep(chunk)
            waited += chunk