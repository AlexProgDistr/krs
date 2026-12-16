# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Окружение

Рабочее окружение — `.venv` в корне проекта (Python 3.10, интерпретатор `./.venv/Scripts/python.exe`; основной пакет — `asyncua` 2.0.1). Пустой venv в корне (папки `Lib/`, `Scripts/` без точки) и системные Python не содержат нужных пакетов — не использовать. В консоли для читаемых русских сообщений задавать `PYTHONIOENCODING=utf-8`.

## Команды

```bash
# Запуск сервера (прод):
./.venv/Scripts/python.exe probe_for_server_v2.py

# Запуск сервера без reload (для тестов):
PYTHONIOENCODING=utf-8 ./.venv/Scripts/python.exe -c "import uvicorn; uvicorn.run('probe_for_server_v2:app', host='127.0.0.1', port=8000)"

# Тесты (websocket-клиенты; требуют уже запущенный сервер на 127.0.0.1:8000):
PYTHONIOENCODING=utf-8 ./.venv/Scripts/python.exe test_ws_probe.py         # ворота, 10 сценариев
PYTHONIOENCODING=utf-8 ./.venv/Scripts/python.exe test_ws_probe_light.py  # свет, 10 сценариев
PYTHONIOENCODING=utf-8 ./.venv/Scripts/python.exe test_ws_probe_climate.py  # микроклимат, 13 сценариев
```

Тесты — интеграционные сценарии против живого сервера, не pytest. Меняют состояние заглушки, порядок шагов важен.

## Архитектура

`probe_for_server_v2.py` — FastAPI-сервер, websocket-эндпоинты управления МХЗ (малый гидрозамок). Активные: `/api/v1/gates` (рольставни), `/api/v1/light` (освещение) и `/api/v1/conditioning` (микроклимат); эндпоинты `/api/v1/krs`, `/api/v1/rovers/{id}` закомментированы.

Схема обмена одним websocket-соединением:
1. Клиент первым сообщением шлёт `{"getStatus": 0}` — создаётся подписка на теги ПЛК.
2. Сервер пушит изменения статусов **накопительным словарём** (каждое уведомление — весь словарь статусов, не дельта).
3. Команды управления (`cmdGate`/`cmdMode`, `cmdLight`/`cmdMode`, `setTemp`) клиент шлёт в тот же websocket; их читает фоновый приёмник и пишет теги в ПЛК.
4. Повторный `getStatus` сбрасывает накопленную ошибку `error` и возвращает снапшот статусов.

Ключевая развязка «кто что читает»: первое сообщение читает сам эндпоинт, все последующие — приёмник из `utils/write_tag.py`. Ошибки приёмника кладутся в общую с событиями очередь как пара `("error", msg)`.

**Заглушки ПЛК.** Эндпоинты gates/light/conditioning подключаются не к реальному OPCUA, а к имитациям: `services/mock_plc.py` (`FakeClient`, ворота), `services/mock_light_plc.py` (`FakeLightClient`, свет) и `services/mock_microclimat.py` (`FakeMicroclimatClient`, микроклимат). Все повторяют интерфейс `asyncua.Client` (`get_node`, `create_subscription`, `write_values`, контекстный менеджер); `FakeNode`/`FakeSubscription` общие, импортируются из `mock_plc.py`. Поведение бито́вых статусов и кодов команд определяется протоколами: `llm/info.md` (ворота: биты 0-3 концевики/приводы, бит 8 режим: cmdMode 1 → 0, cmdMode 0 → 1; время движения 10 с), `llm/info_light.md` (свет: бит 0 контактор, бит 4 режим; наружное всегда в ручном) и `llm/info_microclimat.md` (микроклимат: биты 0-14 статуса, `temp` 10.0-20.0 °C и биты случайны; заглушка обновляет их фоновым циклом раз в 10 с — `RANDOM_UPDATE_SEC`; команда `setTemp` — уставка `rTemperatureSet`). При изменении заглушки эти файлы — источник истины.

**Теги.** Соответствие имён и OPCUA-нод в `json/*.json` (формат `{имя: суффикс ноды}`, базы добавляются из `settings.BASE_NODE_ID`); загружаются в `lifespan` при старте. `settings.py` — URL ПЛК, период подписки `PUBLISH_INTERVAL_MS`, теги мониторинга.

**Подписки.** `services/subscribe.py` — `BaseSubscriber.datachange_notification()` кладёт `(имя, значение)` в очередь; наследники (`GateSubsriber`, `LightSubsriber` и т.д.) отличаются только типом.

`models/` и `enums/` — pydantic-модели и перечисления для закомментированных эндпоинтов КРС и роверов; в активном коде не используются.

Логи — `services/logger.py`, ротация в `logs/krs_log.log` (путь в `settings.FILE_LOG`).

## Соглашения

- Python-код пишется с аннотациями типов и docstring у функций; комментарии и документация на русском.
- При изменении поведения заглушек обновлять сценарии в `test_ws_probe.py` / `test_ws_probe_light.py` / `test_ws_probe_climate.py` и наоборот: тесты фиксируют эталонное поведение (например, `QUIET_SEC = 11.0` в воротном тесте привязан к 10-секундному времени движения; в тесте микроклимата `REGEN_WAIT_SEC = 15.0` в сценарии 2 привязан к 10-секундному циклу обновления случайных тегов).
- Запуск сервера и тестов, изменение файлов — только с разрешения пользователя.
