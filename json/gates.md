# gates.json: соответствие команд и тегов ПЛК

## Назначение

Файл связывает логические имена команд (`gate`, `cmdMode`, `cmdGate`) с именами переменных в ПЛК. Благодаря этому имена тегов хранятся в одном месте, а не разбросаны по коду.

## Структура

```json
{
  "gate": {
    "cmdMode": "iGateModeID",
    "cmdGate": "iGateCmdID"
  },
  "cmdMode": "icmdModeGate",
  "cmdGate": "icmdGate"
}
```

## Описание полей

| Путь | Тип | Значение |
|---|---|---|
| `gate` | объект | Группа тегов, относящихся к воротам |
| `gate.cmdMode` | строка | Имя тега, указывающего в каким воротам применяется команда cmdMode (ALL, Gate1, Gate2, Gate3) (`iGateModeID`) |
| `gate.cmdGate` | строка | Имя тега, указывающего в каким воротам применяется команда cmdGate (ALL, Gate1, Gate2, Gate3) (`iGateCmdID`) |
| `cmdMode` | строка | Имя тега режима ворот (Auto/Manual) (`icmdModeGate`) |
| `cmdGate` | строка | Имя тега команды ворот (STOP/OPEN/CLOSE) (`icmdGate`) |