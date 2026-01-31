# Hook: При ошибке в тестах

> Этот hook выполняется когда тесты падают.

## Алгоритм исправления

### 1. 📖 Прочитай полный traceback

```bash
pytest tests/test_handlers_market.py -v --tb=long
```

Найди:
- **Файл и строку** где произошла ошибка
- **Тип ошибки** (AssertionError, TypeError, etc.)
- **Сообщение** ошибки

### 2. 🔍 Классифицируй ошибку

| Тип | Описание | Действие |
|-----|----------|----------|
| `AssertionError` | Мок не вызван или неверные аргументы | Проверь mock.assert_called |
| `AttributeError` | Нет атрибута у объекта | Проверь spec= в MagicMock |
| `TypeError` | Неверный тип аргумента | Проверь сигнатуру функции |
| `ImportError` | Модуль не найден | Проверь путь импорта |
| `KeyError` | Ключ не найден в dict | Проверь mock_fsm_context._data |
| `asyncio.TimeoutError` | Таймаут async операции | Добавь mock для async вызова |

### 3. 🎯 Определи где проблема

**Проблема в ТЕСТЕ:**
- Мок настроен неправильно
- Неверные ожидания (assert)
- Не хватает setup/teardown

**Проблема в КОДЕ:**
- Логика работает не так как ожидалось
- Забыт await
- Неверная обработка данных

### 4. ✏️ Исправь ОДНУ вещь

**Правило:** Исправляй либо тест, либо код. Не оба сразу!

Если не уверен где проблема:
1. Добавь `print()` в тест для отладки
2. Запусти тест с `-s` флагом: `pytest test.py -v -s`
3. Посмотри что происходит

### 5. 🔄 Повтори

```bash
pytest tests/ -x --tb=short
```

## Примеры исправлений

### AssertionError: Expected call to set_state

**Traceback:**
```
AssertionError: expected call not found.
Expected: set_state(<MarketAnalysisStates.waiting_for_address>)
Actual: not called
```

**Диагностика:**
- `set_state` не вызвался
- Возможно хендлер не дошёл до этой строки

**Решение:**
```python
# Проверь что хендлер вызывается правильно
await handler(mock_message, mock_fsm_context)

# Проверь условия в хендлере
if message.chat.type == "private":  # Это условие выполняется?
```

### AttributeError: 'MagicMock' has no attribute 'text'

**Traceback:**
```
AttributeError: Mock object has no attribute 'text'
```

**Диагностика:**
- MagicMock не имеет атрибута `text`
- Нужно явно добавить

**Решение:**
```python
# Добавь атрибут в фикстуру
mock_message.text = "/market"
```

### TypeError: object MagicMock can't be used in 'await' expression

**Traceback:**
```
TypeError: object MagicMock can't be used in 'await' expression
```

**Диагностика:**
- Мок не поддерживает await
- Нужен AsyncMock

**Решение:**
```python
# Замени MagicMock на AsyncMock
from unittest.mock import AsyncMock

mock_message.answer = AsyncMock(return_value=MagicMock())
```

## Чеклист отладки

```markdown
## Debug checklist

- [ ] Прочитал полный traceback
- [ ] Определил тип ошибки
- [ ] Понял где проблема (тест или код)
- [ ] Исправил ОДНУ вещь
- [ ] Запустил тест снова
- [ ] Тест прошёл? → Продолжай работу
- [ ] Тест не прошёл? → Повтори с шага 1
```

## Полезные команды

```bash
# Подробный вывод
pytest test.py -v --tb=long

# С выводом print()
pytest test.py -v -s

# Остановиться на первом падении
pytest test.py -x

# Запустить только упавшие тесты
pytest test.py --lf

# Интерактивный отладчик при падении
pytest test.py --pdb
```
