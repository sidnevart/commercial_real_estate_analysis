# Command: /test

> Запуск и анализ тестов

## Использование

```
/test                    # Все тесты
/test handlers           # Только хендлеры
/test market             # Только market_analysis
/test path/to/file.py    # Конкретный файл
/test coverage           # С отчётом покрытия
```

## Что делает

1. **Запускает** pytest с нужными параметрами
2. **Анализирует** результат
3. **Диагностирует** падения
4. **Предлагает** исправления

## Команды pytest

### Базовые

```bash
# Все тесты
pytest tests/ -v

# Быстрая проверка (стоп на первом падении)
pytest tests/ -x --tb=short

# Конкретный файл
pytest tests/test_handlers_market.py -v

# Конкретный тест
pytest tests/test_handlers_market.py::test_market_start -v
```

### С покрытием

```bash
# Покрытие bot/ и core/
pytest tests/ -v --cov=bot --cov=core --cov-report=term-missing

# HTML отчёт
pytest tests/ --cov=bot --cov=core --cov-report=html
# Открыть htmlcov/index.html
```

### Отладка

```bash
# С выводом print()
pytest tests/ -v -s

# Интерактивный отладчик при падении
pytest tests/ --pdb

# Только упавшие ранее
pytest tests/ --lf
```

## Анализ результатов

### Все тесты прошли ✅

```
========================= test session starts ==========================
collected 25 items

tests/test_feature_flags.py ....                                   [ 16%]
tests/test_geocoder.py ......                                      [ 40%]
tests/test_handlers_market.py ..........                           [ 80%]
tests/test_lot_evaluator.py .....                                  [100%]

========================= 25 passed in 1.23s ===========================
```

**Действие:** Продолжай работу 👍

### Есть падения ❌

```
========================= test session starts ==========================
FAILED tests/test_handlers_market.py::test_address_input - AssertionError
========================= 1 failed, 24 passed in 1.45s =================
```

**Действие:**

1. Запусти упавший тест с подробным выводом:
   ```bash
   pytest tests/test_handlers_market.py::test_address_input -v --tb=long
   ```

2. Проанализируй traceback
3. Определи причину (см. таблицу ниже)
4. Исправь и повтори

### Таблица диагностики

| Ошибка | Причина | Решение |
|--------|---------|---------|
| `AssertionError: assert X == Y` | Неверное значение | Проверь логику кода |
| `AssertionError: Expected call` | Мок не вызван | Проверь что функция вызывается |
| `AttributeError` | Нет атрибута | Добавь атрибут в мок |
| `TypeError: can't await` | Нужен AsyncMock | Замени MagicMock → AsyncMock |
| `ImportError` | Неверный путь | Проверь импорты |

## Формат вывода

### Успех

```markdown
## /test handlers

```bash
pytest tests/test_handlers_*.py -v
```

### Результат
✅ **15 passed** in 0.82s

### Покрытие (handlers)
- market_analysis.py: 78%
- lot_evaluation.py: 65%
- admin.py: 45%

### Рекомендации
- Добавить тесты для admin.py (низкое покрытие)
```

### Падение

```markdown
## /test market

```bash
pytest tests/test_handlers_market.py -v
```

### Результат
❌ **1 failed**, 9 passed in 0.65s

### Упавший тест
`test_handlers_market.py::test_address_geocoding`

### Traceback
```
E       AssertionError: geocode_address was not awaited
```

### Диагностика
Функция `geocode_address` не была вызвана с await в хендлере.

### Предлагаемое исправление
```python
# Было:
result = geocode_address(address)

# Должно быть:
result = await geocode_address(address)
```

### Команда для повтора
```bash
pytest tests/test_handlers_market.py::test_address_geocoding -v
```
```

## Полезные флаги

| Флаг | Описание |
|------|----------|
| `-v` | Verbose — показать имена тестов |
| `-x` | Exit first — остановиться на первом падении |
| `-s` | No capture — показать print() |
| `--tb=short` | Короткий traceback |
| `--tb=long` | Полный traceback |
| `--lf` | Last failed — только упавшие ранее |
| `--pdb` | Debugger при падении |
