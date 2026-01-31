# Покрытие кода

Руководство по измерению и улучшению покрытия тестами.

## Текущее покрытие

| Модуль | Покрытие | Тестов |
|--------|----------|--------|
| `bot/handlers/market_analysis.py` | 85% | 25 |
| `bot/handlers/lot_evaluation.py` | 82% | 38 |
| `bot/handlers/admin.py` | 86% | 35 |
| `core/lot_evaluator.py` | 78% | 12 |
| `core/market_analyzer.py` | 75% | 10 |
| **Handlers (общее)** | **84%** | **98** |

## Запуск с покрытием

### Базовый отчёт

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py \
    --cov=bot/handlers \
    --cov-report=term-missing
```

### HTML отчёт

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py \
    --cov=bot/handlers \
    --cov-report=html

# Открыть отчёт
open htmlcov/index.html
```

### XML для CI

```bash
./ci-venv/bin/python3 -m pytest tests/ \
    --cov=bot --cov=core \
    --cov-report=xml
```

## Интерпретация отчёта

### Terminal output

```
Name                              Stmts   Miss  Cover   Missing
---------------------------------------------------------------
bot/handlers/__init__.py              8      0   100%
bot/handlers/admin.py               156     22    86%   45-48, 112-120
bot/handlers/lot_evaluation.py      189     34    82%   78-85, 156-170
bot/handlers/market_analysis.py     142     21    85%   89-95, 134-140
---------------------------------------------------------------
TOTAL                               495     77    84%
```

- **Stmts** — всего строк кода
- **Miss** — непокрытых строк
- **Cover** — процент покрытия
- **Missing** — номера непокрытых строк

### HTML отчёт

```
htmlcov/
├── index.html              # Главная страница
├── bot_handlers_admin_py.html
├── bot_handlers_lot_evaluation_py.html
└── bot_handlers_market_analysis_py.html
```

Цветовая кодировка:
- 🟢 Зелёный — покрытый код
- 🔴 Красный — непокрытый код
- 🟡 Жёлтый — частично покрытый (branches)

## Минимальные требования

```ini
# pytest.ini или pyproject.toml
[tool.pytest.ini_options]
addopts = "--cov-fail-under=80"
```

```bash
# Fail если покрытие < 80%
./ci-venv/bin/python3 -m pytest tests/ \
    --cov=bot/handlers \
    --cov-fail-under=80
```

## Исключение файлов

### .coveragerc

```ini
[run]
omit =
    */tests/*
    */__pycache__/*
    */migrations/*
    */venv/*
    */ci-venv/*

[report]
exclude_lines =
    pragma: no cover
    def __repr__
    raise NotImplementedError
    if __name__ == .__main__.:
    if TYPE_CHECKING:
```

### pyproject.toml

```toml
[tool.coverage.run]
omit = [
    "tests/*",
    "*/__pycache__/*",
]

[tool.coverage.report]
exclude_lines = [
    "pragma: no cover",
    "def __repr__",
]
```

## Улучшение покрытия

### 1. Найти непокрытый код

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py \
    --cov=bot/handlers/market_analysis \
    --cov-report=term-missing
```

### 2. Анализ Missing строк

```
Missing: 89-95, 134-140
```

Посмотреть что на этих строках:

```bash
sed -n '89,95p' bot/handlers/market_analysis.py
```

### 3. Написать тесты для непокрытых сценариев

Типичные непокрытые случаи:
- Error handlers
- Edge cases (пустой ввод, некорректные данные)
- Редкие ветки условий
- Exception handling

### 4. Пример добавления теста

```python
# Непокрытый код (строки 89-95):
if not result.success:
    await message.answer("❌ Ошибка геокодирования")
    return

# Добавляем тест:
@pytest.mark.asyncio
async def test_process_address_geocoding_error(bot_fixture):
    """Тест ошибки геокодирования"""
    with patch('core.geocoder.geocode_address') as mock:
        mock.return_value = GeocodingResult(
            success=False,
            error_message="API error"
        )
        
        await process_address(message, state)
        
        message.answer.assert_called_with("❌ Ошибка геокодирования")
```

## Branch Coverage

Отдельно считает покрытие веток (if/else):

```bash
./ci-venv/bin/python3 -m pytest tests/ \
    --cov=bot/handlers \
    --cov-branch \
    --cov-report=term-missing
```

Пример:

```python
def process(value):
    if value > 0:      # Branch 1: value > 0
        return "positive"
    elif value < 0:    # Branch 2: value < 0
        return "negative"
    else:              # Branch 3: value == 0
        return "zero"
```

Нужны тесты для всех трёх веток.

## CI/CD Integration

### GitHub Actions

```yaml
# .github/workflows/test.yml
- name: Run tests with coverage
  run: |
    pip install pytest pytest-cov
    pytest tests/ --cov=bot --cov=core --cov-report=xml
    
- name: Upload coverage to Codecov
  uses: codecov/codecov-action@v3
  with:
    file: ./coverage.xml
```

### Badge

```markdown
[![codecov](https://codecov.io/gh/user/repo/branch/main/graph/badge.svg)](https://codecov.io/gh/user/repo)
```

## Рекомендации

### Цели по покрытию

| Уровень | Покрытие | Описание |
|---------|----------|----------|
| Минимум | 70% | Базовая функциональность |
| Хорошо | 80% | Production-ready |
| Отлично | 90%+ | Critical systems |

### Что покрывать в первую очередь

1. **Бизнес-логика** — core модули
2. **Handlers** — пользовательские сценарии
3. **Валидация** — обработка ввода
4. **Error handling** — обработка ошибок

### Что можно не покрывать

- Boilerplate код
- Геттеры/сеттеры
- `__repr__`, `__str__`
- Код, помеченный `# pragma: no cover`
