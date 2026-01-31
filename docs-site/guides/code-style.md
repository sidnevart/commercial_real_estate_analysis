# Code Style

Руководство по стилю кода проекта.

## Python

### Форматирование

Используем [Black](https://black.readthedocs.io/) для автоформатирования:

```bash
# Форматирование файла
black bot/handlers/market_analysis.py

# Форматирование всего проекта
black .
```

### Сортировка импортов

Используем [isort](https://pycqa.github.io/isort/):

```bash
isort bot/handlers/market_analysis.py
```

### Конфигурация Black + isort

В `pyproject.toml`:

```toml
[tool.black]
line-length = 100
target-version = ['py311']
include = '\.pyi?$'

[tool.isort]
profile = "black"
line_length = 100
```

### Type Hints

Используем аннотации типов везде:

```python
# ✅ Правильно
async def process_address(address: str, user_id: int) -> GeocodingResult:
    pass

# ❌ Неправильно
async def process_address(address, user_id):
    pass
```

### Docstrings

Google-style docstrings:

```python
async def analyze_market(
    address: str,
    segment: str,
    area: float,
    deal_type: str
) -> MarketAnalysisResult:
    """
    Анализирует рынок по заданным параметрам.
    
    Args:
        address: Адрес объекта
        segment: Сегмент недвижимости (office, retail, etc.)
        area: Площадь в м²
        deal_type: Тип сделки (sale, rent)
        
    Returns:
        MarketAnalysisResult с аналогами и метриками
        
    Raises:
        ValueError: Если адрес не найден
    """
    pass
```

## Структура файлов

### Handler

```python
"""
Хэндлеры для анализа рынка.

Реализует FSM-flow:
1. Ввод адреса
2. Подтверждение геолокации
3. Выбор сегмента
4. Ввод площади
5. Выбор типа сделки
6. Результаты анализа
"""

import logging
from typing import Optional

from aiogram import Router, F
from aiogram.types import Message, CallbackQuery
from aiogram.fsm.context import FSMContext

from core.config import CONFIG
from core.geocoder import geocode_address
from .states import MarketAnalysisStates

logger = logging.getLogger(__name__)
router = Router()


# FSM States
class MarketAnalysisStates(StatesGroup):
    waiting_for_address = State()
    confirming_address = State()
    # ...


# Entry point
@router.message(Command("market"))
async def cmd_market(message: Message, state: FSMContext) -> None:
    """Запуск анализа рынка."""
    await state.set_state(MarketAnalysisStates.waiting_for_address)
    await message.answer("Введите адрес для анализа:")


# Address processing
@router.message(MarketAnalysisStates.waiting_for_address)
async def process_address(message: Message, state: FSMContext) -> None:
    """Обработка введённого адреса."""
    # Implementation
    pass
```

## Именование

### Переменные и функции

```python
# snake_case
user_id = 123
async def get_market_data():
    pass
```

### Классы

```python
# PascalCase
class MarketAnalyzer:
    pass

class GeocodingResult:
    pass
```

### Константы

```python
# UPPER_CASE
DEFAULT_SEARCH_RADIUS = 2.0
MAX_ANALOGS_COUNT = 10
```

### Приватные методы

```python
class MarketAnalyzer:
    def analyze(self):
        self._validate_input()
        self._fetch_data()
    
    def _validate_input(self):  # Приватный метод
        pass
```

## Логирование

```python
import logging

logger = logging.getLogger(__name__)

# Уровни логирования
logger.debug("Детальная информация для отладки")
logger.info("Информационное сообщение")
logger.warning("Предупреждение")
logger.error("Ошибка", exc_info=True)
```

## Обработка ошибок

```python
async def process_address(address: str) -> GeocodingResult:
    try:
        result = await geocode_address(address)
        if not result.success:
            logger.warning(f"Geocoding failed for: {address}")
            raise ValueError("Адрес не найден")
        return result
    except aiohttp.ClientError as e:
        logger.error(f"Network error: {e}", exc_info=True)
        raise
    except Exception as e:
        logger.error(f"Unexpected error: {e}", exc_info=True)
        raise
```

## Тесты

### Именование тестов

```python
# test_<что_тестируем>_<условие>_<ожидание>
def test_geocode_address_valid_moscow_returns_coordinates():
    pass

def test_geocode_address_invalid_address_raises_error():
    pass

def test_market_analyzer_no_analogs_returns_empty_result():
    pass
```

### Структура теста (AAA)

```python
def test_market_analysis_with_valid_data():
    # Arrange
    address = "Москва, Тверская 12"
    segment = "office"
    area = 100.0
    
    # Act
    result = analyzer.analyze(address, segment, area)
    
    # Assert
    assert result.success
    assert len(result.analogs) > 0
```

## Pre-commit hooks

Установка:

```bash
pip install pre-commit
pre-commit install
```

`.pre-commit-config.yaml`:

```yaml
repos:
  - repo: https://github.com/psf/black
    rev: 23.9.1
    hooks:
      - id: black
        language_version: python3.11

  - repo: https://github.com/pycqa/isort
    rev: 5.12.0
    hooks:
      - id: isort

  - repo: https://github.com/pycqa/flake8
    rev: 6.1.0
    hooks:
      - id: flake8
```
