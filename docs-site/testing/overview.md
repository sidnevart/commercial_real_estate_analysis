# Обзор тестирования

Руководство по тестированию проекта.

## Статистика

| Метрика | Значение |
|---------|----------|
| Всего тестов | 172 |
| Passing | 171 |
| Handler тестов | 98 |
| Покрытие handlers | 84% |

## Типы тестов

```mermaid
pie title Распределение тестов
    "Handler tests" : 98
    "Core tests" : 50
    "E2E tests" : 24
```

### Unit тесты (`tests/test_*.py`)

Тесты бизнес-логики без внешних зависимостей:

```bash
./ci-venv/bin/python3 -m pytest tests/test_lot_evaluator.py -v
./ci-venv/bin/python3 -m pytest tests/test_market_analyzer.py -v
./ci-venv/bin/python3 -m pytest tests/test_feature_flags.py -v
```

### Handler тесты (`tests/test_handlers_*.py`)

Тесты FSM-хэндлеров бота:

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py -v    # 25 тестов
./ci-venv/bin/python3 -m pytest tests/test_handlers_evaluation.py -v # 38 тестов
./ci-venv/bin/python3 -m pytest tests/test_handlers_admin.py -v      # 35 тестов
```

### E2E тесты

End-to-end тесты с реальным Telegram API (см. [E2E тесты](/testing/e2e-tests)).

## Запуск тестов

### Все тесты

```bash
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/test_main_v2_e2e.py -v
```

### С покрытием

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py \
    --cov=bot/handlers \
    --cov-report=term-missing \
    --cov-report=html
```

### Конкретный тест

```bash
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py::TestAddressInput -v
```

### Параллельное выполнение

```bash
pip install pytest-xdist
./ci-venv/bin/python3 -m pytest tests/ -n auto
```

## Структура тестов

```
tests/
├── conftest.py                    # Фикстуры
├── test_handlers_market.py        # Market analysis (25)
├── test_handlers_evaluation.py    # Lot evaluation (38)
├── test_handlers_admin.py         # Admin panel (35)
├── test_lot_evaluator.py          # LotEvaluator unit
├── test_market_analyzer.py        # MarketAnalyzer unit
├── test_feature_flags.py          # FeatureFlags unit
├── test_geocoder.py               # Geocoder unit
├── test_healthcheck.py            # Healthcheck
└── e2e/                           # E2E тесты
    ├── conftest.py                # E2E фикстуры (Telethon)
    ├── test_market_e2e.py         # E2E /market (6)
    └── test_admin_e2e.py          # E2E /admin (4)
```

## Быстрый справочник команд

### Unit и Handler тесты

```bash
# Все тесты (кроме E2E)
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/e2e --ignore=tests/test_main_v2_e2e.py -v

# Только handler тесты
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py -v

# С покрытием кода
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py --cov=bot/handlers --cov-report=term-missing

# Конкретный файл
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py -v

# Конкретный класс
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py::TestAddressInput -v

# Конкретный метод
./ci-venv/bin/python3 -m pytest tests/test_handlers_market.py::TestAddressInput::test_address_empty -v
```

### E2E тесты

```bash
# Все E2E тесты
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -m e2e

# С подробным выводом (для дебага)
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -s

# Конкретный E2E тест
./ci-venv/bin/python3 -m pytest tests/e2e/test_market_e2e.py::TestMarketE2E::test_start_command -v
```

::: warning E2E требования
E2E тесты требуют настроенные credentials в `config.yaml`:
- `telegram_api_id` и `telegram_api_hash` — [my.telegram.org/apps](https://my.telegram.org/apps)
- `test_bot_token` — токен тестового бота
- `admin_user_ids` — ваш Telegram ID

Подробнее: [E2E тесты](/testing/e2e-tests)
:::

## Покрытие по модулям

| Модуль | Покрытие | Строк |
|--------|----------|-------|
| `market_analysis.py` | 98% | 146 |
| `admin.py` | 85% | 208 |
| `lot_evaluation.py` | 75% | 289 |
| **TOTAL** | **84%** | 647 |

## Написание тестов

### Базовый handler тест

```python
import pytest
from unittest.mock import patch, AsyncMock

from bot.handlers.market_analysis import cmd_market

class TestMarketCommand:
    @pytest.mark.asyncio
    async def test_market_start_command(self, mock_message, mock_fsm_context):
        """Команда /market должна установить состояние"""
        # Arrange
        mock_message.text = "/market"
        
        # Act
        await cmd_market(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
        mock_message.answer.assert_called_once()
```

### Тест с моком внешнего сервиса

```python
@pytest.mark.asyncio
async def test_address_geocoding_success(self, mock_message, mock_fsm_context):
    """Успешное геокодирование"""
    mock_message.text = "Москва, Тверская улица, 1"
    
    mock_geocode_result = MagicMock()
    mock_geocode_result.success = True
    mock_geocode_result.normalized_address = "Москва, ул. Тверская, д. 1"
    
    with patch('bot.handlers.market_analysis.geocode_address', 
               AsyncMock(return_value=mock_geocode_result)):
        await handle_address_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
```

## Best Practices

::: tip Рекомендации
1. **Один assert на тест** — проще находить причину падения
2. **Arrange-Act-Assert** — чёткая структура теста
3. **Изоляция** — каждый тест независим
4. **Описательные имена** — `test_address_too_short_returns_error`
5. **Фикстуры** — используйте conftest.py
:::

::: warning Избегайте
- Тестов, зависящих от порядка выполнения
- Захардкоженных путей и данных
- Слишком больших тестов
- Тестирования приватных методов
:::
