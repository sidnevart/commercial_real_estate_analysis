# Skill: Написание тестов для хендлеров

## Когда использовать
- Создание тестов для FSM-хендлеров в `bot/handlers/`
- Тестирование callback-обработчиков
- Покрытие edge cases

## Пайплайн

### 1. Определи что тестируем
- Какой хендлер? (`market_analysis.py`, `lot_evaluation.py`, `admin.py`)
- Какие состояния FSM?
- Какие callbacks?

### 2. Импортируй фикстуры из conftest.py
```python
import pytest
from unittest.mock import patch, AsyncMock

# Фикстуры автоматически доступны:
# - mock_bot
# - mock_message
# - mock_callback_query
# - mock_fsm_context
# - mock_geocoder
```

### 3. Структура теста (Arrange-Act-Assert)
```python
@pytest.mark.asyncio
async def test_market_start_command(mock_message, mock_fsm_context):
    # Arrange
    mock_message.text = "/market"
    mock_message.chat.type = "private"
    
    # Act
    from bot.handlers.market_analysis import market_start_handler
    await market_start_handler(mock_message, mock_fsm_context)
    
    # Assert
    mock_fsm_context.set_state.assert_called_once()
    mock_message.answer.assert_called_once()
    # Проверяем что в ответе есть ключевые слова
    call_args = mock_message.answer.call_args
    assert "адрес" in call_args[0][0].lower()
```

### 4. Тестирование переходов FSM
```python
@pytest.mark.asyncio
async def test_address_confirmation_flow(mock_callback_query, mock_fsm_context):
    # Arrange
    mock_callback_query.data = "market_address_confirm"
    await mock_fsm_context.update_data(
        address="Москва, Тверская, 1",
        lat=55.7558,
        lon=37.6173
    )
    
    # Act
    from bot.handlers.market_analysis import address_confirm_callback
    await address_confirm_callback(mock_callback_query, mock_fsm_context)
    
    # Assert
    # Проверяем что состояние изменилось на selecting_segment
    from bot.handlers.market_analysis import MarketAnalysisStates
    mock_fsm_context.set_state.assert_called_with(
        MarketAnalysisStates.selecting_segment
    )
```

### 5. Тестирование с моком геокодера
```python
@pytest.mark.asyncio
async def test_address_geocoding(mock_message, mock_fsm_context, mock_geocoder):
    # Arrange
    mock_message.text = "Москва, Тверская улица, 1"
    
    with patch('bot.handlers.market_analysis.geocode_address', mock_geocoder):
        # Act
        from bot.handlers.market_analysis import process_address
        await process_address(mock_message, mock_fsm_context)
        
        # Assert
        data = await mock_fsm_context.get_data()
        assert data.get('lat') is not None
        assert data.get('lon') is not None
```

## Чеклист покрытия

### Для каждого хендлера:
- [ ] Happy path (успешный flow)
- [ ] Невалидный ввод
- [ ] Отмена на каждом шаге (cancel callback)
- [ ] Кнопка "Назад" (back callback)
- [ ] Таймаут внешних сервисов

### Для FSM:
- [ ] Переход в каждое состояние
- [ ] Данные сохраняются корректно
- [ ] clear() вызывается при отмене

## Запуск тестов

```bash
# Только хендлеры
pytest tests/test_handlers_*.py -v

# С покрытием
pytest tests/test_handlers_*.py -v --cov=bot/handlers

# Один тест
pytest tests/test_handlers_market.py::test_market_start_command -v
```
