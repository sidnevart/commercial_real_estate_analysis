# Pytest фикстуры

Документация по фикстурам в `tests/conftest.py`.

## Обзор фикстур

```mermaid
graph TD
    A[conftest.py] --> B[mock_bot]
    A --> C[mock_message]
    A --> D[mock_callback_query]
    A --> E[mock_fsm_context]
    A --> F[mock_config]
    A --> G[mock_feature_flags]
    A --> H[test_db]
    A --> I[mock_geocoder]
    A --> J[mock_market_analyzer]
    A --> K[mock_lot_evaluator]
    A --> L[sample_lot]
    A --> M[sample_offer]
    A --> N[test_env]
```

## Aiogram фикстуры

### mock_bot

```python
@pytest.fixture
def mock_bot():
    """Мок для aiogram Bot"""
    bot = AsyncMock(spec=Bot)
    bot.send_message = AsyncMock()
    bot.send_location = AsyncMock()
    bot.edit_message_text = AsyncMock()
    bot.delete_message = AsyncMock()
    return bot
```

**Использование:**

```python
async def test_send_notification(mock_bot):
    await send_notification(mock_bot, chat_id=123, text="Hello")
    mock_bot.send_message.assert_called_once_with(
        chat_id=123,
        text="Hello"
    )
```

### mock_message

```python
@pytest.fixture
def mock_message():
    """Мок для aiogram Message"""
    message = AsyncMock(spec=Message)
    message.from_user = MagicMock()
    message.from_user.id = 764315256
    message.from_user.first_name = "Test"
    message.from_user.username = "testuser"
    message.chat = MagicMock()
    message.chat.id = 764315256
    message.chat.type = "private"
    message.text = ""
    message.answer = AsyncMock()
    message.answer_location = AsyncMock()
    message.reply = AsyncMock()
    return message
```

**Использование:**

```python
async def test_command_handler(mock_message, mock_fsm_context):
    mock_message.text = "/start"
    
    await handle_start(mock_message, mock_fsm_context)
    
    mock_message.answer.assert_called_once()
```

### mock_callback_query

```python
@pytest.fixture
def mock_callback_query():
    """Мок для aiogram CallbackQuery"""
    callback = AsyncMock(spec=CallbackQuery)
    callback.from_user = MagicMock()
    callback.from_user.id = 764315256
    callback.message = AsyncMock()
    callback.message.edit_text = AsyncMock()
    callback.message.delete = AsyncMock()
    callback.message.chat = MagicMock()
    callback.message.chat.id = 764315256
    callback.data = ""
    callback.answer = AsyncMock()
    return callback
```

**Использование:**

```python
async def test_callback_handler(mock_callback_query, mock_fsm_context):
    mock_callback_query.data = "confirm_action"
    
    await handle_callback(mock_callback_query, mock_fsm_context)
    
    mock_callback_query.answer.assert_called_once()
    mock_callback_query.message.edit_text.assert_called()
```

### mock_fsm_context

```python
@pytest.fixture
def mock_fsm_context():
    """Мок для aiogram FSMContext с реальным хранилищем данных"""
    context = AsyncMock(spec=FSMContext)
    context._data = {}
    
    async def get_data():
        return context._data
    
    async def update_data(**kwargs):
        context._data.update(kwargs)
        return context._data
    
    async def set_data(data):
        context._data = data
    
    context.get_data = get_data
    context.update_data = update_data
    context.set_data = set_data
    context.clear = AsyncMock()
    context.set_state = AsyncMock()
    context.get_state = AsyncMock(return_value=None)
    
    return context
```

**Использование:**

```python
async def test_state_transition(mock_message, mock_fsm_context):
    mock_message.text = "Москва"
    
    await handle_address(mock_message, mock_fsm_context)
    
    # Проверяем что данные сохранены
    data = await mock_fsm_context.get_data()
    assert "address" in data
    
    # Проверяем переход состояния
    mock_fsm_context.set_state.assert_called_once()
```

## Config фикстуры

### mock_config

```python
@pytest.fixture
def mock_config():
    """Мок конфигурации"""
    return {
        'telegram_bot_token': 'test_token',
        'telegram_group_id': -123456789,
        'area_search_radius': 5,
        'market_yield_threshold': 10,
        'min_capitalization_percent': 10,
        'admin_user_ids': [764315256],
    }
```

### mock_feature_flags

```python
@pytest.fixture
def mock_feature_flags():
    """Мок feature flags"""
    flags = MagicMock()
    flags.parser_enabled = True
    flags.scheduler_enabled = True
    flags.gpt_enabled = True
    flags.local_mode = False
    flags.private_chat_mode = False
    flags.test_mode = True
    flags.get_all.return_value = {
        'parser_enabled': True,
        'scheduler_enabled': True,
        'gpt_enabled': True,
    }
    return flags
```

## Service фикстуры

### mock_geocoder

```python
@pytest.fixture
def mock_geocoder():
    """Мок геокодера"""
    geocoder = AsyncMock()
    
    result = MagicMock()
    result.success = True
    result.normalized_address = "Москва, ул. Тверская, д. 1"
    result.latitude = 55.7558
    result.longitude = 37.6173
    result.district = "ЦАО"
    result.city = "Москва"
    
    geocoder.return_value = result
    return geocoder
```

### mock_market_analyzer

```python
@pytest.fixture
def mock_market_analyzer():
    """Мок анализатора рынка"""
    analyzer = AsyncMock()
    
    result = MagicMock()
    result.success = True
    result.analogs_count = 10
    result.avg_price_per_sqm = 150000
    result.median_price_per_sqm = 145000
    result.min_price_per_sqm = 100000
    result.max_price_per_sqm = 200000
    result.analogs = []
    
    analyzer.return_value = result
    return analyzer
```

### mock_lot_evaluator

```python
@pytest.fixture
def mock_lot_evaluator():
    """Мок оценщика лотов"""
    evaluator = AsyncMock()
    
    result = MagicMock()
    result.success = True
    result.verdict = "RECOMMENDED"
    result.yield_percent = 12.5
    result.capitalization_percent = 8.0
    result.payback_years = 8.0
    result.explanation = "Лот рекомендован к покупке"
    
    evaluator.return_value = result
    return evaluator
```

## Data фикстуры

### sample_lot

```python
@pytest.fixture
def sample_lot():
    """Пример лота"""
    return {
        'id': 'test-lot-1',
        'address': 'Москва, Тверская, 1',
        'area': 150.0,
        'price': 15000000,
        'segment': 'Офис',
        'deal_type': 'Покупка',
        'notice_number': '123456789',
    }
```

### sample_offer

```python
@pytest.fixture
def sample_offer():
    """Пример предложения (аналог)"""
    return {
        'id': 'test-offer-1',
        'address': 'Москва, Пушкинская, 5',
        'area': 120.0,
        'price': 12000000,
        'price_per_sqm': 100000,
        'source': 'cian',
        'url': 'https://cian.ru/sale/commercial/123',
    }
```

## Environment фикстуры

### test_env

```python
@pytest.fixture
def test_env(monkeypatch):
    """Настройка тестового окружения"""
    monkeypatch.setenv('TELEGRAM_BOT_TOKEN', 'test_token')
    monkeypatch.setenv('YANDEX_GEOCODER_API_KEY', 'test_key')
    monkeypatch.setenv('TEST_MODE', 'true')
    monkeypatch.setenv('PRIVATE_CHAT_MODE', 'true')
```

### test_db

```python
@pytest.fixture
def test_db(tmp_path):
    """Тестовая SQLite база данных"""
    db_path = tmp_path / "test_dedup.db"
    
    # Создаём схему
    import sqlite3
    conn = sqlite3.connect(str(db_path))
    conn.execute('''
        CREATE TABLE lots (
            id TEXT PRIMARY KEY,
            address TEXT,
            area REAL,
            price REAL
        )
    ''')
    conn.commit()
    conn.close()
    
    yield str(db_path)
    
    # Cleanup
    if db_path.exists():
        db_path.unlink()
```

## Использование в тестах

```python
import pytest

class TestMarketAnalysis:
    @pytest.mark.asyncio
    async def test_full_flow(
        self,
        mock_message,
        mock_callback_query,
        mock_fsm_context,
        mock_geocoder,
        mock_market_analyzer,
        sample_lot
    ):
        """Полный flow анализа рынка"""
        # 1. Команда /market
        mock_message.text = "/market"
        await cmd_market(mock_message, mock_fsm_context)
        
        # 2. Ввод адреса
        mock_message.text = sample_lot['address']
        with patch('bot.handlers.market_analysis.geocode_address', mock_geocoder):
            await handle_address(mock_message, mock_fsm_context)
        
        # 3. Подтверждение
        mock_callback_query.data = "address_confirm"
        await handle_confirm(mock_callback_query, mock_fsm_context)
        
        # ... и так далее
```
