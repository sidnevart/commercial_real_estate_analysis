# Моки и стабы

Руководство по использованию моков в тестах.

## Обзор

Моки заменяют реальные зависимости на контролируемые заглушки:
- **Mock** — отслеживает вызовы и возвращает заданные значения
- **Stub** — возвращает фиксированные данные
- **Spy** — обёртка вокруг реального объекта

## unittest.mock

### Базовое использование

```python
from unittest.mock import Mock, AsyncMock, patch, MagicMock

# Простой mock
mock = Mock()
mock.some_method.return_value = "result"
assert mock.some_method() == "result"

# Async mock
async_mock = AsyncMock()
async_mock.return_value = "async result"
result = await async_mock()
```

### patch decorator

```python
from unittest.mock import patch

@patch('core.geocoder.geocode_address')
async def test_with_mock(mock_geocode):
    mock_geocode.return_value = GeocodingResult(success=True)
    
    result = await some_function_that_uses_geocoder()
    
    mock_geocode.assert_called_once()
```

### patch context manager

```python
async def test_with_context():
    with patch('core.geocoder.geocode_address') as mock:
        mock.return_value = GeocodingResult(success=True)
        
        result = await process_address("Test")
        
        assert mock.called
```

## Моки для aiogram

### Mock Message

```python
from unittest.mock import AsyncMock, MagicMock
from aiogram.types import Message, User, Chat

def create_mock_message(
    text: str = "test",
    user_id: int = 123,
    chat_id: int = 456
) -> MagicMock:
    """Создание мок-сообщения"""
    message = MagicMock(spec=Message)
    message.text = text
    message.from_user = MagicMock(spec=User)
    message.from_user.id = user_id
    message.from_user.username = "test_user"
    message.chat = MagicMock(spec=Chat)
    message.chat.id = chat_id
    message.chat.type = "private"
    message.answer = AsyncMock()
    message.reply = AsyncMock()
    return message
```

### Mock CallbackQuery

```python
def create_mock_callback(
    data: str = "test",
    user_id: int = 123
) -> MagicMock:
    """Создание мок-callback"""
    callback = MagicMock(spec=CallbackQuery)
    callback.data = data
    callback.from_user = MagicMock(spec=User)
    callback.from_user.id = user_id
    callback.message = create_mock_message()
    callback.answer = AsyncMock()
    return callback
```

### Mock FSMContext

```python
def create_mock_state() -> MagicMock:
    """Создание мок-состояния FSM"""
    state = MagicMock(spec=FSMContext)
    state.get_data = AsyncMock(return_value={})
    state.update_data = AsyncMock()
    state.set_state = AsyncMock()
    state.clear = AsyncMock()
    return state
```

## Фикстуры проекта

### conftest.py

```python
# tests/conftest.py
import pytest
from unittest.mock import AsyncMock, MagicMock, patch

@pytest.fixture
def mock_message():
    """Мок Telegram сообщения"""
    return create_mock_message()

@pytest.fixture
def mock_callback():
    """Мок callback query"""
    return create_mock_callback()

@pytest.fixture
def mock_state():
    """Мок FSM state"""
    return create_mock_state()

@pytest.fixture
def mock_geocoder():
    """Мок геокодера"""
    with patch('core.geocoder.geocode_address') as mock:
        mock.return_value = GeocodingResult(
            success=True,
            normalized_address="Москва, ул. Тверская, 12",
            latitude=55.7633,
            longitude=37.6094,
            district="Тверской"
        )
        yield mock

@pytest.fixture
def mock_market_analyzer():
    """Мок анализатора рынка"""
    with patch('core.market_analyzer.MarketAnalyzer.analyze') as mock:
        mock.return_value = MarketAnalysisResult(
            success=True,
            analogs=[...],
            median_price_per_sqm=250000,
        )
        yield mock
```

## Примеры тестов

### Тест handler'а с моками

```python
@pytest.mark.asyncio
async def test_process_address_success(
    mock_message,
    mock_state,
    mock_geocoder
):
    """Успешная обработка адреса"""
    mock_message.text = "Москва, Тверская 12"
    
    await process_address(mock_message, mock_state)
    
    # Проверяем что геокодер был вызван
    mock_geocoder.assert_called_once_with("Москва, Тверская 12")
    
    # Проверяем что состояние обновлено
    mock_state.update_data.assert_called()
    mock_state.set_state.assert_called()
    
    # Проверяем ответ пользователю
    mock_message.answer.assert_called()
    call_args = mock_message.answer.call_args
    assert "Тверская" in call_args[0][0]
```

### Тест с несколькими моками

```python
@pytest.mark.asyncio
async def test_full_market_flow(
    mock_message,
    mock_callback,
    mock_state,
    mock_geocoder,
    mock_market_analyzer
):
    """Полный flow анализа рынка"""
    # 1. Ввод адреса
    mock_message.text = "Москва, Тверская 12"
    await process_address(mock_message, mock_state)
    
    # 2. Подтверждение
    mock_callback.data = "confirm_address"
    mock_state.get_data.return_value = {
        'address': "Москва, ул. Тверская, 12",
        'latitude': 55.7633,
        'longitude': 37.6094
    }
    await confirm_address(mock_callback, mock_state)
    
    # 3. Выбор сегмента
    mock_callback.data = "segment:office"
    await select_segment(mock_callback, mock_state)
    
    # Проверки
    assert mock_geocoder.called
    assert mock_state.set_state.call_count >= 2
```

### Тест ошибки

```python
@pytest.mark.asyncio
async def test_geocoding_error(mock_message, mock_state):
    """Тест ошибки геокодирования"""
    with patch('core.geocoder.geocode_address') as mock:
        mock.return_value = GeocodingResult(
            success=False,
            error_message="Адрес не найден"
        )
        
        mock_message.text = "несуществующий адрес"
        await process_address(mock_message, mock_state)
        
        # Проверяем сообщение об ошибке
        call_args = mock_message.answer.call_args[0][0]
        assert "не найден" in call_args.lower()
        
        # Состояние не изменилось
        mock_state.update_data.assert_not_called()
```

## Мок внешних сервисов

### Google Sheets

```python
@pytest.fixture
def mock_google_sheets():
    """Мок Google Sheets API"""
    with patch('parser.google_sheets.GoogleSheetsClient') as MockClient:
        instance = MockClient.return_value
        instance.get_offers = AsyncMock(return_value=[
            Offer(id="1", price_per_sqm=250000, area=100),
            Offer(id="2", price_per_sqm=280000, area=120),
        ])
        yield instance
```

### Yandex Geocoder API

```python
@pytest.fixture
def mock_yandex_api():
    """Мок HTTP запроса к Yandex"""
    with patch('aiohttp.ClientSession.get') as mock:
        mock.return_value.__aenter__.return_value.status = 200
        mock.return_value.__aenter__.return_value.json = AsyncMock(
            return_value={
                'response': {
                    'GeoObjectCollection': {
                        'featureMember': [{
                            'GeoObject': {
                                'Point': {'pos': '37.6094 55.7633'},
                                'metaDataProperty': {
                                    'GeocoderMetaData': {
                                        'text': 'Москва, Тверская 12'
                                    }
                                }
                            }
                        }]
                    }
                }
            }
        )
        yield mock
```

## Side Effects

### Разные значения при последовательных вызовах

```python
mock.return_value = None
mock.side_effect = [
    GeocodingResult(success=True),
    GeocodingResult(success=False),
    Exception("API error")
]

# Первый вызов
result1 = mock()  # success=True
# Второй вызов
result2 = mock()  # success=False
# Третий вызов
result3 = mock()  # raises Exception
```

### Кастомная логика

```python
def custom_geocode(address):
    if "Москва" in address:
        return GeocodingResult(success=True)
    return GeocodingResult(success=False)

mock.side_effect = custom_geocode
```

## Проверка вызовов

```python
# Был ли вызван
assert mock.called

# Сколько раз вызван
assert mock.call_count == 3

# С какими аргументами
mock.assert_called_with("expected_arg")
mock.assert_called_once_with("expected_arg")

# Список всех вызовов
print(mock.call_args_list)
# [call('arg1'), call('arg2')]
```

## Best Practices

1. **Минимум моков** — мокайте только внешние зависимости
2. **Явные return_value** — всегда задавайте ожидаемые значения
3. **Проверяйте вызовы** — убедитесь что моки использовались
4. **Изолируйте тесты** — каждый тест независим
5. **Используйте фикстуры** — переиспользуйте общие моки
