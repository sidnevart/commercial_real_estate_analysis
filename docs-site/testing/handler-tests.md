# Handler тесты

Подробное руководство по тестированию FSM-хэндлеров бота.

## Обзор

Handler тесты проверяют логику FSM-переходов и обработки пользовательского ввода.

## Фикстуры

Все фикстуры определены в `tests/conftest.py`:

### mock_message

```python
@pytest.fixture
def mock_message():
    """Мок для aiogram Message"""
    message = AsyncMock(spec=Message)
    message.from_user = MagicMock()
    message.from_user.id = 764315256
    message.from_user.first_name = "Test"
    message.chat = MagicMock()
    message.chat.id = 764315256
    message.chat.type = "private"
    message.text = ""
    message.answer = AsyncMock()
    message.answer_location = AsyncMock()
    return message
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
    callback.data = ""
    callback.answer = AsyncMock()
    return callback
```

### mock_fsm_context

```python
@pytest.fixture
def mock_fsm_context():
    """Мок для aiogram FSMContext"""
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
    
    return context
```

## Паттерны тестирования

### 1. Тест команды

```python
class TestMarketCommand:
    @pytest.mark.asyncio
    async def test_market_start_command(self, mock_message, mock_fsm_context):
        """Команда /market должна установить состояние"""
        mock_message.text = "/market"
        
        await cmd_market(mock_message, mock_fsm_context)
        
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
        mock_message.answer.assert_called_once()
        
        # Проверяем текст ответа
        call_args = mock_message.answer.call_args
        assert "адрес" in call_args[0][0].lower()
```

### 2. Тест валидации ввода

```python
class TestAreaInput:
    @pytest.mark.asyncio
    async def test_valid_area(self, mock_message, mock_fsm_context):
        """Корректная площадь"""
        mock_message.text = "150"
        
        await handle_area_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_invalid_area(self, mock_message, mock_fsm_context):
        """Некорректная площадь"""
        mock_message.text = "abc"
        
        await handle_area_input(mock_message, mock_fsm_context)
        
        mock_message.answer.assert_called_once()
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_zero_area(self, mock_message, mock_fsm_context):
        """Нулевая площадь"""
        mock_message.text = "0"
        
        await handle_area_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.set_state.assert_not_called()
```

### 3. Тест callback

```python
class TestSegmentSelection:
    @pytest.mark.asyncio
    async def test_select_office_segment(self, mock_callback_query, mock_fsm_context):
        """Выбор сегмента Офис"""
        mock_callback_query.data = "seg_office"
        
        await handle_segment_selection(mock_callback_query, mock_fsm_context)
        
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
        
        call_args = mock_callback_query.message.edit_text.call_args
        assert "площадь" in call_args[0][0].lower()
```

### 4. Тест с моком внешнего сервиса

```python
class TestAddressInput:
    @pytest.mark.asyncio
    async def test_address_geocoding_success(self, mock_message, mock_fsm_context):
        """Успешное геокодирование"""
        mock_message.text = "Москва, Тверская улица, 1"
        
        mock_geocode_result = MagicMock()
        mock_geocode_result.success = True
        mock_geocode_result.normalized_address = "Москва, ул. Тверская, д. 1"
        mock_geocode_result.latitude = 55.7558
        mock_geocode_result.longitude = 37.6173
        
        processing_msg = AsyncMock()
        processing_msg.delete = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        mock_message.answer_location = AsyncMock()
        
        with patch('bot.handlers.market_analysis.geocode_address', 
                   AsyncMock(return_value=mock_geocode_result)):
            await handle_address_input(mock_message, mock_fsm_context)
            
            mock_fsm_context.update_data.assert_called()
            mock_message.answer_location.assert_called_once()
```

### 5. Тест навигации назад

```python
class TestBackNavigation:
    @pytest.mark.asyncio
    async def test_back_to_area(self, mock_callback_query, mock_fsm_context):
        """Назад к вводу площади"""
        mock_callback_query.data = "back_area"
        
        await handle_back_to_area(mock_callback_query, mock_fsm_context)
        
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
```

### 6. Тест авторизации (admin)

```python
class TestAdminAuthorization:
    @pytest.mark.asyncio
    async def test_admin_command_unauthorized(self, mock_message, mock_fsm_context):
        """Команда /admin для неавторизованного пользователя"""
        mock_message.text = "/admin"
        mock_message.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            await cmd_admin(mock_message, mock_fsm_context)
            
            mock_message.answer.assert_called_once()
            call_args = mock_message.answer.call_args
            assert "нет доступа" in call_args[0][0].lower()
```

## Покрытие тестами

### Market Analysis (98%)

| Тест-класс | Тестов | Покрытие |
|------------|--------|----------|
| TestMarketCommand | 2 | Команда /market |
| TestCancelCommand | 1 | Отмена |
| TestAddressInput | 3 | Ввод адреса |
| TestAddressConfirmation | 2 | Подтверждение |
| TestSegmentSelection | 3 | Выбор сегмента |
| TestAreaInput | 6 | Ввод площади |
| TestBackNavigation | 1 | Назад |
| TestDealTypeSelection | 2 | Тип сделки |
| TestCancelCallback | 1 | Отмена callback |
| TestNewAnalysis | 1 | Новый анализ |
| TestFormatResult | 3 | Форматирование |

### Lot Evaluation (75%)

| Тест-класс | Тестов | Покрытие |
|------------|--------|----------|
| TestEvaluateCommand | 2 | Команда /evaluate |
| TestCancelCommand | 1 | Отмена |
| TestAddressInput | 4 | Ввод адреса |
| TestAddressConfirmation | 2 | Подтверждение |
| TestSegmentSelection | 2 | Сегменты |
| TestAreaInput | 5 | Площадь |
| TestPriceInput | 6 | Цена |
| TestBackNavigation | 3 | Назад |
| TestDealTypeSelection | 2 | Тип сделки |
| TestComparisonMode | 2 | База сравнения |
| TestKPISelection | 2 | KPI |
| TestCustomKPIInput | 6 | Кастом KPI |
| TestFullFlow | 1 | Полный flow |

### Admin (85%)

| Тест-класс | Тестов | Покрытие |
|------------|--------|----------|
| TestAdminAuthorization | 6 | Авторизация |
| TestAdminCommand | 2 | Команда /admin |
| TestAdminClose | 1 | Закрытие |
| TestBackToMain | 1 | Назад |
| TestAdminStats | 2 | Статистика |
| TestAdminSettings | 1 | Настройки |
| TestEditRadius | 4 | Радиус |
| TestEditYield | 2 | Доходность |
| TestEditCapitalization | 2 | Капитализация |
| TestParserManagement | 3 | Парсер |
| TestFeatureFlagsReload | 1 | Флаги |
| TestKeyboards | 4 | Клавиатуры |
| TestSecurityChecks | 3 | Безопасность |
