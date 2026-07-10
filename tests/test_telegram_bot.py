"""
Comprehensive tests for bot/telegram_bot.py
Tests RealEstateBot class: initialization, handlers, callbacks, and messaging
"""
import pytest
import asyncio
import json
from datetime import datetime, date, timedelta
from pathlib import Path
from unittest.mock import MagicMock, AsyncMock, patch, mock_open
import tempfile
import os
import sys

# Skip tests that require complex initialization 
# and focus on testing logic that can be isolated

class TestDailyCounterLogic:
    """Tests for daily counter logic without full bot initialization"""
    
    def test_counter_file_data_format(self):
        """Test the expected format of counter file data"""
        today = datetime.now().date()
        counter_data = {'counter': 15, 'date': today.isoformat()}
        
        # Verify data structure
        assert 'counter' in counter_data
        assert 'date' in counter_data
        assert counter_data['counter'] == 15
        assert datetime.fromisoformat(counter_data['date']).date() == today
    
    def test_counter_resets_on_date_change(self):
        """Test counter reset logic when date changes"""
        yesterday = (datetime.now() - timedelta(days=1)).date()
        today = datetime.now().date()
        
        # Simulate the reset logic
        saved_date = yesterday
        current_counter = 25
        
        if saved_date != today:
            current_counter = 0
        
        assert current_counter == 0
    
    def test_counter_persists_same_day(self):
        """Test counter persists on same day"""
        today = datetime.now().date()
        
        # Simulate same day logic
        saved_date = today
        current_counter = 10
        
        if saved_date == today:
            # Counter should remain
            pass
        else:
            current_counter = 0
        
        assert current_counter == 10
    
    def test_counter_data_serialization(self):
        """Test counter data serialization to JSON"""
        today = datetime.now().date()
        data = {
            'counter': 42,
            'date': today.isoformat()
        }
        
        json_str = json.dumps(data)
        loaded = json.loads(json_str)
        
        assert loaded['counter'] == 42
        assert datetime.fromisoformat(loaded['date']).date() == today


class TestMessageFormats:
    """Tests for message format constants used in bot"""
    
    def test_welcome_text_contains_key_elements(self):
        """Test that welcome text would contain key elements"""
        # Elements that should be in welcome text
        required_elements = [
            "Бот анализа коммерческой недвижимости",
            "анализ",
            "оценива"  # "оценивать" contains this
        ]
        
        welcome_text = (
            "🏢 *Бот анализа коммерческой недвижимости*\n\n"
            "Помогаю анализировать рынок коммерческой недвижимости "
            "и находить выгодные лоты на торгах.\n\n"
            "📊 *Что умеет бот:*\n"
            "• Анализировать цены в локации\n"
            "• Оценивать лоты по ID или ссылке\n"
        )
        
        for elem in required_elements:
            assert elem.lower() in welcome_text.lower()
    
    def test_help_text_contains_commands(self):
        """Test help text contains all expected commands"""
        help_text = (
            "🤖 *Справка по командам бота*\n\n"
            "*📊 Анализ и оценка (MVP):*\n"
            "• `/market` - анализ рынка по адресу\n"
            "• `/evaluate` - оценка лота по KPI\n\n"
            "*🔍 Поиск:*\n"
            "• `/analogs [адрес]` - быстрый поиск аналогов\n\n"
            "*⚙️ Прочее:*\n"
            "• `/start` - начать работу с ботом\n"
            "• `/download` - выгрузить данные\n"
            "• `/admin` - панель администратора\n"
            "• `/help` - эта справка\n"
        )
        
        commands = ['/market', '/evaluate', '/analogs', '/start', '/download', '/admin', '/help']
        for cmd in commands:
            assert cmd in help_text
    
    def test_error_message_format(self):
        """Test error message format"""
        uuid = "test-uuid-123456"
        username = "test_user"
        
        error_text = (
            f"❌ **Лот не найден** (запрос от {username})\n\n"
            f"UUID: `{uuid[:8]}...`\n\n"
            "Возможно, данные еще не синхронизированы с таблицей."
        )
        
        assert username in error_text
        assert uuid[:8] in error_text
        assert "не найден" in error_text


class TestCallbackDataParsing:
    """Tests for callback data parsing logic"""
    
    def test_parse_analogs_callback(self):
        """Test parsing analogs callback data"""
        data = "analogs_uuid-123-456"
        
        if data.startswith("analogs_"):
            lot_uuid = data.replace("analogs_", "")
        else:
            lot_uuid = None
        
        assert lot_uuid == "uuid-123-456"
    
    def test_parse_back_to_lot_callback(self):
        """Test parsing back_to_lot callback data"""
        data = "back_to_lot_abc-def-789"
        
        if data.startswith("back_to_lot_"):
            lot_uuid = data.replace("back_to_lot_", "")
        else:
            lot_uuid = None
        
        assert lot_uuid == "abc-def-789"
    
    def test_parse_usage_callback(self):
        """Test parsing usage callback data"""
        data = "usage_lot-id-999"
        
        if data.startswith("usage_"):
            lot_uuid = data.replace("usage_", "")
        else:
            lot_uuid = None
        
        assert lot_uuid == "lot-id-999"
    
    def test_parse_start_callback(self):
        """Test parsing start callback data"""
        data = "start_market"
        
        action = data.replace("start_", "")
        
        assert action == "market"
    
    def test_parse_start_callback_evaluate(self):
        """Test parsing start_evaluate callback"""
        data = "start_evaluate"
        
        action = data.replace("start_", "")
        
        assert action == "evaluate"


class TestChatTypeDetection:
    """Tests for chat type detection logic"""
    
    def test_private_chat_detection(self):
        """Test detecting private chat"""
        chat_type = "private"
        
        is_private = chat_type == "private"
        is_group = chat_type in ["group", "supergroup"]
        
        assert is_private == True
        assert is_group == False
    
    def test_group_chat_detection(self):
        """Test detecting group chat"""
        chat_type = "group"
        
        is_group = chat_type in ["group", "supergroup"]
        
        assert is_group == True
    
    def test_supergroup_detection(self):
        """Test detecting supergroup"""
        chat_type = "supergroup"
        
        is_group = chat_type in ["group", "supergroup"]
        
        assert is_group == True


class TestCommandParsing:
    """Tests for command argument parsing"""
    
    def test_parse_analogs_command_no_address(self):
        """Test parsing /analogs command without address"""
        text = "/analogs"
        
        command_parts = text.split(' ', 1)
        has_address = len(command_parts) >= 2
        
        assert has_address == False
    
    def test_parse_analogs_command_with_address(self):
        """Test parsing /analogs command with address"""
        text = "/analogs Москва, Тверская, 1"
        
        command_parts = text.split(' ', 1)
        has_address = len(command_parts) >= 2
        
        if has_address:
            address = command_parts[1].strip()
        else:
            address = None
        
        assert has_address == True
        assert address == "Москва, Тверская, 1"
    
    def test_parse_command_with_multiple_spaces(self):
        """Test parsing command with multiple spaces"""
        text = "/analogs   Москва,   Тверская,   1  "
        
        command_parts = text.split(' ', 1)
        if len(command_parts) >= 2:
            address = command_parts[1].strip()
        else:
            address = None
        
        assert address == "Москва,   Тверская,   1"


class TestRateLimitingLogic:
    """Tests for rate limiting configuration"""
    
    def test_semaphore_value_from_config(self):
        """Test semaphore value calculation"""
        config_value = 15
        
        semaphore = asyncio.Semaphore(config_value)
        
        assert semaphore._value == 15
    
    def test_default_rate_limit_delay(self):
        """Test default rate limit delay"""
        config = {'bot_rate_limit_delay': 0.1}
        
        delay = config.get('bot_rate_limit_delay', 0.1)
        
        assert delay == 0.1
    
    def test_default_max_concurrent(self):
        """Test default max concurrent requests"""
        config = {}
        
        max_concurrent = config.get('bot_max_concurrent_requests', 10)
        
        assert max_concurrent == 10


class TestStatisticsTracking:
    """Tests for statistics tracking logic"""
    
    def test_request_counter_increment(self):
        """Test request counter increments"""
        request_count = 0
        
        # Simulate callback handling
        request_count += 1
        
        assert request_count == 1
    
    def test_active_requests_tracking(self):
        """Test active requests tracking"""
        active_requests = 0
        max_concurrent = 0
        
        # Simulate request start
        active_requests += 1
        max_concurrent = max(max_concurrent, active_requests)
        
        assert active_requests == 1
        assert max_concurrent == 1
        
        # Simulate request end
        active_requests -= 1
        
        assert active_requests == 0
        assert max_concurrent == 1  # max should remain
    
    def test_stats_logging_interval(self):
        """Test stats logging on every 10th request"""
        request_count = 10
        
        should_log = request_count % 10 == 0
        
        assert should_log == True
    
    def test_stats_no_log_on_other_counts(self):
        """Test no logging on non-10th requests"""
        request_count = 7
        
        should_log = request_count % 10 == 0
        
        assert should_log == False


class TestKeyboardBuilder:
    """Tests for keyboard building logic"""
    
    def test_lot_uuid_in_callback_data(self):
        """Test that lot UUID is included in callback data"""
        lot_uuid = "abc-123-def"
        
        analogs_callback = f"analogs_{lot_uuid}"
        usage_callback = f"usage_{lot_uuid}"
        back_callback = f"back_to_lot_{lot_uuid}"
        
        assert lot_uuid in analogs_callback
        assert lot_uuid in usage_callback
        assert lot_uuid in back_callback
    
    def test_callback_data_prefixes(self):
        """Test callback data prefixes"""
        prefixes = ['analogs_', 'usage_', 'back_to_lot_', 'start_']
        
        for prefix in prefixes:
            callback = f"{prefix}test"
            assert callback.startswith(prefix)


class TestChatModeLogic:
    """Tests for private chat mode logic"""
    
    def test_private_mode_target_chat(self):
        """Test target chat selection in private mode"""
        private_chat_mode = True
        private_chat_id = 123456
        group_id = -100999
        
        if private_chat_mode and private_chat_id:
            target = private_chat_id
        else:
            target = group_id
        
        assert target == 123456
    
    def test_group_mode_target_chat(self):
        """Test target chat selection in group mode"""
        private_chat_mode = False
        private_chat_id = None
        group_id = -100999
        
        if private_chat_mode and private_chat_id:
            target = private_chat_id
        else:
            target = group_id
        
        assert target == -100999
    
    def test_no_chat_configured(self):
        """Test behavior when no chat is configured"""
        private_chat_mode = True
        private_chat_id = None
        group_id = None
        
        if private_chat_mode and private_chat_id:
            target = private_chat_id
        else:
            target = group_id
        
        assert target is None


# ================== Integration Tests with Mocks ==================

class TestRealEstateBotInit:
    """Tests for RealEstateBot initialization"""
    
    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100123})
    def test_bot_initialization(self, mock_flags, mock_dispatcher, mock_bot):
        """Test bot initializes with correct token"""
        mock_flags.private_chat_mode = False
        mock_dispatcher_instance = MagicMock()
        mock_dispatcher.return_value = mock_dispatcher_instance
        
        from bot.telegram_bot import RealEstateBot
        bot = RealEstateBot("test_token_12345")
        
        mock_bot.assert_called_once()
        assert bot.daily_lot_counter >= 0
        assert bot.group_id == -100123

    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100123})
    def test_bot_uses_configured_telegram_proxy_session(
        self, mock_flags, mock_dispatcher, mock_bot, monkeypatch
    ):
        from aiogram.client.session.aiohttp import AiohttpSession

        mock_flags.private_chat_mode = False
        monkeypatch.setenv("TG_PROXY", "socks5://127.0.0.1:1080")

        from bot.telegram_bot import RealEstateBot
        RealEstateBot("test_token_12345")

        session = mock_bot.call_args.kwargs["session"]
        assert isinstance(session, AiohttpSession)
    
    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100123})
    def test_bot_private_chat_mode(self, mock_flags, mock_dispatcher, mock_bot):
        """Test bot initializes in private chat mode"""
        mock_flags.private_chat_mode = True
        mock_dispatcher_instance = MagicMock()
        mock_dispatcher.return_value = mock_dispatcher_instance
        
        from bot.telegram_bot import RealEstateBot
        bot = RealEstateBot("test_token")
        
        assert bot._private_chat_mode == True
        assert bot._private_chat_id is None


class TestBotDailyCounter:
    """Tests for daily counter methods"""
    
    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100})
    def test_save_daily_counter(self, mock_flags, mock_dispatcher, mock_bot):
        """Test saving daily counter to file"""
        mock_flags.private_chat_mode = False
        
        from bot.telegram_bot import RealEstateBot
        bot = RealEstateBot("token")
        bot.daily_lot_counter = 25
        bot.current_date = datetime.now().date()
        
        # Create temp file for counter
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            bot.counter_file = Path(f.name)
        
        try:
            bot._save_daily_counter()
            
            with open(bot.counter_file, 'r') as f:
                data = json.load(f)
            
            assert data['counter'] == 25
            assert 'date' in data
        finally:
            if bot.counter_file.exists():
                bot.counter_file.unlink()
    
    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100})
    def test_reset_daily_counter_if_needed_same_day(self, mock_flags, mock_dispatcher, mock_bot):
        """Test counter doesn't reset on same day"""
        mock_flags.private_chat_mode = False
        
        from bot.telegram_bot import RealEstateBot
        bot = RealEstateBot("token")
        bot.daily_lot_counter = 15
        bot.current_date = datetime.now().date()
        
        bot._reset_daily_counter_if_needed()
        
        assert bot.daily_lot_counter == 15
    
    @patch('bot.telegram_bot.Bot')
    @patch('bot.telegram_bot.Dispatcher')
    @patch('bot.telegram_bot.feature_flags')
    @patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100})
    def test_reset_daily_counter_if_needed_new_day(self, mock_flags, mock_dispatcher, mock_bot):
        """Test counter resets on new day"""
        mock_flags.private_chat_mode = False
        
        from bot.telegram_bot import RealEstateBot
        bot = RealEstateBot("token")
        bot.daily_lot_counter = 15
        bot.current_date = (datetime.now() - timedelta(days=1)).date()
        
        # Use temp file
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            bot.counter_file = Path(f.name)
        
        try:
            bot._reset_daily_counter_if_needed()
            assert bot.daily_lot_counter == 0
        finally:
            if bot.counter_file.exists():
                bot.counter_file.unlink()


class TestBotCommandHandlers:
    """Tests for command handlers"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_start_command_private_chat(self, mock_bot_instance):
        """Test /start command in private chat"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.chat.type = "private"
        message.chat.id = 12345
        message.answer = AsyncMock()
        
        await bot.start_command(message)
        
        message.answer.assert_called_once()
        call_args = message.answer.call_args
        assert "Бот анализа коммерческой недвижимости" in call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_start_command_group_chat(self, mock_bot_instance):
        """Test /start command in group chat"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.chat.type = "supergroup"
        message.chat.id = -100555
        message.answer = AsyncMock()
        
        await bot.start_command(message)
        
        message.answer.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_subscribe_command_group(self, mock_bot_instance):
        """Test /subscribe in group — adds chat_id to subscribers"""
        bot = mock_bot_instance

        message = AsyncMock()
        message.chat.type = "supergroup"
        message.chat.id = -100555
        message.answer = AsyncMock()

        with patch("bot.subscribers.add_subscriber", return_value=True) as mock_add:
            await bot.subscribe_command(message)

        mock_add.assert_called_once_with(-100555)
        message.answer.assert_called_once()
        assert "подписаны" in message.answer.call_args[0][0].lower()

    @pytest.mark.asyncio
    async def test_subscribe_command_private(self, mock_bot_instance):
        """Test /subscribe in private chat — adds chat_id to subscribers"""
        bot = mock_bot_instance

        message = AsyncMock()
        message.chat.type = "private"
        message.chat.id = 12345
        message.answer = AsyncMock()

        with patch("bot.subscribers.add_subscriber", return_value=True) as mock_add:
            await bot.subscribe_command(message)

        mock_add.assert_called_once_with(12345)
        message.answer.assert_called_once()
        assert "подписаны" in message.answer.call_args[0][0].lower()

    @pytest.mark.asyncio
    async def test_unsubscribe_command_group(self, mock_bot_instance):
        """Test /unsubscribe in group — removes chat_id from subscribers"""
        bot = mock_bot_instance

        message = AsyncMock()
        message.chat.type = "group"
        message.chat.id = -100555
        message.answer = AsyncMock()

        with patch("bot.subscribers.remove_subscriber", return_value=True) as mock_rm:
            await bot.unsubscribe_command(message)

        mock_rm.assert_called_once_with(-100555)
        message.answer.assert_called_once()
        assert "отписаны" in message.answer.call_args[0][0].lower()

    @pytest.mark.asyncio
    async def test_unsubscribe_command_private(self, mock_bot_instance):
        """Test /unsubscribe in private chat — removes chat_id from subscribers"""
        bot = mock_bot_instance

        message = AsyncMock()
        message.chat.type = "private"
        message.chat.id = 12345
        message.answer = AsyncMock()

        with patch("bot.subscribers.remove_subscriber", return_value=True) as mock_rm:
            await bot.unsubscribe_command(message)

        mock_rm.assert_called_once_with(12345)
        message.answer.assert_called_once()
        assert "отписаны" in message.answer.call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_help_command(self, mock_bot_instance):
        """Test /help command"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.answer = AsyncMock()
        
        await bot.help_command(message)
        
        message.answer.assert_called_once()
        help_text = message.answer.call_args[0][0]
        assert "/market" in help_text
        assert "/evaluate" in help_text
        assert "/admin" in help_text
    
    @pytest.mark.asyncio
    async def test_analogs_command_no_address(self, mock_bot_instance):
        """Test /analogs without address"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.text = "/analogs"
        message.answer = AsyncMock()
        
        await bot.analogs_command(message)
        
        message.answer.assert_called_once()
        assert "Укажите адрес" in message.answer.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_analogs_command_with_address(self, mock_bot_instance):
        """Test /analogs with address"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.text = "/analogs Москва, Тверская, 1"
        message.from_user.username = "test_user"
        message.from_user.first_name = "Test"
        message.answer = AsyncMock(return_value=AsyncMock())
        
        with patch('bot.analog_search.AnalogSearchService.find_analogs_for_address', new_callable=AsyncMock) as mock_search:
            mock_search.return_value = []
            
            await bot.analogs_command(message)
            
            message.answer.assert_called_once()


class TestBotCallbackHandlers:
    """Tests for callback query handlers"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_handle_start_callback_market(self, mock_bot_instance):
        """Test start_market callback"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.data = "start_market"
        callback.message.answer = AsyncMock()
        callback.answer = AsyncMock()
        
        await bot.handle_start_callback(callback)
        
        callback.message.answer.assert_called_once()
        assert "Анализ рынка" in callback.message.answer.call_args[0][0]
        callback.answer.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_start_callback_evaluate(self, mock_bot_instance):
        """Test start_evaluate callback"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.data = "start_evaluate"
        callback.message.answer = AsyncMock()
        callback.answer = AsyncMock()
        
        await bot.handle_start_callback(callback)
        
        callback.message.answer.assert_called_once()
        assert "Оценка лота" in callback.message.answer.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_handle_start_callback_help(self, mock_bot_instance):
        """Test start_help callback"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.data = "start_help"
        callback.message = AsyncMock()
        callback.message.answer = AsyncMock()
        callback.answer = AsyncMock()
        
        await bot.handle_start_callback(callback)
        
        callback.message.answer.assert_called_once()
        callback.answer.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_start_callback_admin(self, mock_bot_instance):
        """Test start_admin callback"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.data = "start_admin"
        callback.message.answer = AsyncMock()
        callback.answer = AsyncMock()
        
        await bot.handle_start_callback(callback)
        
        callback.message.answer.assert_called_once()
        assert "администратора" in callback.message.answer.call_args[0][0]


class TestBotMessaging:
    """Tests for bot messaging methods"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot') as mock_bot, \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_notify_new_lots_empty_list(self, mock_bot_instance):
        """Test notify with empty lot list"""
        bot = mock_bot_instance
        
        # Should do nothing with empty list
        await bot.notify_new_lots([])
        
        # No assertions needed - just verify no exception
    
    @pytest.mark.asyncio
    async def test_should_notify_about_lot(self, mock_bot_instance):
        """Test _should_notify_about_lot always returns True"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        
        result = bot._should_notify_about_lot(mock_lot)
        
        assert result == True
    
    @pytest.mark.asyncio
    async def test_send_daily_summary_no_group(self, mock_bot_instance):
        """Test send_daily_summary with no group configured"""
        bot = mock_bot_instance
        bot.group_id = None
        
        # Should do nothing
        await bot.send_daily_summary(10, 5)
        
        # No exception means success


class TestBotLifecycle:
    """Tests for bot lifecycle methods"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_stop(self, mock_bot_instance):
        """Test stop method closes bot session"""
        bot = mock_bot_instance
        bot.bot.session.close = AsyncMock()
        
        await bot.stop()
        
        bot.bot.session.close.assert_called_once()


class TestAnalyzeUsageCallback:
    """Tests for usage analysis with GPT"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_analyze_lot_usage_success(self, mock_bot_instance):
        """Test successful GPT analysis"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test Office"
        mock_lot.address = "Moscow, Test St, 1"
        mock_lot.area = 100.0
        mock_lot.property_category = "office"
        mock_lot.price = 1000000.0
        
        with patch('core.gpt_tunnel_client.chat', new_callable=AsyncMock) as mock_chat:
            mock_chat.return_value = "Analysis result"
            
            result = await bot._analyze_lot_usage_with_gpt(mock_lot)
            
            assert result == "Analysis result"
            mock_chat.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_analyze_lot_usage_error(self, mock_bot_instance):
        """Test GPT analysis with error"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test"
        mock_lot.address = "Address"
        mock_lot.area = 50.0
        mock_lot.property_category = "retail"
        mock_lot.price = 500000.0
        
        with patch('core.gpt_tunnel_client.chat', new_callable=AsyncMock) as mock_chat:
            mock_chat.side_effect = Exception("GPT error")
            
            result = await bot._analyze_lot_usage_with_gpt(mock_lot)
            
            assert result == ""


class TestHandleCallback:
    """Tests for main callback handler"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_handle_callback_analogs(self, mock_bot_instance):
        """Test handle_callback routes analogs"""
        bot = mock_bot_instance
        bot._handle_analogs_callback = AsyncMock()
        
        callback = AsyncMock()
        callback.data = "analogs_test-uuid"
        callback.from_user.id = 123
        callback.from_user.username = "test"
        callback.from_user.first_name = "Test"
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        bot._handle_analogs_callback.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_callback_back_to_lot(self, mock_bot_instance):
        """Test handle_callback routes back_to_lot"""
        bot = mock_bot_instance
        bot._handle_back_to_lot_callback = AsyncMock()
        
        callback = AsyncMock()
        callback.data = "back_to_lot_test-uuid"
        callback.from_user.id = 123
        callback.from_user.username = "test"
        callback.from_user.first_name = "Test"
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        bot._handle_back_to_lot_callback.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_callback_usage(self, mock_bot_instance):
        """Test handle_callback routes usage"""
        bot = mock_bot_instance
        bot._handle_usage_callback = AsyncMock()
        
        callback = AsyncMock()
        callback.data = "usage_test-uuid"
        callback.from_user.id = 123
        callback.from_user.username = "test"
        callback.from_user.first_name = "Test"
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        bot._handle_usage_callback.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_callback_back_from_usage(self, mock_bot_instance):
        """Test handle_callback routes back_from_usage"""
        bot = mock_bot_instance
        bot._handle_back_from_usage_callback = AsyncMock()
        
        callback = AsyncMock()
        callback.data = "back_from_usage_test-uuid"
        callback.from_user.id = 123
        callback.from_user.username = "test"
        callback.from_user.first_name = "Test"
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        bot._handle_back_from_usage_callback.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_handle_callback_increments_stats(self, mock_bot_instance):
        """Test handle_callback increments request stats"""
        bot = mock_bot_instance
        bot._request_count = 0
        bot._active_requests = 0
        bot._handle_analogs_callback = AsyncMock()
        
        callback = AsyncMock()
        callback.data = "analogs_uuid"
        callback.from_user.id = 123
        callback.from_user.username = "user"
        callback.from_user.first_name = None
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        assert bot._request_count == 1
        assert bot._active_requests == 0  # Should be decremented after
    
    @pytest.mark.asyncio
    async def test_handle_callback_error_handling(self, mock_bot_instance):
        """Test handle_callback handles errors"""
        bot = mock_bot_instance
        bot._handle_analogs_callback = AsyncMock(side_effect=Exception("Test error"))
        
        callback = AsyncMock()
        callback.data = "analogs_uuid"
        callback.from_user.id = 123
        callback.from_user.username = "user"
        callback.from_user.first_name = "User"
        callback.answer = AsyncMock()
        callback.message.answer = AsyncMock()
        
        await bot.handle_callback(callback)
        
        callback.message.answer.assert_called_once()
        assert "Ошибка" in callback.message.answer.call_args[0][0]


class TestHandleAnalogsCallback:
    """Tests for _handle_analogs_callback"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_handle_analogs_lot_not_found(self, mock_bot_instance):
        """Test analogs callback when lot not found"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=None):
            await bot._handle_analogs_callback(callback, "analogs_test-uuid", "test_user")
        
        callback.message.edit_text.assert_called_once()
        assert "не найден" in callback.message.edit_text.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_handle_analogs_with_offers(self, mock_bot_instance):
        """Test analogs callback with found offers"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test Lot"
        mock_lot.address = "Test Address"
        mock_lot.area = 100.0
        mock_lot.auction_url = "https://torgi.gov.ru/test"
        mock_lot.source = None
        
        mock_offers = [MagicMock(), MagicMock()]
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch('bot.analog_search.AnalogSearchService.find_analogs_for_lot_uuid', new_callable=AsyncMock) as mock_search, \
             patch('bot.message_formatter.MessageFormatter.format_analogs_with_lot_info', return_value="Analogs text"):
            mock_search.return_value = mock_offers
            
            await bot._handle_analogs_callback(callback, "analogs_uuid", "user")
        
        assert callback.message.edit_text.call_count >= 1
    
    @pytest.mark.asyncio
    async def test_handle_analogs_no_offers(self, mock_bot_instance):
        """Test analogs callback with no offers found"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test Lot"
        mock_lot.address = "Test Address"
        mock_lot.area = 100.0
        mock_lot.auction_url = "https://torgi.gov.ru/test"
        mock_lot.source = None
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch('bot.analog_search.AnalogSearchService.find_analogs_for_lot_uuid', new_callable=AsyncMock) as mock_search:
            mock_search.return_value = []
            
            await bot._handle_analogs_callback(callback, "analogs_uuid", "user")
        
        assert callback.message.edit_text.call_count >= 1
    
    @pytest.mark.asyncio
    async def test_handle_analogs_exception(self, mock_bot_instance):
        """Test analogs callback with exception"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', side_effect=Exception("DB error")):
            await bot._handle_analogs_callback(callback, "analogs_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "Ошибка поиска аналогов" in callback.message.edit_text.call_args[0][0]


class TestHandleBackToLotCallback:
    """Tests for _handle_back_to_lot_callback"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_back_to_lot_not_found(self, mock_bot_instance):
        """Test back to lot when lot not found"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=None):
            await bot._handle_back_to_lot_callback(callback, "back_to_lot_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "не найден" in callback.message.edit_text.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_back_to_lot_success(self, mock_bot_instance):
        """Test successful back to lot"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.auction_url = "https://torgi.gov.ru/test"
        mock_lot.daily_lot_number = 5
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch('bot.message_formatter.MessageFormatter.format_lot_analysis', return_value="Lot text"):
            await bot._handle_back_to_lot_callback(callback, "back_to_lot_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_back_to_lot_exception(self, mock_bot_instance):
        """Test back to lot with exception"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', side_effect=Exception("Error")):
            await bot._handle_back_to_lot_callback(callback, "back_to_lot_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "Ошибка" in callback.message.edit_text.call_args[0][0]


class TestHandleUsageCallback:
    """Tests for _handle_usage_callback"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_usage_callback_lot_not_found(self, mock_bot_instance):
        """Test usage callback when lot not found"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=None):
            await bot._handle_usage_callback(callback, "usage_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "не найден" in callback.message.edit_text.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_usage_callback_success(self, mock_bot_instance):
        """Test successful usage callback"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test Lot"
        mock_lot.address = "Test Address"
        mock_lot.area = 100.0
        mock_lot.auction_url = "https://torgi.gov.ru"
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch.object(mock_bot_instance, '_analyze_lot_usage_with_gpt', new_callable=AsyncMock) as mock_gpt:
            mock_gpt.return_value = "GPT Analysis"
            
            await bot._handle_usage_callback(callback, "usage_uuid", "user")
        
        assert callback.message.edit_text.call_count >= 1
    
    @pytest.mark.asyncio
    async def test_usage_callback_gpt_failed(self, mock_bot_instance):
        """Test usage callback when GPT fails"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.name = "Test Lot"
        mock_lot.address = "Test Address"
        mock_lot.area = 100.0
        mock_lot.auction_url = "https://torgi.gov.ru"
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch.object(mock_bot_instance, '_analyze_lot_usage_with_gpt', new_callable=AsyncMock) as mock_gpt:
            mock_gpt.return_value = ""  # Empty result means failure
            
            await bot._handle_usage_callback(callback, "usage_uuid", "user")
        
        assert callback.message.edit_text.call_count >= 1
    
    @pytest.mark.asyncio
    async def test_usage_callback_exception(self, mock_bot_instance):
        """Test usage callback with exception"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', side_effect=Exception("Error")):
            await bot._handle_usage_callback(callback, "usage_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "Ошибка" in callback.message.edit_text.call_args[0][0]


class TestHandleBackFromUsageCallback:
    """Tests for _handle_back_from_usage_callback"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_back_from_usage_lot_not_found(self, mock_bot_instance):
        """Test back from usage when lot not found"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=None):
            await bot._handle_back_from_usage_callback(callback, "back_from_usage_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "не найден" in callback.message.edit_text.call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_back_from_usage_success(self, mock_bot_instance):
        """Test successful back from usage"""
        bot = mock_bot_instance
        
        mock_lot = MagicMock()
        mock_lot.auction_url = "https://torgi.gov.ru"
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', return_value=mock_lot), \
             patch('bot.message_formatter.MessageFormatter.format_lot_analysis', return_value="Lot text"):
            await bot._handle_back_from_usage_callback(callback, "back_from_usage_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_back_from_usage_exception(self, mock_bot_instance):
        """Test back from usage with exception"""
        bot = mock_bot_instance
        
        callback = AsyncMock()
        callback.message.edit_text = AsyncMock()
        
        with patch('parser.google_sheets.find_lot_by_uuid', side_effect=Exception("Error")):
            await bot._handle_back_from_usage_callback(callback, "back_from_usage_uuid", "user")
        
        callback.message.edit_text.assert_called_once()
        assert "Ошибка" in callback.message.edit_text.call_args[0][0]


class TestSendLotAnalysis:
    """Tests for send_lot_analysis method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_send_lot_analysis_to_group(self, mock_bot_instance):
        """Test send lot analysis to group"""
        bot = mock_bot_instance
        bot.group_id = -100
        bot.bot.send_message = AsyncMock()
        
        # Create temp file
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            bot.counter_file = Path(f.name)
        
        mock_lot = MagicMock()
        mock_lot.id = 1
        mock_lot.uuid = "test-uuid-123"
        mock_lot.name = "Test Lot"
        mock_lot.address = "Test Address"
        mock_lot.auction_url = "https://torgi.gov.ru"
        
        try:
            with patch('bot.message_formatter.MessageFormatter.format_lot_analysis', return_value="Message"):
                await bot.send_lot_analysis(mock_lot)
            
            bot.bot.send_message.assert_called_once()
            call_kwargs = bot.bot.send_message.call_args[1]
            assert call_kwargs['chat_id'] == -100
        finally:
            if bot.counter_file.exists():
                bot.counter_file.unlink()
    
    @pytest.mark.asyncio
    async def test_send_lot_analysis_no_chat_id(self, mock_bot_instance):
        """Test send lot analysis with no chat configured"""
        bot = mock_bot_instance
        bot.group_id = None
        bot.bot.send_message = AsyncMock()
        
        mock_lot = MagicMock()
        
        # Should not send anything as group_id is None
        await bot.send_lot_analysis(mock_lot)
        
        # Should not call send_message when no group configured
        bot.bot.send_message.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_send_lot_analysis_exception(self, mock_bot_instance):
        """Test send lot analysis with exception"""
        bot = mock_bot_instance
        bot.group_id = -100
        bot.bot.send_message = AsyncMock(side_effect=Exception("Send error"))
        
        # Create temp file
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            bot.counter_file = Path(f.name)
        
        mock_lot = MagicMock()
        mock_lot.uuid = "uuid"
        
        try:
            with patch('bot.message_formatter.MessageFormatter.format_lot_analysis', return_value="Msg"):
                # Should not raise
                await bot.send_lot_analysis(mock_lot)
        finally:
            if bot.counter_file.exists():
                bot.counter_file.unlink()
        # (depends on implementation - check warning logged)


class TestSendDailySummary:
    """Tests for send_daily_summary method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_send_daily_summary_success(self, mock_bot_instance):
        """Test successful daily summary"""
        bot = mock_bot_instance
        bot.bot.send_message = AsyncMock()
        
        with patch('bot.message_formatter.MessageFormatter.format_subscription_stats', return_value="Summary"):
            await bot.send_daily_summary(10, 5)
        
        bot.bot.send_message.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_send_daily_summary_exception(self, mock_bot_instance):
        """Test daily summary with exception"""
        bot = mock_bot_instance
        bot.bot.send_message = AsyncMock(side_effect=Exception("Send error"))
        
        with patch('bot.message_formatter.MessageFormatter.format_subscription_stats', return_value="Summary"):
            # Should not raise exception
            await bot.send_daily_summary(10, 5)


class TestDownloadCommand:
    """Tests for download_command method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_download_command_success(self, mock_bot_instance):
        """Test successful download command"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.answer_document = AsyncMock()
        
        with tempfile.NamedTemporaryFile(suffix='.csv', delete=False) as csv_file, \
             tempfile.NamedTemporaryFile(suffix='.xlsx', delete=False) as xlsx_file:
            
            with patch('bot.telegram_bot.export_lots_to_csv', return_value=csv_file.name), \
                 patch('bot.telegram_bot.export_lots_to_xlsx', return_value=xlsx_file.name), \
                 patch('bot.telegram_bot.export_sale_to_csv', return_value=csv_file.name), \
                 patch('bot.telegram_bot.export_sale_to_xlsx', return_value=xlsx_file.name), \
                 patch('bot.telegram_bot.export_rent_to_csv', return_value=csv_file.name), \
                 patch('bot.telegram_bot.export_rent_to_xlsx', return_value=xlsx_file.name):
                
                await bot.download_command(message)
            
            assert message.answer_document.call_count == 6
            
            # Cleanup
            Path(csv_file.name).unlink(missing_ok=True)
            Path(xlsx_file.name).unlink(missing_ok=True)
    
    @pytest.mark.asyncio
    async def test_download_command_error(self, mock_bot_instance):
        """Test download command with error"""
        bot = mock_bot_instance
        
        message = AsyncMock()
        message.answer = AsyncMock()
        
        with patch('bot.telegram_bot.export_lots_to_csv', side_effect=Exception("Export error")):
            await bot.download_command(message)
        
        message.answer.assert_called_once()
        assert "Ошибка" in message.answer.call_args[0][0]


class TestNotifyNewLots:
    """Tests for notify_new_lots method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_notify_new_lots_with_lots(self, mock_bot_instance):
        """Test notify with multiple lots"""
        bot = mock_bot_instance
        bot.send_lot_analysis = AsyncMock()
        bot._should_notify_about_lot = MagicMock(return_value=True)
        
        lots = [MagicMock(), MagicMock()]
        
        await bot.notify_new_lots(lots)
        
        assert bot.send_lot_analysis.call_count == 2
    
    @pytest.mark.asyncio
    async def test_notify_new_lots_filtered(self, mock_bot_instance):
        """Test notify with filtered lots"""
        bot = mock_bot_instance
        bot.send_lot_analysis = AsyncMock()
        bot._should_notify_about_lot = MagicMock(return_value=False)
        
        lots = [MagicMock(), MagicMock()]
        
        await bot.notify_new_lots(lots)
        
        # Should not call send_lot_analysis when filter returns False
        bot.send_lot_analysis.assert_not_called()


class TestStartPolling:
    """Tests for start_polling method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    @pytest.mark.asyncio
    async def test_start_polling_cancelled(self, mock_bot_instance):
        """Test start_polling handles cancellation"""
        bot = mock_bot_instance
        bot.dp.start_polling = AsyncMock(side_effect=asyncio.CancelledError())
        
        # Should not raise, just log
        await bot.start_polling()
    
    @pytest.mark.asyncio
    async def test_start_polling_error(self, mock_bot_instance):
        """Test start_polling raises on error"""
        bot = mock_bot_instance
        bot.dp.start_polling = AsyncMock(side_effect=Exception("Polling error"))
        
        with pytest.raises(Exception):
            await bot.start_polling()


class TestLoadDailyCounter:
    """Tests for _load_daily_counter method"""
    
    @pytest.fixture
    def mock_bot_instance(self):
        """Create a mocked bot instance without loading counter"""
        with patch('bot.telegram_bot.Bot'), \
             patch('bot.telegram_bot.Dispatcher'), \
             patch('bot.telegram_bot.feature_flags') as mock_flags, \
             patch('bot.telegram_bot.CONFIG', {'telegram_group_id': -100}):
            
            mock_flags.private_chat_mode = False
            from bot.telegram_bot import RealEstateBot
            bot = RealEstateBot("token")
            return bot
    
    def test_load_counter_file_not_exists(self, mock_bot_instance):
        """Test loading counter when file doesn't exist"""
        bot = mock_bot_instance
        bot.counter_file = Path("/nonexistent/path/counter.json")
        
        bot._load_daily_counter()
        
        assert bot.daily_lot_counter == 0
    
    def test_load_counter_same_day(self, mock_bot_instance):
        """Test loading counter from same day"""
        bot = mock_bot_instance
        
        today = datetime.now().date()
        counter_data = {"counter": 15, "date": today.isoformat()}
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(counter_data, f)
            bot.counter_file = Path(f.name)
        
        try:
            bot._load_daily_counter()
            assert bot.daily_lot_counter == 15
        finally:
            bot.counter_file.unlink(missing_ok=True)
    
    def test_load_counter_different_day(self, mock_bot_instance):
        """Test loading counter from different day resets"""
        bot = mock_bot_instance
        
        yesterday = (datetime.now() - timedelta(days=1)).date()
        counter_data = {"counter": 20, "date": yesterday.isoformat()}
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(counter_data, f)
            bot.counter_file = Path(f.name)
        
        try:
            bot._load_daily_counter()
            assert bot.daily_lot_counter == 0
        finally:
            bot.counter_file.unlink(missing_ok=True)
    
    def test_load_counter_invalid_json(self, mock_bot_instance):
        """Test loading counter with invalid JSON"""
        bot = mock_bot_instance
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            f.write("invalid json{")
            bot.counter_file = Path(f.name)
        
        try:
            bot._load_daily_counter()
            assert bot.daily_lot_counter == 0
        finally:
            bot.counter_file.unlink(missing_ok=True)
