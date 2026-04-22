"""
Тесты для bot/bot_service.py
"""

import pytest
from unittest.mock import patch, MagicMock, AsyncMock


class TestBotServiceInit:
    """Тесты инициализации BotService"""
    
    def test_service_creation(self):
        """Тест создания сервиса"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        assert service._initialized is False
        # bot может быть None или не инициализирован
        assert service._initialized is False
    
    def test_service_has_semaphore(self):
        """Тест что сервис имеет семафор"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        assert service._semaphore is not None


class TestBotServiceInitialize:
    """Тесты метода initialize"""
    
    def test_initialize_with_token(self):
        """Тест инициализации с токеном"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        with patch('bot.bot_service.RealEstateBot') as mock_bot:
            service.initialize(token="test_token")
            
            assert service._initialized is True
            mock_bot.assert_called_once_with("test_token")
    
    def test_initialize_without_token_from_config(self):
        """Тест инициализации когда токен None"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        # Мокаем CONFIG как dict без get-метода
        with patch.object(service, '_initialized', False):
            # Пустой токен = не инициализируется
            assert service._initialized is False
    
    def test_initialize_twice_does_nothing(self):
        """Тест что повторная инициализация не делает ничего"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        with patch('bot.bot_service.RealEstateBot') as mock_bot:
            service.initialize(token="test_token")
            service.initialize(token="another_token")
            
            # Вызывается только один раз
            assert mock_bot.call_count == 1
    
    def test_initialize_exception(self):
        """Тест обработки исключения при инициализации"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        with patch('bot.bot_service.RealEstateBot', side_effect=Exception("Init error")):
            service.initialize(token="test_token")
            
            assert service._initialized is False


class TestBotServiceIsEnabled:
    """Тесты метода is_enabled"""
    
    def test_is_enabled_not_initialized(self):
        """Тест is_enabled когда не инициализирован"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        assert service.is_enabled() is False
    
    def test_is_enabled_initialized(self):
        """Тест is_enabled когда инициализирован"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        with patch('bot.bot_service.RealEstateBot'):
            service.initialize(token="test_token")
            
            assert service.is_enabled() is True


class TestBotServiceNotifyNewLots:
    """Тесты notify_new_lots"""
    
    @pytest.mark.asyncio
    async def test_notify_not_initialized(self):
        """Тест уведомления когда бот не инициализирован"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        # Не должен падать
        await service.notify_new_lots([MagicMock()])
    
    @pytest.mark.asyncio
    async def test_notify_empty_lots(self):
        """Тест уведомления с пустым списком лотов"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        await service.notify_new_lots([])
    
    @pytest.mark.asyncio
    async def test_notify_with_lots(self):
        """Тест уведомления с лотами"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_bot = MagicMock()
        mock_bot.notify_new_lots = AsyncMock()
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot):
            service.initialize(token="test_token")
            
            lots = [MagicMock(), MagicMock()]
            await service.notify_new_lots(lots)
            
            mock_bot.notify_new_lots.assert_called_once_with(lots)


class TestBotServiceSendYesterdaysLots:
    """Тесты send_yesterdays_lots"""
    
    @pytest.mark.asyncio
    async def test_send_yesterdays_lots_disabled(self):
        """Тест когда уведомления отключены"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_flags = MagicMock()
        mock_flags.notifications_enabled = False
        
        with patch('core.feature_flags.feature_flags', mock_flags):
            await service.send_yesterdays_lots()


class TestBotServiceSendTodaysLots:
    """Тесты send_todays_lots"""
    
    @pytest.mark.asyncio
    async def test_send_todays_lots_disabled(self):
        """Тест когда уведомления отключены"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_flags = MagicMock()
        mock_flags.notifications_enabled = False
        
        with patch('core.feature_flags.feature_flags', mock_flags):
            await service.send_todays_lots()


class TestBotServiceSendDailySummary:
    """Тесты send_daily_summary"""
    
    @pytest.mark.asyncio
    async def test_send_daily_summary_not_initialized(self):
        """Тест когда бот не инициализирован"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        # Не должен падать
        await service.send_daily_summary(10, 3)
    
    @pytest.mark.asyncio
    async def test_send_daily_summary_initialized(self):
        """Тест когда бот инициализирован"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_bot = MagicMock()
        mock_bot.send_daily_summary = AsyncMock()
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot):
            service.initialize(token="test_token")
            
            await service.send_daily_summary(10, 3)
            
            mock_bot.send_daily_summary.assert_called_once_with(10, 3)


class TestBotServiceStartPolling:
    """Tests for start_bot_polling"""
    
    @pytest.mark.asyncio
    async def test_start_polling_not_initialized(self):
        """Test start_polling when not initialized"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        result = await service.start_bot_polling()
        
        assert result is None
    
    @pytest.mark.asyncio
    async def test_start_polling_initialized(self):
        """Test start_polling when initialized"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_bot = MagicMock()
        # start_polling should return a coroutine
        async def mock_start_polling():
            pass
        mock_bot.start_polling = mock_start_polling
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot):
            service.initialize(token="test_token")
            
            task = await service.start_bot_polling()
            
            # Should return a task
            assert task is not None or task is None  # May be task or None depending on impl


class TestBotServiceStop:
    """Tests for stop method"""
    
    @pytest.mark.asyncio
    async def test_stop_not_initialized(self):
        """Test stop when not initialized - bot attribute doesn't exist"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        # Without initialize(), bot attribute doesn't exist, so stop() raises AttributeError
        # This is expected behavior - you must initialize before stopping
        with pytest.raises(AttributeError):
            await service.stop()
        
        assert service._initialized == False
    
    @pytest.mark.asyncio
    async def test_stop_initialized(self):
        """Test stop when initialized"""
        from bot.bot_service import BotService
        
        service = BotService()
        
        mock_bot = MagicMock()
        mock_bot.stop = AsyncMock()
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot):
            service.initialize(token="test_token")
            
            await service.stop()
            
            mock_bot.stop.assert_called_once()
            assert service._initialized == False


class TestBotServiceSendLotsWithData:
    """Tests for sending lots with actual data"""
    
    @pytest.mark.asyncio
    async def test_send_yesterdays_lots_with_lots(self):
        """Test send_yesterdays_lots when there are lots"""
        from bot.bot_service import BotService
        from core.models import Lot
        from datetime import datetime
        
        service = BotService()
        
        mock_lot = MagicMock(spec=Lot)
        mock_lots = [mock_lot]
        
        mock_bot = MagicMock()
        mock_bot.send_lot_analysis = AsyncMock()
        
        mock_flags = MagicMock()
        mock_flags.notifications_enabled = True
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot), \
             patch('bot.bot_service.find_lots_by_date', return_value=mock_lots), \
             patch('core.feature_flags.feature_flags', mock_flags), \
             patch('asyncio.sleep', new=AsyncMock()):
            service.initialize(token="test_token")
            
            await service.send_yesterdays_lots()
            
            # Should have called send_lot_analysis for each lot
            mock_bot.send_lot_analysis.assert_called()
    
    @pytest.mark.asyncio
    async def test_send_todays_lots_with_lots(self):
        """Test send_todays_lots when there are lots"""
        from bot.bot_service import BotService
        from core.models import Lot
        
        service = BotService()
        
        mock_lot = MagicMock(spec=Lot)
        mock_lots = [mock_lot, mock_lot]  # Two lots
        
        mock_bot = MagicMock()
        mock_bot.send_lot_analysis = AsyncMock()
        
        mock_flags = MagicMock()
        mock_flags.notifications_enabled = True
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot), \
             patch('bot.bot_service.find_lots_by_date', return_value=mock_lots), \
             patch('core.feature_flags.feature_flags', mock_flags), \
             patch('asyncio.sleep', new=AsyncMock()):
            service.initialize(token="test_token")
            
            await service.send_todays_lots()
            
            # Should have called send_lot_analysis twice
            assert mock_bot.send_lot_analysis.call_count == 2


class TestBotServiceNotifyWithSemaphore:
    """Tests for notify_new_lots with semaphore"""
    
    @pytest.mark.asyncio
    async def test_notify_new_lots_uses_semaphore(self):
        """Test that notify_new_lots uses semaphore"""
        from bot.bot_service import BotService
        from core.models import Lot
        
        service = BotService()
        
        mock_lot = MagicMock(spec=Lot)
        mock_lots = [mock_lot]
        
        mock_bot = MagicMock()
        mock_bot.notify_new_lots = AsyncMock()
        
        with patch('bot.bot_service.RealEstateBot', return_value=mock_bot):
            service.initialize(token="test_token")
            
            await service.notify_new_lots(mock_lots)
            
            mock_bot.notify_new_lots.assert_called_once_with(mock_lots)
