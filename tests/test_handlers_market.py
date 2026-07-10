"""
Тесты для bot/handlers/market_analysis.py

Покрытие:
- FSM-переходы между состояниями
- Обработка команды /market
- Подтверждение/отклонение адреса
- Выбор сегмента
- Ввод площади (валидация)
- Выбор типа сделки
- Отмена на каждом шаге
- Кнопка "Назад"
"""

import pytest
from unittest.mock import patch, AsyncMock, MagicMock
from aiogram.types import Message, CallbackQuery

from bot.handlers.market_analysis import (
    MarketAnalysisStates,
    cmd_market,
    cmd_cancel,
    get_result_keyboard,
    handle_address_input,
    handle_address_confirm,
    handle_address_reject,
    handle_segment_selection,
    handle_area_input,
    handle_back_to_area,
    handle_deal_type_selection,
    handle_new_analysis,
    handle_cancel_callback,
    format_market_analysis_result,
)


class TestMarketCommand:
    """Тесты команды /market"""
    
    @pytest.mark.asyncio
    async def test_market_start_command(self, mock_message, mock_fsm_context):
        """Команда /market должна установить состояние waiting_for_address"""
        # Arrange
        mock_message.text = "/market"
        
        # Act
        await cmd_market(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
        mock_message.answer.assert_called_once()
        
        # Проверяем что в ответе есть инструкция про адрес
        call_args = mock_message.answer.call_args
        assert "адрес" in call_args[0][0].lower() or "Введите" in call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_market_start_clears_previous_state(self, mock_message, mock_fsm_context):
        """Команда /market должна очищать предыдущее состояние"""
        # Arrange
        mock_message.text = "/market"
        # Симулируем что было предыдущее состояние
        mock_fsm_context._data = {"old_key": "old_value"}
        
        # Act
        await cmd_market(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()


class TestCancelCommand:
    """Тесты команды /cancel"""
    
    @pytest.mark.asyncio
    async def test_cancel_clears_state(self, mock_message, mock_fsm_context):
        """Команда /cancel должна очищать состояние"""
        # Arrange
        mock_message.text = "/cancel"
        mock_fsm_context._state = MarketAnalysisStates.entering_area
        
        # Act
        await cmd_cancel(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_message.answer.assert_called_once()
        
        # Проверяем что в ответе упоминается отмена
        call_args = mock_message.answer.call_args
        assert "отмен" in call_args[0][0].lower()


class TestAddressInput:
    """Тесты обработки ввода адреса"""
    
    @pytest.mark.asyncio
    async def test_address_too_short(self, mock_message, mock_fsm_context):
        """Слишком короткий адрес должен быть отклонён"""
        # Arrange
        mock_message.text = "М"  # Меньше 3 символов
        
        # Act
        await handle_address_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "коротк" in call_args[0][0].lower()
        
        # Состояние не должно измениться
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_address_geocoding_success(self, mock_message, mock_fsm_context):
        """Успешное геокодирование адреса"""
        # Arrange
        mock_message.text = "Москва, Тверская улица, 1"
        
        # Мокаем геокодер
        mock_geocode_result = MagicMock()
        mock_geocode_result.success = True
        mock_geocode_result.normalized_address = "Москва, ул. Тверская, д. 1"
        mock_geocode_result.latitude = 55.7558
        mock_geocode_result.longitude = 37.6173
        mock_geocode_result.district = "ЦАО"
        mock_geocode_result.city = "Москва"
        
        # Мокаем message.answer для получения processing_msg
        processing_msg = AsyncMock()
        processing_msg.edit_text = AsyncMock()
        processing_msg.delete = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        mock_message.answer_location = AsyncMock()
        
        with patch('bot.handlers.market_analysis.geocode_address', 
                   AsyncMock(return_value=mock_geocode_result)):
            # Act
            await handle_address_input(mock_message, mock_fsm_context)
            
            # Assert
            # Должны обновить данные в state
            mock_fsm_context.update_data.assert_called()
            
            # Должны отправить локацию
            mock_message.answer_location.assert_called_once_with(
                latitude=55.7558,
                longitude=37.6173
            )
            
            # Должны перейти в состояние подтверждения
            mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_address_geocoding_failure(self, mock_message, mock_fsm_context):
        """Неудачное геокодирование адреса"""
        # Arrange
        mock_message.text = "Несуществующий адрес 12345"
        
        mock_geocode_result = MagicMock()
        mock_geocode_result.success = False
        
        # Мокаем processing_msg
        processing_msg = AsyncMock()
        processing_msg.edit_text = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.market_analysis.geocode_address', 
                   AsyncMock(return_value=mock_geocode_result)):
            # Act
            await handle_address_input(mock_message, mock_fsm_context)
            
            # Assert
            # Должны показать ошибку
            processing_msg.edit_text.assert_called()
            call_args = processing_msg.edit_text.call_args
            assert "не найден" in call_args[0][0].lower() or "❌" in call_args[0][0]
            
            # Состояние не должно измениться (остаёмся на вводе адреса)
            mock_fsm_context.set_state.assert_not_called()


class TestAddressConfirmation:
    """Тесты подтверждения адреса"""
    
    @pytest.mark.asyncio
    async def test_address_confirm(self, mock_callback_query, mock_fsm_context):
        """Подтверждение адреса должно перейти к выбору сегмента"""
        # Arrange
        mock_callback_query.data = "market_address_confirm"
        
        # Act
        await handle_address_confirm(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_callback_query.message.edit_text.assert_called_once()
        
        # Проверяем переход в состояние выбора сегмента
        mock_fsm_context.set_state.assert_called()
        # Проверяем что в ответе упоминается сегмент
        call_args = mock_callback_query.message.edit_text.call_args
        assert "сегмент" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_address_reject(self, mock_callback_query, mock_fsm_context):
        """Отклонение адреса должно вернуть к вводу"""
        # Arrange
        mock_callback_query.data = "market_address_reject"
        
        # Act
        await handle_address_reject(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_callback_query.message.edit_text.assert_called_once()
        
        # Должны вернуться в состояние ввода адреса
        mock_fsm_context.set_state.assert_called()


class TestSegmentSelection:
    """Тесты выбора сегмента"""
    
    @pytest.mark.asyncio
    async def test_select_office_segment(self, mock_callback_query, mock_fsm_context):
        """Выбор сегмента Офис"""
        # Arrange
        mock_callback_query.data = "market_seg_office"
        
        # Act
        await handle_segment_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.update_data.assert_called_once_with(segment="Офис", segment_key="office")
        mock_fsm_context.set_state.assert_called()
        
        # Проверяем что перешли к вводу площади
        call_args = mock_callback_query.message.edit_text.call_args
        assert "площадь" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_select_retail_segment(self, mock_callback_query, mock_fsm_context):
        """Выбор сегмента Стрит-ритейл"""
        # Arrange
        mock_callback_query.data = "market_seg_retail"
        
        # Act
        await handle_segment_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called_once_with(segment="Стрит-ритейл", segment_key="retail")
    
    @pytest.mark.asyncio
    async def test_select_warehouse_segment(self, mock_callback_query, mock_fsm_context):
        """Выбор сегмента Склад"""
        # Arrange
        mock_callback_query.data = "market_seg_warehouse"
        
        # Act
        await handle_segment_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called_once_with(segment="Склад", segment_key="warehouse")

    def test_segment_keyboard_hides_other(self):
        from bot.handlers.market_analysis import get_segment_keyboard

        keyboard = get_segment_keyboard()
        labels = [button.text for row in keyboard.inline_keyboard for button in row]

        assert "❓ Другое" not in labels


class TestAreaInput:
    """Тесты ввода площади"""
    
    @pytest.mark.asyncio
    async def test_valid_area_input(self, mock_message, mock_fsm_context):
        """Корректный ввод площади"""
        # Arrange
        mock_message.text = "150"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
        
        # Должны перейти к выбору типа сделки
        call_args = mock_message.answer.call_args
        assert "сделк" in call_args[0][0].lower() or "тип" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_valid_area_with_comma(self, mock_message, mock_fsm_context):
        """Площадь с запятой вместо точки"""
        # Arrange
        mock_message.text = "500,5"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_invalid_area_text(self, mock_message, mock_fsm_context):
        """Некорректный ввод площади (текст)"""
        # Arrange
        mock_message.text = "большая"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "некорректн" in call_args[0][0].lower() or "число" in call_args[0][0].lower()
        
        # Состояние не должно измениться
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_negative_area(self, mock_message, mock_fsm_context):
        """Отрицательная площадь"""
        # Arrange
        mock_message.text = "-100"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_zero_area(self, mock_message, mock_fsm_context):
        """Нулевая площадь"""
        # Arrange
        mock_message.text = "0"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_too_large_area(self, mock_message, mock_fsm_context):
        """Слишком большая площадь (>100000)"""
        # Arrange
        mock_message.text = "200000"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "большая" in call_args[0][0].lower() or "слишком" in call_args[0][0].lower()
        mock_fsm_context.set_state.assert_not_called()


class TestBackNavigation:
    """Тесты навигации назад"""
    
    @pytest.mark.asyncio
    async def test_back_to_area(self, mock_callback_query, mock_fsm_context):
        """Кнопка Назад к вводу площади"""
        # Arrange
        mock_callback_query.data = "market_back_area"
        mock_fsm_context._data = {"area": 150}
        
        # Act
        await handle_back_to_area(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()


class TestDealTypeSelection:
    """Тесты выбора типа сделки"""
    
    @pytest.mark.asyncio
    async def test_select_rent(self, mock_callback_query, mock_fsm_context):
        """Выбор типа сделки - Аренда"""
        # Arrange
        mock_callback_query.data = "market_deal_rent"
        mock_fsm_context._data = {
            "original_address": "Москва, Тверская, 1",
            "normalized_address": "Москва, ул. Тверская, д. 1",
            "latitude": 55.7558,
            "longitude": 37.6173,
            "segment": "Офис",
            "area": 150,
            "district": "ЦАО"
        }
        
        # Мокаем analyze_market
        mock_result = MagicMock()
        mock_result.success = True
        mock_result.deal_type = "Аренда"
        mock_result.address = "Москва, ул. Тверская, д. 1"
        mock_result.segment = "Офис"
        mock_result.area = 150
        mock_result.median_price_per_sqm = 15000
        mock_result.min_price_per_sqm = 10000
        mock_result.max_price_per_sqm = 25000
        mock_result.estimated_value = 2250000
        mock_result.gap_yearly = 0
        mock_result.gap_monthly = 0
        mock_result.analogs_count = 10
        mock_result.market_comment = "Рынок стабильный"
        mock_result.analogs = []
        
        with patch('bot.handlers.market_analysis.analyze_market', 
                   AsyncMock(return_value=mock_result)):
            # Act
            await handle_deal_type_selection(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_callback_query.answer.assert_called()
            mock_fsm_context.clear.assert_called()  # FSM очищается после анализа
    
    @pytest.mark.asyncio
    async def test_select_sale(self, mock_callback_query, mock_fsm_context):
        """Выбор типа сделки - Покупка"""
        # Arrange
        mock_callback_query.data = "market_deal_sale"
        mock_fsm_context._data = {
            "original_address": "Москва, Тверская, 1",
            "normalized_address": "Москва, ул. Тверская, д. 1",
            "latitude": 55.7558,
            "longitude": 37.6173,
            "segment": "Офис",
            "area": 150,
            "district": "ЦАО"
        }
        
        mock_result = MagicMock()
        mock_result.success = False
        mock_result.error_message = "Аналоги не найдены"
        
        with patch('bot.handlers.market_analysis.analyze_market', 
                   AsyncMock(return_value=mock_result)):
            # Act
            await handle_deal_type_selection(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_callback_query.answer.assert_called()


class TestCancelCallback:
    """Тесты отмены через callback"""
    
    @pytest.mark.asyncio
    async def test_cancel_callback(self, mock_callback_query, mock_fsm_context):
        """Отмена через callback должна очистить состояние"""
        # Arrange
        mock_callback_query.data = "market_cancel"
        
        # Act
        await handle_cancel_callback(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.clear.assert_called_once()
        mock_callback_query.message.edit_text.assert_called_once()


class TestNewAnalysis:
    """Тесты начала нового анализа"""
    
    @pytest.mark.asyncio
    async def test_new_analysis(self, mock_callback_query, mock_fsm_context):
        """Кнопка 'Новый анализ'"""
        # Arrange
        mock_callback_query.data = "market_new"
        
        # Act
        await handle_new_analysis(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called()


class TestResultKeyboard:
    """Тесты клавиатуры результата."""

    def test_result_keyboard_starts_evaluation_via_market_callback(self):
        keyboard = get_result_keyboard()
        buttons = keyboard.inline_keyboard[0]

        assert buttons[0].callback_data == "market_new"
        assert buttons[1].callback_data == "market_start_evaluation"


class TestFormatResult:
    """Тесты форматирования результата"""
    
    def test_format_rent_result(self):
        """Форматирование результата аренды"""
        # Arrange
        result = MagicMock()
        result.deal_type = "Аренда"
        result.address = "Москва, ул. Тверская, д. 1"
        result.segment = "Офис"
        result.area = 150
        result.median_price_per_sqm = 15000
        result.min_price_per_sqm = 10000
        result.max_price_per_sqm = 25000
        result.estimated_value = 2250000
        result.gap_yearly = 500000
        result.gap_monthly = 41666
        result.analogs_count = 10
        result.market_comment = "Рынок стабильный"
        result.analogs = []
        
        # Act
        formatted = format_market_analysis_result(result)
        
        # Assert
        assert "АНАЛИЗ РЫНКА" in formatted
        assert "Москва" in formatted
        assert "Офис" in formatted
        assert "150" in formatted
        assert "Аренда" in formatted
        assert "₽/м²/год" in formatted  # Для аренды
    
    def test_format_sale_result(self):
        """Форматирование результата покупки"""
        # Arrange
        result = MagicMock()
        result.deal_type = "Покупка"
        result.address = "Москва, ул. Тверская, д. 1"
        result.segment = "Офис"
        result.area = 150
        result.median_price_per_sqm = 200000
        result.min_price_per_sqm = 150000
        result.max_price_per_sqm = 300000
        result.estimated_value = 30000000
        result.gap_yearly = 0
        result.gap_monthly = 0
        result.analogs_count = 5
        result.market_comment = "Высокий спрос"
        result.analogs = []
        
        # Act
        formatted = format_market_analysis_result(result)
        
        # Assert
        assert "₽/м²" in formatted
        assert "₽/м²/год" not in formatted or "Покупка" in formatted
    
    def test_format_with_analogs(self):
        """Форматирование с аналогами"""
        # Arrange
        analog1 = MagicMock()
        analog1.address = "Москва, ул. Тверская, д. 5"
        analog1.area = 120
        analog1.price = 18000000
        analog1.url = "https://cian.ru/123"
        
        result = MagicMock()
        result.deal_type = "Покупка"
        result.address = "Москва, ул. Тверская, д. 1"
        result.segment = "Офис"
        result.area = 150
        result.median_price_per_sqm = 200000
        result.min_price_per_sqm = 150000
        result.max_price_per_sqm = 300000
        result.estimated_value = 30000000
        result.gap_yearly = 0
        result.gap_monthly = 0
        result.analogs_count = 5
        result.market_comment = "Высокий спрос"
        result.analogs = [analog1]
        
        # Act
        formatted = format_market_analysis_result(result)
        
        # Assert
        assert "ТОП АНАЛОГИ" in formatted
        assert "cian.ru" in formatted

    def test_format_with_analog_source_debug(self):
        """В debug-режиме в market-ответе показывается источник аналога"""
        analog1 = MagicMock()
        analog1.address = "Москва, ул. Тверская, д. 5"
        analog1.area = 120
        analog1.price = 18_000_000
        analog1.url = "https://cian.ru/123"
        analog1.source = "live"
        analog1.distance_to_lot = 1.2
        analog1.district = "тверской"

        result = MagicMock()
        result.deal_type = "Покупка"
        result.address = "Москва, ул. Тверская, д. 1"
        result.segment = "Офис"
        result.area = 150
        result.median_price_per_sqm = 200000
        result.min_price_per_sqm = 150000
        result.max_price_per_sqm = 300000
        result.estimated_value = 30000000
        result.gap_yearly = 0
        result.gap_monthly = 0
        result.analogs_count = 1
        result.market_comment = "Высокий спрос"
        result.analogs = [analog1]

        with patch.dict("bot.message_formatter.CONFIG", {"analog_source_debug_enabled": True}, clear=False):
            formatted = format_market_analysis_result(result)

        assert "raw source: CIAN live" in formatted

    def test_format_always_warns_about_historical_benchmark(self):
        analog = MagicMock()
        analog.address = "Москва, ул. Тверская, д. 5"
        analog.area = 120
        analog.price = 18_000_000
        analog.url = "https://www.cian.ru/sale/commercial/700/"
        analog.source = "historical_csv"
        analog.source_snapshot_date = "2025-07-15"
        analog.distance_to_lot = 1.2
        analog.district = "тверской"
        analog.search_url = ""
        analog.search_map_url = ""

        result = MagicMock()
        result.deal_type = "Покупка"
        result.address = "Москва, ул. Тверская, д. 1"
        result.segment = "Офис"
        result.area = 150
        result.median_price_per_sqm = 200000
        result.min_price_per_sqm = 150000
        result.max_price_per_sqm = 300000
        result.estimated_value = 30000000
        result.gap_yearly = 0
        result.gap_monthly = 0
        result.analogs_count = 1
        result.market_comment = "Историческая оценка"
        result.analogs = [analog]

        formatted = format_market_analysis_result(result)

        assert "ИСТОРИЧЕСКИЙ ОРИЕНТИР" in formatted
        assert "15.07.2025" in formatted
        assert "не подтверждает активность объявлений" in formatted
        assert "Архивная строка" in formatted
        assert '<a href="https://www.cian.ru/sale/commercial/700/">Открыть</a>' not in formatted
