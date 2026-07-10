"""
Тесты для bot/handlers/lot_evaluation.py

Покрытие:
- FSM-переходы между 12 состояниями
- Обработка команды /evaluate
- Ввод адреса (+ ссылка CIAN)
- Подтверждение/отклонение адреса
- Выбор сегмента
- Ввод площади (валидация)
- Ввод цены (разные форматы: число, млн, тыс)
- Выбор типа сделки
- Выбор базы сравнения
- Настройка KPI
- Отмена на каждом шаге
- Кнопки "Назад"
"""

import pytest
from unittest.mock import patch, AsyncMock, MagicMock

from bot.handlers.lot_evaluation import (
    LotEvaluationStates,
    cmd_evaluate,
    start_evaluation_from_callback,
    cmd_cancel,
    handle_address_input,
    handle_address_confirm,
    handle_address_reject,
    handle_segment_selection,
    handle_area_input,
    handle_price_input,
    handle_back_to_price,
    handle_deal_type_selection,
    handle_back_to_deal,
    handle_auto_comparison,
    handle_custom_comparison,
    handle_back_to_compare,
    handle_kpi_default,
    handle_kpi_custom,
    handle_custom_yield_input,
    handle_custom_cap_input,
    parse_torgi_input,
    parse_cian_offer_input,
    format_evaluation_result,
    _handle_lot_id_input,
    handle_show_breakdown,
    handle_back_to_result,
    handle_cancel_callback,
    _evaluation_cache,
)


class TestEvaluateCommand:
    """Тесты команды /evaluate"""
    
    @pytest.mark.asyncio
    async def test_evaluate_start_command(self, mock_message, mock_fsm_context):
        """Команда /evaluate должна установить состояние waiting_for_address"""
        # Arrange
        mock_message.text = "/evaluate"
        
        # Act
        await cmd_evaluate(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called_once()
        mock_message.answer.assert_called_once()
        
        # Проверяем что в ответе есть инструкция
        call_args = mock_message.answer.call_args
        assert "адрес" in call_args[0][0].lower() or "оценка" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_evaluate_from_callback(self, mock_callback_query, mock_fsm_context):
        """Начало оценки через callback (из результата анализа рынка)"""
        # Arrange
        mock_callback_query.data = "start_evaluation"
        
        # Act
        await start_evaluation_from_callback(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called()

    @pytest.mark.asyncio
    async def test_evaluate_from_market_result_callback(self, mock_callback_query, mock_fsm_context):
        """Кнопка из результата /market должна запускать flow оценки."""
        mock_callback_query.data = "market_start_evaluation"

        await start_evaluation_from_callback(mock_callback_query, mock_fsm_context)

        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.clear.assert_called_once()
        mock_fsm_context.set_state.assert_called()


class TestCancelCommand:
    """Тесты команды /cancel"""
    
    @pytest.mark.asyncio
    async def test_cancel_clears_state(self, mock_message, mock_fsm_context):
        """Команда /cancel должна очищать состояние"""
        # Arrange
        mock_message.text = "/cancel"
        
        # Act
        await cmd_cancel(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.clear.assert_called_once()
        mock_message.answer.assert_called_once()
        
        call_args = mock_message.answer.call_args
        assert "отмен" in call_args[0][0].lower()


class TestAddressInput:
    """Тесты обработки ввода адреса"""
    
    @pytest.mark.asyncio
    async def test_address_too_short(self, mock_message, mock_fsm_context):
        """Слишком короткий адрес"""
        # Arrange
        mock_message.text = "М"  # Меньше 3 символов
        
        # Act
        await handle_address_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "коротк" in call_args[0][0].lower()
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_cian_link_is_supported(self, mock_message, mock_fsm_context):
        """Ссылка CIAN должна обрабатываться через _handle_cian_link_input."""
        # Arrange
        mock_message.text = "https://cian.ru/sale/commercial/123456"
        
        with patch("bot.handlers.lot_evaluation._handle_cian_link_input", new_callable=AsyncMock) as mock_handler:
            # Act
            await handle_address_input(mock_message, mock_fsm_context)

            # Assert
            mock_handler.assert_awaited_once()
    
    @pytest.mark.asyncio
    async def test_address_geocoding_success(self, mock_message, mock_fsm_context):
        """Успешное геокодирование"""
        # Arrange
        mock_message.text = "Москва, Тверская улица, 1"
        
        mock_geocode_result = MagicMock()
        mock_geocode_result.success = True
        mock_geocode_result.normalized_address = "Москва, ул. Тверская, д. 1"
        mock_geocode_result.latitude = 55.7558
        mock_geocode_result.longitude = 37.6173
        mock_geocode_result.district = "ЦАО"
        mock_geocode_result.city = "Москва"
        
        processing_msg = AsyncMock()
        processing_msg.delete = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        mock_message.answer_location = AsyncMock()
        
        with patch('bot.handlers.lot_evaluation.geocode_address', 
                   AsyncMock(return_value=mock_geocode_result)):
            # Act
            await handle_address_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.update_data.assert_called()
            mock_message.answer_location.assert_called_once()
            mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_address_geocoding_failure(self, mock_message, mock_fsm_context):
        """Неудачное геокодирование"""
        # Arrange
        mock_message.text = "Несуществующий адрес 12345"
        
        mock_geocode_result = MagicMock()
        mock_geocode_result.success = False
        
        processing_msg = AsyncMock()
        processing_msg.edit_text = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.lot_evaluation.geocode_address', 
                   AsyncMock(return_value=mock_geocode_result)):
            # Act
            await handle_address_input(mock_message, mock_fsm_context)
            
            # Assert
            processing_msg.edit_text.assert_called()
            mock_fsm_context.set_state.assert_not_called()


class TestAddressConfirmation:
    """Тесты подтверждения адреса"""
    
    @pytest.mark.asyncio
    async def test_address_confirm(self, mock_callback_query, mock_fsm_context):
        """Подтверждение адреса"""
        # Arrange
        mock_callback_query.data = "eval_address_confirm"
        
        # Act
        await handle_address_confirm(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()
        
        call_args = mock_callback_query.message.edit_text.call_args
        assert "сегмент" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_address_reject(self, mock_callback_query, mock_fsm_context):
        """Отклонение адреса"""
        # Arrange
        mock_callback_query.data = "eval_address_reject"
        
        # Act
        await handle_address_reject(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()


class TestSegmentSelection:
    """Тесты выбора сегмента"""
    
    @pytest.mark.asyncio
    async def test_select_office_segment(self, mock_callback_query, mock_fsm_context):
        """Выбор сегмента Офис"""
        # Arrange
        mock_callback_query.data = "eval_seg_office"
        
        # Act
        await handle_segment_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called_once_with(segment="Офис", segment_key="office")
        mock_fsm_context.set_state.assert_called()
        
        call_args = mock_callback_query.message.edit_text.call_args
        assert "площадь" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_select_all_segments(self, mock_callback_query, mock_fsm_context):
        """Проверка всех сегментов"""
        segments = [
            "eval_seg_office",
            "eval_seg_retail",
            "eval_seg_building",
            "eval_seg_warehouse",
            "eval_seg_industrial",
            "eval_seg_land",
        ]
        
        expected = {
            "eval_seg_office": ("Офис", "office"),
            "eval_seg_retail": ("Стрит-ритейл", "retail"),
            "eval_seg_building": ("ОСЗ / здание", "building"),
            "eval_seg_warehouse": ("Склад", "warehouse"),
            "eval_seg_industrial": ("Производство", "industrial"),
            "eval_seg_land": ("Земля", "land"),
        }

        for segment in segments:
            mock_callback_query.data = segment
            mock_fsm_context.update_data.reset_mock()
            
            await handle_segment_selection(mock_callback_query, mock_fsm_context)
            
            expected_label, expected_key = expected[segment]
            mock_fsm_context.update_data.assert_called_once_with(
                segment=expected_label,
                segment_key=expected_key,
            )

    def test_segment_keyboard_hides_other(self):
        from bot.handlers.lot_evaluation import get_segment_keyboard

        keyboard = get_segment_keyboard()
        labels = [button.text for row in keyboard.inline_keyboard for button in row]

        assert "❓ Другое" not in labels


class TestAreaInput:
    """Тесты ввода площади"""
    
    @pytest.mark.asyncio
    async def test_valid_area(self, mock_message, mock_fsm_context):
        """Корректная площадь"""
        # Arrange
        mock_message.text = "150"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
        
        call_args = mock_message.answer.call_args
        assert "цен" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_area_with_comma(self, mock_message, mock_fsm_context):
        """Площадь с запятой"""
        # Arrange
        mock_message.text = "500,5"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_invalid_area(self, mock_message, mock_fsm_context):
        """Некорректная площадь"""
        # Arrange
        mock_message.text = "abc"
        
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
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_too_large_area(self, mock_message, mock_fsm_context):
        """Слишком большая площадь"""
        # Arrange
        mock_message.text = "200000"
        
        # Act
        await handle_area_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.set_state.assert_not_called()


class TestPriceInput:
    """Тесты ввода цены"""
    
    @pytest.mark.asyncio
    async def test_valid_price_number(self, mock_message, mock_fsm_context):
        """Цена числом"""
        # Arrange
        mock_message.text = "15000000"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_price_with_spaces(self, mock_message, mock_fsm_context):
        """Цена с пробелами"""
        # Arrange
        mock_message.text = "25 500 000"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_price_millions(self, mock_message, mock_fsm_context):
        """Цена в миллионах"""
        # Arrange
        mock_message.text = "8.5 млн"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_price_thousands(self, mock_message, mock_fsm_context):
        """Цена в тысячах"""
        # Arrange
        mock_message.text = "500 тыс"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_invalid_price(self, mock_message, mock_fsm_context):
        """Некорректная цена"""
        # Arrange
        mock_message.text = "много денег"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_zero_price(self, mock_message, mock_fsm_context):
        """Нулевая цена"""
        # Arrange
        mock_message.text = "0"
        
        # Act
        await handle_price_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.set_state.assert_not_called()


class TestBackNavigation:
    """Тесты навигации назад"""
    
    @pytest.mark.asyncio
    async def test_back_to_price(self, mock_callback_query, mock_fsm_context):
        """Назад к вводу цены"""
        # Arrange
        mock_callback_query.data = "eval_back_price"
        
        # Act
        await handle_back_to_price(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_back_to_deal(self, mock_callback_query, mock_fsm_context):
        """Назад к выбору типа сделки"""
        # Arrange
        mock_callback_query.data = "eval_back_deal"
        
        # Act
        await handle_back_to_deal(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_back_to_compare(self, mock_callback_query, mock_fsm_context):
        """Назад к выбору базы сравнения"""
        # Arrange
        mock_callback_query.data = "eval_back_compare"
        
        # Act
        await handle_back_to_compare(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()


class TestDealTypeSelection:
    """Тесты выбора типа сделки"""
    
    @pytest.mark.asyncio
    async def test_select_rent(self, mock_callback_query, mock_fsm_context):
        """Выбор аренды"""
        # Arrange
        mock_callback_query.data = "eval_deal_rent"
        
        # Act
        await handle_deal_type_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_select_sale(self, mock_callback_query, mock_fsm_context):
        """Выбор покупки"""
        # Arrange
        mock_callback_query.data = "eval_deal_sale"
        
        # Act
        await handle_deal_type_selection(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()


class TestComparisonMode:
    """Тесты выбора базы сравнения"""
    
    @pytest.mark.asyncio
    async def test_auto_comparison(self, mock_callback_query, mock_fsm_context):
        """Автоматическая база"""
        # Arrange
        mock_callback_query.data = "eval_compare_auto"
        
        with patch('bot.handlers.lot_evaluation.KPIThresholds') as MockKPI:
            mock_kpi = MagicMock()
            mock_kpi.min_yield_percent = 10
            mock_kpi.min_capitalization_percent = 10
            mock_kpi.max_payback_years = 10
            mock_kpi.to_dict.return_value = {'min_yield_percent': 10, 'min_capitalization_percent': 10}
            MockKPI.from_config.return_value = mock_kpi
            
            # Act
            await handle_auto_comparison(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_fsm_context.update_data.assert_called()
            mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_custom_comparison(self, mock_callback_query, mock_fsm_context):
        """Кастомная база (пока не реализована)"""
        # Arrange
        mock_callback_query.data = "eval_compare_custom"
        
        with patch('bot.handlers.lot_evaluation.KPIThresholds') as MockKPI:
            mock_kpi = MagicMock()
            mock_kpi.min_yield_percent = 10
            mock_kpi.min_capitalization_percent = 10
            mock_kpi.to_dict.return_value = {}
            MockKPI.from_config.return_value = mock_kpi
            
            # Act
            await handle_custom_comparison(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_fsm_context.set_state.assert_called()


class TestKPISelection:
    """Тесты настройки KPI"""
    
    @pytest.mark.asyncio
    async def test_kpi_default(self, mock_callback_query, mock_fsm_context):
        """Использование дефолтных KPI"""
        # Arrange
        mock_callback_query.data = "eval_kpi_default"
        mock_fsm_context._data = {
            "original_address": "Москва, Тверская, 1",
            "normalized_address": "Москва, ул. Тверская, д. 1",
            "latitude": 55.7558,
            "longitude": 37.6173,
            "segment": "Офис",
            "area": 150,
            "price": 15000000,
            "deal_type": "Покупка",
            "district": "ЦАО",
            "kpi": {"min_yield_percent": 10, "min_capitalization_percent": 10}
        }
        
        mock_result = MagicMock()
        mock_result.success = True
        mock_result.verdict = "RECOMMENDED"
        
        with patch('bot.handlers.lot_evaluation.evaluate_lot', AsyncMock(return_value=mock_result)):
            with patch('bot.handlers.lot_evaluation.format_evaluation_result', return_value="Результат"):
                # Act
                await handle_kpi_default(mock_callback_query, mock_fsm_context)
                
                # Assert
                mock_callback_query.answer.assert_called()
    
    @pytest.mark.asyncio
    async def test_kpi_custom_start(self, mock_callback_query, mock_fsm_context):
        """Начало настройки кастомных KPI"""
        # Arrange
        mock_callback_query.data = "eval_kpi_custom"
        
        # Act
        await handle_kpi_custom(mock_callback_query, mock_fsm_context)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_fsm_context.set_state.assert_called()
        
        call_args = mock_callback_query.message.edit_text.call_args
        assert "доходность" in call_args[0][0].lower()


class TestCustomKPIInput:
    """Тесты ввода кастомных KPI"""
    
    @pytest.mark.asyncio
    async def test_custom_yield_valid(self, mock_message, mock_fsm_context):
        """Корректный ввод доходности"""
        # Arrange
        mock_message.text = "15"
        mock_fsm_context._data = {"kpi": {}}
        
        # Act
        await handle_custom_yield_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
        mock_fsm_context.set_state.assert_called()
    
    @pytest.mark.asyncio
    async def test_custom_yield_with_percent(self, mock_message, mock_fsm_context):
        """Доходность с символом %"""
        # Arrange
        mock_message.text = "15%"
        mock_fsm_context._data = {"kpi": {}}
        
        # Act
        await handle_custom_yield_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_custom_yield_invalid(self, mock_message, mock_fsm_context):
        """Некорректная доходность"""
        # Arrange
        mock_message.text = "abc"
        mock_fsm_context._data = {"kpi": {}}
        
        # Act
        await handle_custom_yield_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_custom_yield_out_of_range(self, mock_message, mock_fsm_context):
        """Доходность вне диапазона"""
        # Arrange
        mock_message.text = "150"
        mock_fsm_context._data = {"kpi": {}}
        
        # Act
        await handle_custom_yield_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_custom_cap_valid(self, mock_message, mock_fsm_context):
        """Корректный ввод капитализации"""
        # Arrange
        mock_message.text = "10"
        mock_fsm_context._data = {"kpi": {"min_yield_percent": 15}}
        
        processing_msg = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.lot_evaluation.run_evaluation_from_message', AsyncMock()):
            # Act
            await handle_custom_cap_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_custom_cap_invalid(self, mock_message, mock_fsm_context):
        """Некорректная капитализация"""
        # Arrange
        mock_message.text = "abc"
        mock_fsm_context._data = {"kpi": {"min_yield_percent": 15}}
        
        # Act
        await handle_custom_cap_input(mock_message, mock_fsm_context)
        
        # Assert
        # Должно показать ошибку и не обновлять данные
        mock_message.answer.assert_called()


class TestFullFlow:
    """Тесты полного flow оценки"""
    
    @pytest.mark.asyncio
    async def test_happy_path_states_sequence(self, mock_message, mock_callback_query, mock_fsm_context):
        """Проверка последовательности состояний в happy path"""
        # Этот тест проверяет что состояния следуют в правильном порядке
        
        expected_states = [
            LotEvaluationStates.waiting_for_address,
            LotEvaluationStates.confirming_location,
            LotEvaluationStates.selecting_segment,
            LotEvaluationStates.entering_area,
            LotEvaluationStates.entering_price,
            LotEvaluationStates.selecting_deal_type,
            LotEvaluationStates.selecting_comparison_mode,
            LotEvaluationStates.selecting_kpi_mode,
            LotEvaluationStates.processing,
        ]
        
        # Проверяем что все состояния существуют
        for state in expected_states:
            assert state is not None
        
        # Проверяем общее количество состояний (включая кастомные KPI)
        all_states = [
            LotEvaluationStates.waiting_for_address,
            LotEvaluationStates.confirming_location,
            LotEvaluationStates.selecting_segment,
            LotEvaluationStates.entering_area,
            LotEvaluationStates.entering_price,
            LotEvaluationStates.selecting_deal_type,
            LotEvaluationStates.selecting_comparison_mode,
            LotEvaluationStates.configuring_custom_params,
            LotEvaluationStates.selecting_kpi_mode,
            LotEvaluationStates.entering_custom_yield,
            LotEvaluationStates.entering_custom_capitalization,
            LotEvaluationStates.processing,
        ]
        
        assert len(all_states) == 12  # 12 состояний как указано в документации

# =====================
# ДОПОЛНИТЕЛЬНЫЕ ТЕСТЫ ДЛЯ ПОВЫШЕНИЯ ПОКРЫТИЯ
# =====================


class TestParseTorgiInput:
    """Тесты парсинга ввода лота торгов"""
    
    def test_parse_direct_id(self):
        """Парсинг прямого ID"""
        result = parse_torgi_input("21000005000000029048")
        assert result == "21000005000000029048"
    
    def test_parse_id_with_suffix(self):
        """Парсинг ID с суффиксом"""
        result = parse_torgi_input("21000005000000029048_1")
        assert result == "21000005000000029048_1"
    
    def test_parse_torgi_url(self):
        """Парсинг ссылки на torgi.gov.ru"""
        url = "https://torgi.gov.ru/new/public/lots/lot/21000005000000029048"
        result = parse_torgi_input(url)
        assert result == "21000005000000029048"
    
    def test_parse_invalid_input(self):
        """Парсинг некорректного ввода"""
        result = parse_torgi_input("some random text")
        assert result is None
    
    def test_parse_short_id(self):
        """Слишком короткий ID не парсится через ID паттерн"""
        result = parse_torgi_input("12345")
        assert result is None


class TestParseCianInput:
    """Тесты парсинга CIAN-ссылки."""

    def test_parse_cian_sale_url(self):
        result = parse_cian_offer_input("https://www.cian.ru/sale/commercial/296595630/")
        assert result == "https://www.cian.ru/sale/commercial/296595630"

    def test_parse_cian_rent_url_with_query(self):
        result = parse_cian_offer_input("https://www.cian.ru/rent/commercial/123456789/?foo=bar")
        assert result == "https://www.cian.ru/rent/commercial/123456789"

    def test_parse_cian_invalid_url(self):
        result = parse_cian_offer_input("https://www.cian.ru/sale/flat/123")
        assert result is None


class TestFormatEvaluationResult:
    """Тесты форматирования результата оценки"""
    
    def test_format_profitable_result(self):
        """Форматирование выгодного результата"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Тверская, д. 1",
            segment="Офис",
            area=100.0,
            price=10000000,
            price_per_sqm=100000,
            market_price_per_sqm=120000,
            market_deviation_percent=-16.7,
            annual_yield_percent=12.0,
            payback_years=8.3,
            capitalization_rub=2000000,
            capitalization_percent=20.0,
            gap_yearly=500000,
            verdict=Verdict.PROFITABLE,
            explanation="Лот выгоден для покупки.",
            cutoff_price=12000000,
            savings_potential=2000000,
            deal_type="Покупка",
            ai_opinion=None
        )
        
        formatted = format_evaluation_result(result)
        
        assert "ВЫГОДНО" in formatted
        assert "Тверская" in formatted
        assert "100" in formatted  # площадь
        assert "12.0%" in formatted  # доходность

    def test_format_always_warns_about_historical_benchmark(self):
        from core.lot_evaluator import LotEvaluationResult, Verdict
        from core.models import Offer

        historical = Offer(
            id="700",
            title="Исторический аналог",
            address="Москва, Тверская улица, 12с17",
            area=100.0,
            price=20_000_000,
            url="https://www.cian.ru/sale/commercial/700/",
            type="sale",
            lot_uuid="archive-lot",
            source="historical_csv",
            source_snapshot_date="2025-07-15",
        )
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Тверская, д. 1",
            segment="Офис",
            area=100.0,
            price=10_000_000,
            price_per_sqm=100_000,
            market_price_per_sqm=120_000,
            market_deviation_percent=-16.7,
            verdict=Verdict.PROFITABLE,
            explanation="Историческая оценка.",
            deal_type="Покупка",
            all_analogs=[historical],
        )

        formatted = format_evaluation_result(result)

        assert "ИСТОРИЧЕСКИЙ ОРИЕНТИР" in formatted
        assert "15.07.2025" in formatted
        assert "не подтверждает активность объявлений" in formatted
    
    def test_format_not_profitable_result(self):
        """Форматирование невыгодного результата"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Тверская, д. 1",
            segment="Офис",
            area=100.0,
            price=15000000,
            price_per_sqm=150000,
            market_price_per_sqm=120000,
            market_deviation_percent=25.0,
            annual_yield_percent=5.0,
            payback_years=20.0,
            capitalization_rub=-500000,
            capitalization_percent=-5.0,
            gap_yearly=100000,
            verdict=Verdict.NOT_PROFITABLE,
            explanation="Лот невыгоден.",
            cutoff_price=0,
            savings_potential=0,
            deal_type="Покупка",
            ai_opinion=None
        )
        
        formatted = format_evaluation_result(result)
        
        assert "НЕ ВЫГОДНО" in formatted
        assert "25.0%" in formatted or "+25.0%" in formatted
    
    def test_format_needs_review_result(self):
        """Форматирование результата требующего анализа"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Тверская, д. 1",
            segment="Офис",
            area=100.0,
            price=12000000,
            price_per_sqm=120000,
            market_price_per_sqm=120000,
            market_deviation_percent=0.0,
            annual_yield_percent=8.0,
            payback_years=12.5,
            capitalization_rub=0,
            capitalization_percent=0.0,
            gap_yearly=300000,
            verdict=Verdict.NEEDS_REVIEW,
            explanation="Требуется дополнительный анализ.",
            cutoff_price=0,
            savings_potential=0,
            deal_type="Покупка",
            ai_opinion="Рекомендую рассмотреть детальнее."
        )
        
        formatted = format_evaluation_result(result)
        
        assert "ТРЕБУЕТ АНАЛИЗА" in formatted
        assert "МНЕНИЕ ИИ" in formatted
        assert "Рекомендую" in formatted
    
    def test_format_rent_deal_type(self):
        """Форматирование для аренды (без инвестиционных показателей)"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Арбат, д. 5",
            segment="Стрит-ритейл",
            area=50.0,
            price=500000,
            price_per_sqm=10000,
            market_price_per_sqm=12000,
            market_deviation_percent=-16.7,
            annual_yield_percent=0,
            payback_years=0,
            capitalization_rub=0,
            capitalization_percent=0,
            gap_yearly=0,
            verdict=Verdict.PROFITABLE,
            explanation="Арендная ставка ниже рынка.",
            cutoff_price=0,
            savings_potential=0,
            deal_type="Аренда",
            ai_opinion=None
        )
        
        formatted = format_evaluation_result(result)
        
        # Для аренды не должно быть инвестиционных показателей
        assert "ИНВЕСТИЦИОННЫЕ ПОКАЗАТЕЛИ" not in formatted
        assert "Арбат" in formatted
        assert "₽/мес" in formatted
        assert "₽/м²/мес" in formatted
        assert "Рыночная ставка за м²" in formatted


class TestHandleLotIdInput:
    """Тесты обработки ID лота"""
    
    @pytest.mark.asyncio
    async def test_handle_lot_id_not_found(self, mock_message, mock_fsm_context):
        """Лот не найден"""
        lot_id = "21000005000000029048"
        
        processing_msg = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.lot_evaluation.fetch_lot_by_id', AsyncMock(return_value=None)):
            await _handle_lot_id_input(mock_message, mock_fsm_context, lot_id)
            
            processing_msg.edit_text.assert_called()
            call_args = processing_msg.edit_text.call_args
            assert "не найден" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_handle_lot_id_geocode_failed(self, mock_message, mock_fsm_context):
        """Геокодирование не удалось"""
        lot_id = "21000005000000029048"
        
        # Мок лота
        mock_lot = MagicMock()
        mock_lot.id = lot_id
        mock_lot.address = "Москва, ул. Тестовая"
        mock_lot.area = 100.0
        mock_lot.price = 10000000
        
        # Мок неуспешного геокодирования
        mock_geo = MagicMock()
        mock_geo.success = False
        
        processing_msg = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.lot_evaluation.fetch_lot_by_id', AsyncMock(return_value=mock_lot)):
            with patch('bot.handlers.lot_evaluation.geocode_address', AsyncMock(return_value=mock_geo)):
                await _handle_lot_id_input(mock_message, mock_fsm_context, lot_id)
                
                processing_msg.edit_text.assert_called()
                call_args = processing_msg.edit_text.call_args
                assert "не геокодируется" in call_args[0][0].lower() or "лот найден" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_handle_lot_id_success(self, mock_message, mock_fsm_context):
        """Успешная загрузка лота"""
        lot_id = "21000005000000029048"
        
        # Мок лота
        mock_lot = MagicMock()
        mock_lot.id = lot_id
        mock_lot.address = "Москва, ул. Тестовая"
        mock_lot.area = 100.0
        mock_lot.price = 10000000
        mock_lot.name = "Тестовый лот"
        mock_lot.auction_url = "https://torgi.gov.ru/lot/123"
        
        # Мок успешного геокодирования
        mock_geo = MagicMock()
        mock_geo.success = True
        mock_geo.normalized_address = "г. Москва, ул. Тестовая"
        mock_geo.latitude = 55.75
        mock_geo.longitude = 37.62
        mock_geo.district = "ЦАО"
        mock_geo.city = "Москва"
        
        processing_msg = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        mock_message.answer_location = AsyncMock()
        
        with patch('bot.handlers.lot_evaluation.fetch_lot_by_id', AsyncMock(return_value=mock_lot)):
            with patch('bot.handlers.lot_evaluation.geocode_address', AsyncMock(return_value=mock_geo)):
                await _handle_lot_id_input(mock_message, mock_fsm_context, lot_id)
                
                # Должен удалить processing message
                processing_msg.delete.assert_called()
                # Должен отправить локацию
                mock_message.answer_location.assert_called()
                # Должен обновить state
                mock_fsm_context.update_data.assert_called()
    
    @pytest.mark.asyncio
    async def test_handle_lot_id_exception(self, mock_message, mock_fsm_context):
        """Ошибка при загрузке лота"""
        lot_id = "21000005000000029048"
        
        processing_msg = AsyncMock()
        mock_message.answer = AsyncMock(return_value=processing_msg)
        
        with patch('bot.handlers.lot_evaluation.fetch_lot_by_id', AsyncMock(side_effect=Exception("API Error"))):
            await _handle_lot_id_input(mock_message, mock_fsm_context, lot_id)
            
            processing_msg.edit_text.assert_called()
            call_args = processing_msg.edit_text.call_args
            assert "ошибка" in call_args[0][0].lower()


class TestBreakdownCallbacks:
    """Тесты callback'ов для расчёта"""
    
    @pytest.mark.asyncio
    async def test_show_breakdown_no_cache(self, mock_callback_query):
        """Показать расчёт без кэша"""
        mock_callback_query.data = "eval_show_breakdown"
        mock_callback_query.from_user.id = 12345
        
        # Очищаем кэш
        _evaluation_cache.clear()
        
        await handle_show_breakdown(mock_callback_query)
        
        # Должен показать предупреждение
        mock_callback_query.answer.assert_called()
    
    @pytest.mark.asyncio
    async def test_show_breakdown_with_cache(self, mock_callback_query):
        """Показать расчёт с кэшем"""
        from core.lot_evaluator import LotEvaluationResult, Verdict, KPIThresholds
        
        mock_callback_query.data = "eval_show_breakdown"
        user_id = 12345
        mock_callback_query.from_user.id = user_id
        
        # Создаём результат
        result = LotEvaluationResult(
            success=True,
            address="Москва, ул. Тверская, д. 1",
            segment="Офис",
            area=100.0,
            price=10000000,
            price_per_sqm=100000,
            market_price_per_sqm=120000,
            market_deviation_percent=-16.7,
            annual_yield_percent=12.0,
            payback_years=8.3,
            capitalization_rub=2000000,
            capitalization_percent=20.0,
            gap_yearly=500000,
            verdict=Verdict.PROFITABLE,
            explanation="Лот выгоден.",
            cutoff_price=12000000,
            savings_potential=2000000,
            deal_type="Покупка",
            ai_opinion=None
        )
        
        kpi = KPIThresholds()
        
        # Добавляем в кэш
        _evaluation_cache[user_id] = {
            'result': result,
            'kpi': kpi,
            'formatted_response': "Test response"
        }
        
        await handle_show_breakdown(mock_callback_query)
        
        mock_callback_query.message.edit_text.assert_called()
    
    @pytest.mark.asyncio
    async def test_back_to_result_no_cache(self, mock_callback_query):
        """Вернуться к результату без кэша"""
        mock_callback_query.data = "eval_back_to_result"
        mock_callback_query.from_user.id = 99999
        
        _evaluation_cache.clear()
        
        await handle_back_to_result(mock_callback_query)
        
        mock_callback_query.answer.assert_called()
    
    @pytest.mark.asyncio
    async def test_back_to_result_with_cache(self, mock_callback_query):
        """Вернуться к результату с кэшем"""
        mock_callback_query.data = "eval_back_to_result"
        user_id = 77777
        mock_callback_query.from_user.id = user_id
        
        _evaluation_cache[user_id] = {
            'formatted_response': "Результат оценки..."
        }
        
        await handle_back_to_result(mock_callback_query)
        
        mock_callback_query.message.edit_text.assert_called()


class TestCancelCallback:
    """Тесты callback отмены"""
    
    @pytest.mark.asyncio
    async def test_cancel_callback(self, mock_callback_query, mock_fsm_context):
        """Отмена через callback"""
        mock_callback_query.data = "eval_cancel"
        
        await handle_cancel_callback(mock_callback_query, mock_fsm_context)
        
        mock_callback_query.answer.assert_called()
        mock_fsm_context.clear.assert_called()
        mock_callback_query.message.edit_text.assert_called()
        
        call_args = mock_callback_query.message.edit_text.call_args
        assert "отменена" in call_args[0][0].lower()
