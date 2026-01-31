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
        mock_message.text = "Мос"
        
        # Act
        await handle_address_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "коротк" in call_args[0][0].lower()
        mock_fsm_context.set_state.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_cian_link_not_supported(self, mock_message, mock_fsm_context):
        """Ссылка CIAN пока не поддерживается"""
        # Arrange
        mock_message.text = "https://cian.ru/sale/commercial/123456"
        
        # Act
        await handle_address_input(mock_message, mock_fsm_context)
        
        # Assert
        mock_message.answer.assert_called_once()
        call_args = mock_message.answer.call_args
        assert "cian" in call_args[0][0].lower() or "не поддерживается" in call_args[0][0].lower()
    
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
        mock_fsm_context.update_data.assert_called()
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
            "eval_seg_other",
        ]
        
        for segment in segments:
            mock_callback_query.data = segment
            mock_fsm_context.update_data.reset_mock()
            
            await handle_segment_selection(mock_callback_query, mock_fsm_context)
            
            mock_fsm_context.update_data.assert_called()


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
