"""
Тесты для bot/handlers/admin.py

Покрытие:
- Авторизация админа
- Команда /admin
- Управление настройками
- Управление парсером
- Feature flags
- Защита от неавторизованного доступа
"""

import pytest
import os
from unittest.mock import patch, AsyncMock, MagicMock

from bot.handlers.admin import (
    AdminStates,
    cmd_admin,
    is_admin,
    get_admin_ids,
    handle_admin_close,
    handle_back_to_main,
    handle_stats,
    handle_settings,
    handle_edit_radius,
    handle_radius_input,
    handle_edit_yield,
    handle_yield_input,
    handle_edit_capitalization,
    handle_capitalization_input,
    handle_parser_menu,
    handle_toggle_parser,
    handle_run_parser,
    handle_reload_flags,
    get_admin_main_keyboard,
    get_settings_keyboard,
    get_parser_keyboard,
)


class TestAdminAuthorization:
    """Тесты авторизации"""
    
    def test_is_admin_with_env_var(self):
        """Проверка админа через env variable"""
        with patch.dict(os.environ, {'ADMIN_IDS': '123,456,789'}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': []}):
                admin_ids = get_admin_ids()
                
                assert 123 in admin_ids
                assert 456 in admin_ids
                assert 789 in admin_ids
    
    def test_is_admin_with_config(self):
        """Проверка админа через config"""
        with patch.dict(os.environ, {'ADMIN_IDS': ''}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': [111, 222]}):
                admin_ids = get_admin_ids()
                
                assert 111 in admin_ids
                assert 222 in admin_ids
    
    def test_is_admin_combined(self):
        """Комбинация env и config"""
        with patch.dict(os.environ, {'ADMIN_IDS': '100'}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': [200]}):
                admin_ids = get_admin_ids()
                
                assert 100 in admin_ids
                assert 200 in admin_ids
    
    def test_is_admin_empty_allows_all(self):
        """Без настроенных админов разрешён доступ всем"""
        with patch.dict(os.environ, {'ADMIN_IDS': ''}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': []}):
                # Должен вернуть True для любого ID
                assert is_admin(999999)
    
    def test_is_admin_returns_true_for_admin(self):
        """Админ идентифицируется корректно"""
        with patch.dict(os.environ, {'ADMIN_IDS': '764315256'}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': []}):
                assert is_admin(764315256) is True
    
    def test_is_admin_returns_false_for_non_admin(self):
        """Не-админ идентифицируется корректно"""
        with patch.dict(os.environ, {'ADMIN_IDS': '764315256'}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': []}):
                assert is_admin(123456789) is False


class TestAdminCommand:
    """Тесты команды /admin"""
    
    @pytest.mark.asyncio
    async def test_admin_command_authorized(self, mock_message, mock_fsm_context):
        """Команда /admin для авторизованного пользователя"""
        # Arrange
        mock_message.text = "/admin"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.parser_enabled = True
                mock_flags.scheduler_enabled = True
                mock_flags.gpt_enabled = True
                mock_flags.local_mode = False
                
                with patch('bot.handlers.admin.CONFIG', {
                    'area_search_radius': 5,
                    'market_yield_threshold': 10,
                    'min_capitalization_percent': 10
                }):
                    # Act
                    await cmd_admin(mock_message, mock_fsm_context)
                    
                    # Assert
                    mock_fsm_context.clear.assert_called_once()
                    mock_message.answer.assert_called_once()
                    
                    call_args = mock_message.answer.call_args
                    assert "Панель администратора" in call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_admin_command_unauthorized(self, mock_message, mock_fsm_context):
        """Команда /admin для неавторизованного пользователя"""
        # Arrange
        mock_message.text = "/admin"
        mock_message.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await cmd_admin(mock_message, mock_fsm_context)
            
            # Assert
            mock_message.answer.assert_called_once()
            call_args = mock_message.answer.call_args
            assert "нет доступа" in call_args[0][0].lower()


class TestAdminClose:
    """Тесты закрытия админ-панели"""
    
    @pytest.mark.asyncio
    async def test_close_panel(self, mock_callback_query):
        """Закрытие панели"""
        # Arrange
        mock_callback_query.data = "admin_close"
        
        # Act
        await handle_admin_close(mock_callback_query)
        
        # Assert
        mock_callback_query.answer.assert_called_once()
        mock_callback_query.message.delete.assert_called_once()


class TestBackToMain:
    """Тесты кнопки назад"""
    
    @pytest.mark.asyncio
    async def test_back_to_main(self, mock_callback_query, mock_fsm_context):
        """Возврат в главное меню"""
        # Arrange
        mock_callback_query.data = "admin_back_main"
        
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = True
            
            # Act
            await handle_back_to_main(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_callback_query.answer.assert_called_once()
            mock_fsm_context.clear.assert_called_once()
            mock_callback_query.message.edit_text.assert_called_once()


class TestAdminStats:
    """Тесты статистики"""
    
    @pytest.mark.asyncio
    async def test_stats_authorized(self, mock_callback_query):
        """Статистика для авторизованного пользователя"""
        # Arrange
        mock_callback_query.data = "admin_stats"
        mock_callback_query.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            # Мокаем dedup_db
            mock_stats = {'total_lots': 100, 'total_offers': 500}
            
            with patch('core.deduplication_db.dedup_db') as mock_db:
                mock_db.get_stats.return_value = mock_stats
                
                with patch('bot.handlers.admin.feature_flags') as mock_flags:
                    mock_flags.get_all.return_value = {
                        'parser_enabled': True,
                        'gpt_enabled': False
                    }
                    
                    # Act
                    await handle_stats(mock_callback_query)
                    
                    # Assert
                    mock_callback_query.answer.assert_called_once()
                    mock_callback_query.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_stats_unauthorized(self, mock_callback_query):
        """Статистика для неавторизованного пользователя"""
        # Arrange
        mock_callback_query.data = "admin_stats"
        mock_callback_query.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await handle_stats(mock_callback_query)
            
            # Assert
            # Должен показать ошибку доступа
            mock_callback_query.answer.assert_called()


class TestAdminSettings:
    """Тесты настроек"""
    
    @pytest.mark.asyncio
    async def test_settings_menu(self, mock_callback_query):
        """Меню настроек"""
        # Arrange
        mock_callback_query.data = "admin_settings"
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            # Act
            await handle_settings(mock_callback_query)
            
            # Assert
            mock_callback_query.answer.assert_called_once()
            mock_callback_query.message.edit_text.assert_called_once()
            
            call_args = mock_callback_query.message.edit_text.call_args
            assert "Настройки" in call_args[0][0]


class TestEditRadius:
    """Тесты изменения радиуса"""
    
    @pytest.mark.asyncio
    async def test_edit_radius_start(self, mock_callback_query, mock_fsm_context):
        """Начало редактирования радиуса"""
        # Arrange
        mock_callback_query.data = "admin_edit_radius"
        
        with patch('bot.handlers.admin.CONFIG', {'area_search_radius': 5}):
            # Act
            await handle_edit_radius(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_callback_query.answer.assert_called_once()
            mock_fsm_context.set_state.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_radius_input_valid(self, mock_message, mock_fsm_context):
        """Корректный ввод радиуса"""
        # Arrange
        mock_message.text = "10"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_radius_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('area_search_radius', 10.0)
                mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_radius_input_with_comma(self, mock_message, mock_fsm_context):
        """Радиус с запятой"""
        # Arrange
        mock_message.text = "7,5"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_radius_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('area_search_radius', 7.5)
    
    @pytest.mark.asyncio
    async def test_radius_input_invalid(self, mock_message, mock_fsm_context):
        """Некорректный радиус"""
        # Arrange
        mock_message.text = "abc"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            # Act
            await handle_radius_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_message.answer.assert_called_once()
            mock_fsm_context.clear.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_radius_input_out_of_range(self, mock_message, mock_fsm_context):
        """Радиус вне диапазона"""
        # Arrange
        mock_message.text = "100"  # > 50
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            # Act
            await handle_radius_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.clear.assert_not_called()


class TestEditYield:
    """Тесты изменения порога доходности"""
    
    @pytest.mark.asyncio
    async def test_edit_yield_start(self, mock_callback_query, mock_fsm_context):
        """Начало редактирования доходности"""
        # Arrange
        mock_callback_query.data = "admin_edit_yield"
        
        with patch('bot.handlers.admin.CONFIG', {'market_yield_threshold': 10}):
            # Act
            await handle_edit_yield(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_fsm_context.set_state.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_yield_input_valid(self, mock_message, mock_fsm_context):
        """Корректный ввод доходности"""
        # Arrange
        mock_message.text = "15"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_yield_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('market_yield_threshold', 15.0)
    
    @pytest.mark.asyncio
    async def test_yield_input_with_percent(self, mock_message, mock_fsm_context):
        """Доходность с символом %"""
        # Arrange
        mock_message.text = "12%"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_yield_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('market_yield_threshold', 12.0)


class TestEditCapitalization:
    """Тесты изменения порога капитализации"""
    
    @pytest.mark.asyncio
    async def test_edit_cap_start(self, mock_callback_query, mock_fsm_context):
        """Начало редактирования капитализации"""
        # Arrange
        mock_callback_query.data = "admin_edit_capitalization"
        
        with patch('bot.handlers.admin.CONFIG', {'min_capitalization_percent': 10}):
            # Act
            await handle_edit_capitalization(mock_callback_query, mock_fsm_context)
            
            # Assert
            mock_fsm_context.set_state.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_cap_input_valid(self, mock_message, mock_fsm_context):
        """Корректный ввод капитализации"""
        # Arrange
        mock_message.text = "8"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_capitalization_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('min_capitalization_percent', 8.0)
    
    @pytest.mark.asyncio
    async def test_cap_input_negative(self, mock_message, mock_fsm_context):
        """Отрицательная капитализация (допустимо)"""
        # Arrange
        mock_message.text = "-10"
        mock_message.from_user.id = 764315256
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.update_config') as mock_update:
                # Act
                await handle_capitalization_input(mock_message, mock_fsm_context)
                
                # Assert
                mock_update.assert_called_once_with('min_capitalization_percent', -10.0)


class TestParserManagement:
    """Тесты управления парсером"""
    
    @pytest.mark.asyncio
    async def test_parser_menu(self, mock_callback_query):
        """Меню парсера"""
        # Arrange
        mock_callback_query.data = "admin_parser"
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.parser_enabled = True
                
                # Act
                await handle_parser_menu(mock_callback_query)
                
                # Assert
                mock_callback_query.answer.assert_called_once()
                mock_callback_query.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_toggle_parser(self, mock_callback_query):
        """Переключение парсера"""
        # Arrange
        mock_callback_query.data = "admin_toggle_parser"
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.toggle_parser', return_value=False):
                # Act
                await handle_toggle_parser(mock_callback_query)
                
                # Assert
                mock_callback_query.answer.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_toggle_parser_unauthorized(self, mock_callback_query):
        """Переключение парсера без авторизации"""
        # Arrange
        mock_callback_query.data = "admin_toggle_parser"
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await handle_toggle_parser(mock_callback_query)
            
            # Assert
            mock_callback_query.answer.assert_called()


class TestFeatureFlagsReload:
    """Тесты перезагрузки флагов"""
    
    @pytest.mark.asyncio
    async def test_reload_flags(self, mock_callback_query):
        """Перезагрузка флагов"""
        # Arrange
        mock_callback_query.data = "admin_reload_flags"
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.get_all.return_value = {
                    'parser_enabled': True,
                    'gpt_enabled': False
                }
                
                # Act
                await handle_reload_flags(mock_callback_query)
                
                # Assert
                mock_flags.reload.assert_called_once()
                mock_callback_query.message.edit_text.assert_called_once()


class TestKeyboards:
    """Тесты клавиатур"""
    
    def test_admin_main_keyboard(self):
        """Главная клавиатура админки"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = True
            
            keyboard = get_admin_main_keyboard()
            
            assert keyboard is not None
            assert len(keyboard.inline_keyboard) >= 4
    
    def test_settings_keyboard(self):
        """Клавиатура настроек"""
        with patch('bot.handlers.admin.CONFIG', {
            'area_search_radius': 5,
            'market_yield_threshold': 10,
            'min_capitalization_percent': 10
        }):
            keyboard = get_settings_keyboard()
            
            assert keyboard is not None
            assert len(keyboard.inline_keyboard) >= 3
    
    def test_parser_keyboard_enabled(self):
        """Клавиатура парсера (включён)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = True
            
            keyboard = get_parser_keyboard()
            
            assert keyboard is not None
            # Проверяем что есть кнопка "Выключить"
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Выключить" in text for text in button_texts)
    
    def test_parser_keyboard_disabled(self):
        """Клавиатура парсера (выключен)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = False
            
            keyboard = get_parser_keyboard()
            
            assert keyboard is not None
            # Проверяем что есть кнопка "Включить"
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Включить" in text for text in button_texts)


class TestSecurityChecks:
    """Тесты безопасности"""
    
    @pytest.mark.asyncio
    async def test_radius_input_unauthorized_clears_state(self, mock_message, mock_fsm_context):
        """Неавторизованный ввод очищает состояние"""
        # Arrange
        mock_message.text = "10"
        mock_message.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await handle_radius_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_yield_input_unauthorized_clears_state(self, mock_message, mock_fsm_context):
        """Неавторизованный ввод доходности очищает состояние"""
        # Arrange
        mock_message.text = "15"
        mock_message.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await handle_yield_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_cap_input_unauthorized_clears_state(self, mock_message, mock_fsm_context):
        """Неавторизованный ввод капитализации очищает состояние"""
        # Arrange
        mock_message.text = "8"
        mock_message.from_user.id = 999999
        
        with patch('bot.handlers.admin.is_admin', return_value=False):
            # Act
            await handle_capitalization_input(mock_message, mock_fsm_context)
            
            # Assert
            mock_fsm_context.clear.assert_called_once()
