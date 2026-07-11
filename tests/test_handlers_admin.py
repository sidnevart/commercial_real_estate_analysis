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
    is_super_admin,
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
    handle_parser,
    handle_toggle_parser,
    handle_run_parser,
    handle_torgi_parser,
    handle_toggle_torgi_parser,
    handle_group_mode,
    handle_toggle_group_mode,
    handle_notifications,
    handle_toggle_notifications,
    handle_manage_admins,
    handle_list_admins,
    handle_add_admin_start,
    handle_add_admin_input,
    handle_remove_admin_start,
    handle_remove_admin_input,
    get_admin_main_keyboard,
    get_settings_keyboard,
    get_parser_keyboard,
    get_torgi_parser_keyboard,
    get_group_mode_keyboard,
    get_notifications_keyboard,
    get_admin_management_keyboard,
    add_admin,
    remove_admin,
    load_admins_from_file,
    save_admins_to_file,
    SUPER_ADMIN_ID,
    ADMIN_FILE,
)


@pytest.fixture(autouse=True)
def configured_super_admin(monkeypatch):
    """Give handler tests an explicit tenant owner without weakening prod defaults."""
    global SUPER_ADMIN_ID
    SUPER_ADMIN_ID = 764315256
    monkeypatch.setattr("bot.handlers.admin.SUPER_ADMIN_ID", SUPER_ADMIN_ID)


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
    
    def test_is_admin_empty_denies_all(self):
        """Без настроенных админов доступ закрыт"""
        with patch.dict(os.environ, {'ADMIN_IDS': ''}):
            with patch('bot.handlers.admin.CONFIG', {'admin_ids': []}):
                assert is_admin(999999) is False
    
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
                    assert "Панель управления" in call_args[0][0]
    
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
                await handle_parser(mock_callback_query)
                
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
                with patch('bot.handlers.admin.feature_flags') as mock_flags:
                    mock_flags.local_mode = False  # Не локальный режим
                    # Act
                    await handle_toggle_parser(mock_callback_query)
                    
                    # Assert - может вызываться несколько раз (callback.answer + show_alert)
                    assert mock_callback_query.answer.call_count >= 1
    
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

# =====================
# ДОПОЛНИТЕЛЬНЫЕ ТЕСТЫ ДЛЯ ПОВЫШЕНИЯ ПОКРЫТИЯ
# =====================


class TestSuperAdmin:
    """Тесты проверки супер-админа"""
    
    def test_is_super_admin_true(self):
        """Главный админ определяется корректно"""
        with patch("bot.handlers.admin.SUPER_ADMIN_ID", 123):
            assert is_super_admin(123) is True
    
    def test_is_super_admin_false(self):
        """Обычный пользователь не является супер-админом"""
        assert is_super_admin(123456789) is False


class TestAdminFileOperations:
    """Тесты работы с файлом админов"""
    
    def test_load_admins_from_file_not_exists(self):
        """Загрузка из несуществующего файла"""
        with patch('os.path.exists', return_value=False):
            result = load_admins_from_file()
            assert result == set()
    
    def test_load_admins_from_file_success(self):
        """Успешная загрузка из файла"""
        import json
        mock_data = {'admin_ids': [111, 222, 333]}
        
        with patch('os.path.exists', return_value=True):
            with patch('builtins.open', MagicMock(return_value=MagicMock(
                __enter__=lambda s: MagicMock(read=lambda: json.dumps(mock_data)),
                __exit__=lambda *a: None
            ))):
                with patch('json.load', return_value=mock_data):
                    result = load_admins_from_file()
                    assert 111 in result
                    assert 222 in result
                    assert 333 in result
    
    def test_load_admins_from_file_exception(self):
        """Обработка ошибки при загрузке"""
        with patch('os.path.exists', return_value=True):
            with patch('builtins.open', side_effect=Exception("File error")):
                result = load_admins_from_file()
                assert result == set()
    
    def test_save_admins_to_file_success(self):
        """Успешное сохранение в файл"""
        admin_ids = {111, 222}
        
        mock_file = MagicMock()
        with patch('os.makedirs'):
            with patch('builtins.open', return_value=mock_file):
                mock_file.__enter__ = MagicMock(return_value=mock_file)
                mock_file.__exit__ = MagicMock(return_value=False)
                
                # Should not raise
                save_admins_to_file(admin_ids)
    
    def test_save_admins_to_file_exception(self):
        """Обработка ошибки при сохранении"""
        admin_ids = {111}
        
        with patch('os.makedirs', side_effect=Exception("Dir error")):
            # Should not raise, just log error
            save_admins_to_file(admin_ids)


class TestAddRemoveAdmin:
    """Тесты добавления/удаления админов"""
    
    def test_add_admin_success(self):
        """Успешное добавление админа"""
        with patch('bot.handlers.admin.get_admin_ids', return_value=set()):
            with patch('bot.handlers.admin.save_admins_to_file'):
                result = add_admin(12345)
                assert result is True
    
    def test_add_admin_already_exists(self):
        """Попытка добавить существующего админа"""
        with patch('bot.handlers.admin.get_admin_ids', return_value={12345}):
            with patch('bot.handlers.admin.save_admins_to_file'):
                result = add_admin(12345)
                assert result is False
    
    def test_remove_admin_success(self):
        """Успешное удаление админа"""
        with patch('bot.handlers.admin.get_admin_ids', return_value={12345}):
            with patch('bot.handlers.admin.save_admins_to_file'):
                result = remove_admin(12345)
                assert result is True
    
    def test_remove_admin_not_exists(self):
        """Попытка удалить несуществующего админа"""
        with patch('bot.handlers.admin.get_admin_ids', return_value=set()):
            with patch('bot.handlers.admin.save_admins_to_file'):
                result = remove_admin(12345)
                assert result is False


class TestTorgiParserHandlers:
    """Тесты хэндлеров парсера торгов"""
    
    @pytest.mark.asyncio
    async def test_torgi_parser_menu_authorized(self, mock_callback_query):
        """Меню парсера торгов для авторизованного пользователя"""
        mock_callback_query.data = "admin_torgi_parser"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.torgi_parser_enabled = True
                mock_flags.local_mode = False
                
                await handle_torgi_parser(mock_callback_query)
                
                mock_callback_query.answer.assert_called()
                mock_callback_query.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_torgi_parser_menu_local_mode(self, mock_callback_query):
        """Меню парсера торгов в локальном режиме"""
        mock_callback_query.data = "admin_torgi_parser"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.torgi_parser_enabled = False
                mock_flags.local_mode = True
                
                await handle_torgi_parser(mock_callback_query)
                
                call_args = mock_callback_query.message.edit_text.call_args
                assert "Локальный режим" in call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_toggle_torgi_parser_authorized(self, mock_callback_query):
        """Переключение парсера торгов"""
        mock_callback_query.data = "admin_toggle_torgi_parser"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.torgi_parser_enabled = False
                mock_flags.local_mode = False
                
                await handle_toggle_torgi_parser(mock_callback_query)
                
                mock_flags.set_flag.assert_called_with('torgi_parser_enabled', True)
    
    @pytest.mark.asyncio
    async def test_toggle_torgi_parser_local_mode(self, mock_callback_query):
        """Попытка переключить парсер в локальном режиме"""
        mock_callback_query.data = "admin_toggle_torgi_parser"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.local_mode = True
                
                await handle_toggle_torgi_parser(mock_callback_query)
                
                # Должен показать предупреждение
                assert any(
                    "локальном режиме" in str(call).lower()
                    for call in mock_callback_query.answer.call_args_list
                )


class TestGroupModeHandlers:
    """Тесты хэндлеров режима групп"""
    
    @pytest.mark.asyncio
    async def test_group_mode_menu_authorized(self, mock_callback_query):
        """Меню режима групп для авторизованного пользователя"""
        mock_callback_query.data = "admin_group_mode"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.group_mode_enabled = True
                
                await handle_group_mode(mock_callback_query)
                
                mock_callback_query.message.edit_text.assert_called_once()
                call_args = mock_callback_query.message.edit_text.call_args
                assert "группах" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_toggle_group_mode_authorized(self, mock_callback_query):
        """Переключение режима групп"""
        mock_callback_query.data = "admin_toggle_group_mode"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.group_mode_enabled = False
                
                await handle_toggle_group_mode(mock_callback_query)
                
                mock_flags.set_flag.assert_called_with('group_mode_enabled', True)


class TestNotificationsHandlers:
    """Тесты хэндлеров уведомлений"""
    
    @pytest.mark.asyncio
    async def test_notifications_menu_authorized(self, mock_callback_query):
        """Меню уведомлений для авторизованного пользователя"""
        mock_callback_query.data = "admin_notifications"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.notifications_enabled = True
                
                await handle_notifications(mock_callback_query)
                
                mock_callback_query.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_toggle_notifications_authorized(self, mock_callback_query):
        """Переключение уведомлений"""
        mock_callback_query.data = "admin_toggle_notifications"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.notifications_enabled = False
                
                await handle_toggle_notifications(mock_callback_query)
                
                mock_flags.set_flag.assert_called_with('notifications_enabled', True)


class TestAdminManagement:
    """Тесты управления админами"""
    
    @pytest.mark.asyncio
    async def test_manage_admins_super_admin(self, mock_callback_query):
        """Меню управления админами для супер-админа"""
        mock_callback_query.data = "admin_manage_admins"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.get_admin_ids', return_value={SUPER_ADMIN_ID, 123}):
            await handle_manage_admins(mock_callback_query)
            
            mock_callback_query.message.edit_text.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_manage_admins_not_super_admin(self, mock_callback_query):
        """Попытка управления админами не супер-админом"""
        mock_callback_query.data = "admin_manage_admins"
        mock_callback_query.from_user.id = 999999
        
        await handle_manage_admins(mock_callback_query)
        
        # Должен показать ошибку доступа
        assert mock_callback_query.answer.called
    
    @pytest.mark.asyncio
    async def test_list_admins_super_admin(self, mock_callback_query):
        """Список админов для супер-админа"""
        mock_callback_query.data = "admin_list_admins"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.get_admin_ids', return_value={SUPER_ADMIN_ID, 111, 222}):
            await handle_list_admins(mock_callback_query)
            
            mock_callback_query.message.edit_text.assert_called_once()
            call_args = mock_callback_query.message.edit_text.call_args
            assert "111" in call_args[0][0] or "222" in call_args[0][0]
    
    @pytest.mark.asyncio
    async def test_add_admin_start_super_admin(self, mock_callback_query, mock_fsm_context):
        """Начало добавления админа"""
        mock_callback_query.data = "admin_add_admin"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        await handle_add_admin_start(mock_callback_query, mock_fsm_context)
        
        mock_callback_query.message.edit_text.assert_called_once()
        mock_fsm_context.set_state.assert_called_with(AdminStates.adding_admin)
    
    @pytest.mark.asyncio
    async def test_add_admin_input_success(self, mock_message, mock_fsm_context):
        """Успешное добавление админа"""
        mock_message.text = "12345"
        
        with patch('bot.handlers.admin.add_admin', return_value=True):
            await handle_add_admin_input(mock_message, mock_fsm_context)
            
            mock_message.answer.assert_called()
            mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_add_admin_input_already_exists(self, mock_message, mock_fsm_context):
        """Попытка добавить существующего админа"""
        mock_message.text = "12345"
        
        with patch('bot.handlers.admin.add_admin', return_value=False):
            await handle_add_admin_input(mock_message, mock_fsm_context)
            
            call_args = mock_message.answer.call_args
            assert "уже" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_add_admin_input_cancel(self, mock_message, mock_fsm_context):
        """Отмена добавления админа"""
        mock_message.text = "/cancel"
        
        await handle_add_admin_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_add_admin_input_invalid(self, mock_message, mock_fsm_context):
        """Неверный формат ID"""
        mock_message.text = "not_a_number"
        
        await handle_add_admin_input(mock_message, mock_fsm_context)
        
        call_args = mock_message.answer.call_args
        assert "числовой" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_remove_admin_start_super_admin(self, mock_callback_query, mock_fsm_context):
        """Начало удаления админа"""
        mock_callback_query.data = "admin_remove_admin"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.get_admin_ids', return_value={SUPER_ADMIN_ID, 111}):
            await handle_remove_admin_start(mock_callback_query, mock_fsm_context)
            
            mock_callback_query.message.edit_text.assert_called_once()
            mock_fsm_context.set_state.assert_called_with(AdminStates.removing_admin)
    
    @pytest.mark.asyncio
    async def test_remove_admin_input_success(self, mock_message, mock_fsm_context):
        """Успешное удаление админа"""
        mock_message.text = "12345"
        
        with patch('bot.handlers.admin.remove_admin', return_value=True):
            await handle_remove_admin_input(mock_message, mock_fsm_context)
            
            mock_message.answer.assert_called()
            mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_remove_admin_input_not_exists(self, mock_message, mock_fsm_context):
        """Попытка удалить несуществующего админа"""
        mock_message.text = "12345"
        
        with patch('bot.handlers.admin.remove_admin', return_value=False):
            await handle_remove_admin_input(mock_message, mock_fsm_context)
            
            call_args = mock_message.answer.call_args
            assert "не является" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_remove_admin_input_super_admin_protected(self, mock_message, mock_fsm_context):
        """Нельзя удалить супер-админа"""
        mock_message.text = str(SUPER_ADMIN_ID)
        
        await handle_remove_admin_input(mock_message, mock_fsm_context)
        
        call_args = mock_message.answer.call_args
        assert "нельзя" in call_args[0][0].lower()
    
    @pytest.mark.asyncio
    async def test_remove_admin_input_cancel(self, mock_message, mock_fsm_context):
        """Отмена удаления админа"""
        mock_message.text = "/cancel"
        
        await handle_remove_admin_input(mock_message, mock_fsm_context)
        
        mock_fsm_context.clear.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_remove_admin_input_invalid(self, mock_message, mock_fsm_context):
        """Неверный формат ID при удалении"""
        mock_message.text = "not_a_number"
        
        await handle_remove_admin_input(mock_message, mock_fsm_context)
        
        call_args = mock_message.answer.call_args
        assert "числовой" in call_args[0][0].lower()


class TestAdditionalKeyboards:
    """Тесты дополнительных клавиатур"""
    
    def test_torgi_parser_keyboard_enabled(self):
        """Клавиатура парсера торгов (включён)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.torgi_parser_enabled = True
            
            keyboard = get_torgi_parser_keyboard()
            
            assert keyboard is not None
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Выключить" in text for text in button_texts)
    
    def test_torgi_parser_keyboard_disabled(self):
        """Клавиатура парсера торгов (выключен)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.torgi_parser_enabled = False
            
            keyboard = get_torgi_parser_keyboard()
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Включить" in text for text in button_texts)
    
    def test_group_mode_keyboard_enabled(self):
        """Клавиатура режима групп (включён)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.group_mode_enabled = True
            
            keyboard = get_group_mode_keyboard()
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Выключить" in text for text in button_texts)
    
    def test_group_mode_keyboard_disabled(self):
        """Клавиатура режима групп (выключен)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.group_mode_enabled = False
            
            keyboard = get_group_mode_keyboard()
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Включить" in text for text in button_texts)
    
    def test_notifications_keyboard_enabled(self):
        """Клавиатура уведомлений (включены)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.notifications_enabled = True
            
            keyboard = get_notifications_keyboard()
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Выключить" in text for text in button_texts)
    
    def test_notifications_keyboard_disabled(self):
        """Клавиатура уведомлений (выключены)"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.notifications_enabled = False
            
            keyboard = get_notifications_keyboard()
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("Включить" in text for text in button_texts)
    
    def test_admin_management_keyboard(self):
        """Клавиатура управления админами"""
        keyboard = get_admin_management_keyboard()
        
        assert keyboard is not None
        assert len(keyboard.inline_keyboard) >= 3
        
        button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
        assert any("Список" in text for text in button_texts)
        assert any("Добавить" in text for text in button_texts)
        assert any("Удалить" in text for text in button_texts)
    
    def test_admin_main_keyboard_for_super_admin(self):
        """Главная клавиатура для супер-админа включает управление админами"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = True
            mock_flags.torgi_parser_enabled = True
            mock_flags.notifications_enabled = True
            mock_flags.group_mode_enabled = True
            
            keyboard = get_admin_main_keyboard(user_id=SUPER_ADMIN_ID)
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            assert any("админ" in text.lower() for text in button_texts)
    
    def test_admin_main_keyboard_for_regular_admin(self):
        """Главная клавиатура для обычного админа не включает управление админами"""
        with patch('bot.handlers.admin.feature_flags') as mock_flags:
            mock_flags.parser_enabled = True
            mock_flags.torgi_parser_enabled = True
            mock_flags.notifications_enabled = True
            mock_flags.group_mode_enabled = True
            
            keyboard = get_admin_main_keyboard(user_id=999999)
            
            button_texts = [btn.text for row in keyboard.inline_keyboard for btn in row]
            # Для обычного админа не должно быть кнопки управления админами
            assert not any("Управление админами" in text for text in button_texts)


class TestRunParserHandler:
    """Тесты ручного запуска парсера"""
    
    @pytest.mark.asyncio
    async def test_run_parser_local_mode(self, mock_callback_query):
        """Запуск парсера в локальном режиме должен быть недоступен"""
        mock_callback_query.data = "admin_run_parser"
        mock_callback_query.from_user.id = SUPER_ADMIN_ID
        
        with patch('bot.handlers.admin.is_admin', return_value=True):
            with patch('bot.handlers.admin.feature_flags') as mock_flags:
                mock_flags.local_mode = True
                
                await handle_run_parser(mock_callback_query)
                
                # Должно показать предупреждение о локальном режиме
                assert any(
                    "локальном" in str(call).lower()
                    for call in mock_callback_query.answer.call_args_list
                )
