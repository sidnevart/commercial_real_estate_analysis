"""
Тесты для bot/handlers/admin.py
"""

import pytest
import os
import tempfile
import json
from unittest.mock import patch, MagicMock, AsyncMock


class TestAdminHelpers:
    """Тесты helper функций"""
    
    def test_is_super_admin_true(self):
        """Тест - супер-админ"""
        from bot.handlers.admin import is_super_admin

        with patch("bot.handlers.admin.SUPER_ADMIN_ID", 123):
            result = is_super_admin(123)
        
        assert result is True
    
    def test_is_super_admin_false(self):
        """Тест - не супер-админ"""
        from bot.handlers.admin import is_super_admin
        
        result = is_super_admin(999999)
        
        assert result is False
    
    def test_get_admin_ids_returns_set(self):
        """Тест что возвращается set"""
        from bot.handlers.admin import get_admin_ids
        
        result = get_admin_ids()
        
        assert isinstance(result, set)
    
    def test_get_admin_ids_from_env(self):
        """Тест загрузки админов из env"""
        from bot.handlers.admin import get_admin_ids
        
        with patch.dict(os.environ, {'ADMIN_IDS': '123,456,789'}):
            result = get_admin_ids()
            
            assert 123 in result
            assert 456 in result
            assert 789 in result
    
    def test_get_admin_ids_invalid_env(self):
        """Тест с невалидными значениями в env"""
        from bot.handlers.admin import get_admin_ids
        
        with patch.dict(os.environ, {'ADMIN_IDS': '123,invalid,456'}):
            result = get_admin_ids()
            
            # Валидные ID должны быть
            assert 123 in result
            assert 456 in result


class TestIsAdmin:
    """Тесты проверки админов"""
    
    def test_is_admin_in_list(self):
        """Тест - пользователь в списке админов"""
        from bot.handlers.admin import is_admin
        
        with patch('bot.handlers.admin.get_admin_ids', return_value={123, 456}):
            result = is_admin(123)
            
            assert result is True
    
    def test_is_admin_not_in_list(self):
        """Тест - пользователь не в списке админов"""
        from bot.handlers.admin import is_admin
        
        with patch('bot.handlers.admin.get_admin_ids', return_value={123, 456}):
            result = is_admin(999)
            
            assert result is False
    
    def test_is_admin_empty_list_denies_all(self):
        """Тест - пустой список закрывает админ-панель"""
        from bot.handlers.admin import is_admin
        
        with patch('bot.handlers.admin.get_admin_ids', return_value=set()):
            result = is_admin(999)
            
            assert result is False


class TestLoadAdminsFromFile:
    """Тесты загрузки админов из файла"""
    
    def test_load_admins_file_not_exists(self):
        """Тест когда файла нет"""
        from bot.handlers.admin import load_admins_from_file
        
        with patch('os.path.exists', return_value=False):
            result = load_admins_from_file()
            
            assert result == set()
    
    def test_load_admins_from_valid_file(self):
        """Тест загрузки из валидного файла"""
        from bot.handlers.admin import load_admins_from_file
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump({'admin_ids': [111, 222, 333]}, f)
            temp_path = f.name
        
        try:
            with patch('bot.handlers.admin.ADMIN_FILE', temp_path):
                result = load_admins_from_file()
                
                assert 111 in result
                assert 222 in result
                assert 333 in result
        finally:
            os.unlink(temp_path)
    
    def test_load_admins_invalid_json(self):
        """Тест с невалидным JSON"""
        from bot.handlers.admin import load_admins_from_file
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            f.write('invalid json{{{')
            temp_path = f.name
        
        try:
            with patch('bot.handlers.admin.ADMIN_FILE', temp_path):
                result = load_admins_from_file()
                
                assert result == set()
        finally:
            os.unlink(temp_path)


class TestSaveAdminsToFile:
    """Тесты сохранения админов в файл"""
    
    def test_save_admins_creates_file(self):
        """Тест что файл создаётся"""
        from bot.handlers.admin import save_admins_to_file
        
        with tempfile.TemporaryDirectory() as tmpdir:
            temp_path = os.path.join(tmpdir, 'admins.json')
            
            with patch('bot.handlers.admin.ADMIN_FILE', temp_path):
                save_admins_to_file({111, 222})
                
                assert os.path.exists(temp_path)
                
                with open(temp_path, 'r') as f:
                    data = json.load(f)
                    assert 111 in data['admin_ids']
                    assert 222 in data['admin_ids']


class TestAdminStates:
    """Тесты FSM состояний"""
    
    def test_admin_states_exist(self):
        """Тест что состояния существуют"""
        from bot.handlers.admin import AdminStates
        
        assert hasattr(AdminStates, 'editing_radius')
        assert hasattr(AdminStates, 'editing_yield')
        assert hasattr(AdminStates, 'editing_capitalization')
        assert hasattr(AdminStates, 'adding_admin')
        assert hasattr(AdminStates, 'removing_admin')


class TestAdminRouter:
    """Тесты роутера"""
    
    def test_admin_router_exists(self):
        """Тест что роутер существует"""
        from bot.handlers.admin import admin_router
        
        assert admin_router is not None
        assert admin_router.name == "admin"


class TestConstants:
    """Тесты констант"""
    
    def test_super_admin_id_defined(self):
        """SUPER_ADMIN_ID безопасно отключён без env"""
        from bot.handlers.admin import SUPER_ADMIN_ID

        assert isinstance(SUPER_ADMIN_ID, int)
        assert SUPER_ADMIN_ID >= 0
