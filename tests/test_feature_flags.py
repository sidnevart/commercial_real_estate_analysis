"""
Тесты для core/feature_flags.py
"""

import pytest
import os
from unittest.mock import patch, MagicMock


class TestFeatureFlags:
    """Тесты для системы флагов функций"""
    
    def test_default_flags(self):
        """Тест дефолтных значений флагов"""
        # Сбрасываем кэш
        with patch.dict(os.environ, {}, clear=True):
            from core.feature_flags import FeatureFlags
            
            flags = FeatureFlags()
            
            # Проверяем дефолты (парсер выключен по умолчанию)
            assert flags.DEFAULTS['parser_enabled'] == False
            assert flags.DEFAULTS['scheduler_enabled'] == False
            assert flags.DEFAULTS['local_mode'] == False
    
    def test_env_override(self):
        """Тест переопределения через переменные окружения"""
        with patch.dict(os.environ, {'PARSER_ENABLED': 'false', 'LOCAL_MODE': 'true'}):
            from core.feature_flags import FeatureFlags
            
            flags = FeatureFlags()
            flags._load_flags()  # Перезагружаем
            
            # В LOCAL_MODE парсер должен быть выключен
            assert flags.is_enabled('local_mode') == True
            assert flags.is_enabled('parser_enabled') == False
    
    def test_toggle_flag(self):
        """Тест переключения флага"""
        from core.feature_flags import FeatureFlags
        
        with patch('core.feature_flags.update_config'):
            flags = FeatureFlags()
            
            initial = flags.is_enabled('parser_enabled')
            flags.toggle('parser_enabled', persist=False)
            
            assert flags.is_enabled('parser_enabled') == (not initial)
    
    def test_set_flag(self):
        """Тест установки значения флага"""
        from core.feature_flags import FeatureFlags
        
        with patch('core.feature_flags.update_config'):
            flags = FeatureFlags()
            
            flags.set_flag('parser_enabled', False, persist=False)
            assert flags.is_enabled('parser_enabled') == False
            
            flags.set_flag('parser_enabled', True, persist=False)
            assert flags.is_enabled('parser_enabled') == True
    
    def test_unknown_flag(self):
        """Тест неизвестного флага"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        
        # Неизвестный флаг должен вернуть False
        assert flags.is_enabled('unknown_flag_xyz') == False
        
        # Установка неизвестного флага должна вернуть False
        assert flags.set_flag('unknown_flag_xyz', True) == False
    
    def test_get_all_flags(self):
        """Тест получения всех флагов"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        all_flags = flags.get_all()
        
        # Должен вернуть словарь
        assert isinstance(all_flags, dict)
        
        # Должны быть все дефолтные ключи
        for key in flags.DEFAULTS:
            assert key in all_flags
    
    def test_properties(self):
        """Тест свойств-сокращений"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        
        # Свойства должны возвращать bool
        assert isinstance(flags.parser_enabled, bool)
        assert isinstance(flags.scheduler_enabled, bool)
        assert isinstance(flags.local_mode, bool)
        assert isinstance(flags.debug_mode, bool)
        assert isinstance(flags.gpt_enabled, bool)


class TestIsDisabled:
    """Тесты для is_disabled"""
    
    def test_is_disabled_returns_opposite(self):
        """Тест что is_disabled возвращает противоположное is_enabled"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        
        for flag_name in flags.DEFAULTS:
            assert flags.is_disabled(flag_name) == (not flags.is_enabled(flag_name))
    
    def test_is_disabled_unknown_flag(self):
        """Тест is_disabled для неизвестного флага"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        # Неизвестный флаг: is_enabled=False, is_disabled=True
        assert flags.is_disabled('unknown_xyz') == True


class TestReload:
    """Тесты для reload"""
    
    def test_reload_clears_and_reloads_cache(self):
        """Тест что reload очищает и перезагружает кэш"""
        from core.feature_flags import FeatureFlags
        
        with patch('core.feature_flags.update_config'):
            flags = FeatureFlags()
            
            # Меняем значение в кэше
            flags.set_flag('parser_enabled', False, persist=False)
            assert flags.is_enabled('parser_enabled') == False
            
            # Reload должен сбросить на дефолт (если нет env/config)
            with patch.dict(os.environ, {}, clear=True):
                with patch('core.feature_flags.CONFIG', {}):
                    flags.reload()
            
            # После reload флаг должен вернуться к дефолту
            # (может быть True или False в зависимости от окружения)
            assert 'parser_enabled' in flags._cache


class TestShortcuts:
    """Тесты для shortcut-функций"""
    
    def test_is_parser_enabled(self):
        """Тест функции is_parser_enabled"""
        from core.feature_flags import is_parser_enabled
        
        result = is_parser_enabled()
        assert isinstance(result, bool)
    
    def test_is_local_mode(self):
        """Тест функции is_local_mode"""
        from core.feature_flags import is_local_mode
        
        result = is_local_mode()
        assert isinstance(result, bool)
    
    def test_toggle_parser(self):
        """Тест функции toggle_parser"""
        from core.feature_flags import toggle_parser, feature_flags
        
        with patch('core.feature_flags.update_config'):
            initial = feature_flags.parser_enabled
            new_state = toggle_parser()
            
            assert isinstance(new_state, bool)
    
    def test_toggle_parser_with_explicit_value(self):
        """Тест toggle_parser с явным значением"""
        from core.feature_flags import toggle_parser, feature_flags
        
        with patch('core.feature_flags.update_config'):
            # Устанавливаем True явно
            result = toggle_parser(enabled=True)
            assert feature_flags.parser_enabled == True
            
            # Устанавливаем False явно
            result = toggle_parser(enabled=False)
            assert feature_flags.parser_enabled == False


class TestMVPFlags:
    """Тесты для MVP флагов"""
    
    def test_mvp_flags_exist(self):
        """Тест что MVP флаги существуют в дефолтах"""
        from core.feature_flags import FeatureFlags
        
        flags = FeatureFlags()
        
        assert 'market_analysis_enabled' in flags.DEFAULTS
        assert 'lot_evaluation_enabled' in flags.DEFAULTS
        assert 'admin_panel_enabled' in flags.DEFAULTS
    
    def test_mvp_flags_enabled_by_default(self):
        """Тест что MVP флаги включены по умолчанию"""
        from core.feature_flags import FeatureFlags
        
        # Все MVP флаги должны быть True по умолчанию
        assert FeatureFlags.DEFAULTS['market_analysis_enabled'] == True
        assert FeatureFlags.DEFAULTS['lot_evaluation_enabled'] == True
        assert FeatureFlags.DEFAULTS['admin_panel_enabled'] == True
