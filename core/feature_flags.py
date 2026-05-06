"""
Feature Flags — управление функциями приложения

Позволяет включать/выключать функции без изменения кода.
Флаги могут быть переопределены через:
1. Переменные окружения (приоритет)
2. config.yaml
3. Значения по умолчанию
"""

import os
import logging
from typing import Dict, Any, Optional
from core.config import CONFIG, update_config

logger = logging.getLogger(__name__)


class FeatureFlags:
    """Управление флагами функций"""
    
    # Дефолтные значения флагов
    DEFAULTS = {
        'parser_enabled': False,          # Включён ли парсер CIAN (по умолчанию выключен)
        'torgi_parser_enabled': False,    # Включён ли парсер torgi.gov.ru (по умолчанию выключен)
        'scheduler_enabled': False,       # Включён ли планировщик (по умолчанию выключен)
        'notifications_enabled': True,    # Включены ли уведомления
        'gpt_analysis_enabled': True,     # Включён ли GPT-анализ
        'local_mode': False,              # Локальный режим (без парсера)
        'debug_mode': False,              # Режим отладки
        'market_analysis_enabled': True,  # Сценарий 1: Анализ рынка (MVP)
        'lot_evaluation_enabled': True,   # Сценарий 2: Оценка лота (MVP)
        'admin_panel_enabled': True,      # Админ-панель (MVP)
        'private_chat_mode': False,       # Режим приватного чата (тестирование)
        'test_mode': False,               # Тестовый режим (использовать тестовый токен)
        'group_mode_enabled': False,      # Работа бота в группах (по умолчанию ВЫКЛЮЧЕНО)
        'mo_address_normalization_v2': False,  # v2 нормализация МО (СНТ/ДНП/хутор, унификация парсеров)
        'show_search_trace': False,            # показывать трассировку поиска клиенту (спойлер)
    }
    
    def __init__(self):
        self._cache: Dict[str, bool] = {}
        self._load_flags()
    
    def _load_flags(self):
        """Загрузка флагов из всех источников"""
        for flag_name, default_value in self.DEFAULTS.items():
            # 1. Проверяем переменные окружения (приоритет)
            env_name = flag_name.upper()
            env_value = os.getenv(env_name)
            
            if env_value is not None:
                self._cache[flag_name] = env_value.lower() in ('true', '1', 'yes', 'on')
                logger.debug(f"Flag {flag_name} loaded from env: {self._cache[flag_name]}")
                continue
            
            # 2. Проверяем config.yaml
            config_value = CONFIG.get(flag_name)
            if config_value is not None:
                self._cache[flag_name] = bool(config_value)
                logger.debug(f"Flag {flag_name} loaded from config: {self._cache[flag_name]}")
                continue
            
            # 3. Используем дефолт
            self._cache[flag_name] = default_value
            logger.debug(f"Flag {flag_name} using default: {self._cache[flag_name]}")
        
        # Специальная логика: LOCAL_MODE отключает парсер и планировщик,
        # НО только если они не переопределены явно через переменные окружения.
        if self.is_enabled('local_mode'):
            if os.getenv('PARSER_ENABLED') is None:
                self._cache['parser_enabled'] = False
            if os.getenv('SCHEDULER_ENABLED') is None:
                self._cache['scheduler_enabled'] = False
            logger.info(
                "🏠 Local mode: parser=%s scheduler=%s",
                self._cache['parser_enabled'],
                self._cache['scheduler_enabled'],
            )
    
    def is_enabled(self, flag_name: str) -> bool:
        """Проверка, включён ли флаг"""
        return self._cache.get(flag_name, self.DEFAULTS.get(flag_name, False))
    
    def is_disabled(self, flag_name: str) -> bool:
        """Проверка, выключен ли флаг"""
        return not self.is_enabled(flag_name)
    
    def set_flag(self, flag_name: str, value: bool, persist: bool = True) -> bool:
        """
        Установка значения флага
        
        Args:
            flag_name: Имя флага
            value: Значение (True/False)
            persist: Сохранять ли в config.yaml
            
        Returns:
            Успешность операции
        """
        if flag_name not in self.DEFAULTS:
            logger.warning(f"Unknown flag: {flag_name}")
            return False
        
        self._cache[flag_name] = value
        logger.info(f"Flag {flag_name} set to {value}")
        
        if persist:
            try:
                update_config(flag_name, value)
                logger.info(f"Flag {flag_name} persisted to config.yaml")
            except Exception as e:
                logger.error(f"Failed to persist flag {flag_name}: {e}")
        
        return True
    
    def toggle(self, flag_name: str, persist: bool = True) -> bool:
        """Переключение флага (вкл/выкл)"""
        current = self.is_enabled(flag_name)
        return self.set_flag(flag_name, not current, persist)
    
    def get_all(self) -> Dict[str, bool]:
        """Получить все флаги"""
        return self._cache.copy()
    
    def reload(self):
        """Перезагрузка флагов из источников"""
        self._cache.clear()
        self._load_flags()
        logger.info("Feature flags reloaded")
    
    # Удобные методы для частых проверок
    @property
    def parser_enabled(self) -> bool:
        return self.is_enabled('parser_enabled')
    
    @property
    def scheduler_enabled(self) -> bool:
        return self.is_enabled('scheduler_enabled')
    
    @property
    def local_mode(self) -> bool:
        return self.is_enabled('local_mode')
    
    @property
    def debug_mode(self) -> bool:
        return self.is_enabled('debug_mode')
    
    @property
    def gpt_enabled(self) -> bool:
        return self.is_enabled('gpt_analysis_enabled')
    
    @property
    def notifications_enabled(self) -> bool:
        return self.is_enabled('notifications_enabled')
    
    @property
    def private_chat_mode(self) -> bool:
        return self.is_enabled('private_chat_mode')
    
    @property
    def test_mode(self) -> bool:
        return self.is_enabled('test_mode')
    
    @property
    def torgi_parser_enabled(self) -> bool:
        return self.is_enabled('torgi_parser_enabled')
    
    @property
    def group_mode_enabled(self) -> bool:
        return self.is_enabled('group_mode_enabled')

    @property
    def mo_address_normalization_v2(self) -> bool:
        return self.is_enabled('mo_address_normalization_v2')

    @property
    def show_search_trace(self) -> bool:
        return self.is_enabled('show_search_trace')


# Глобальный экземпляр
feature_flags = FeatureFlags()


def is_parser_enabled() -> bool:
    """Shortcut: включён ли парсер"""
    return feature_flags.parser_enabled


def is_local_mode() -> bool:
    """Shortcut: локальный режим"""
    return feature_flags.local_mode


def toggle_parser(enabled: bool = None) -> bool:
    """
    Переключение парсера
    
    Args:
        enabled: True/False или None для toggle
        
    Returns:
        Новое состояние флага
    """
    if enabled is None:
        feature_flags.toggle('parser_enabled')
    else:
        feature_flags.set_flag('parser_enabled', enabled)
    
    return feature_flags.parser_enabled
