"""
Handlers для Telegram бота - MVP сценарии

Этот пакет содержит обработчики для:
- Сценарий 1: Анализ рынка (/market)
- Сценарий 2: Оценка лота (/evaluate)
- Админ-панель (/admin)
"""

from bot.handlers.market_analysis import market_router
from bot.handlers.lot_evaluation import evaluation_router
from bot.handlers.admin import admin_router
from bot.handlers.parse_control import parse_router

__all__ = ['market_router', 'evaluation_router', 'admin_router', 'parse_router']
