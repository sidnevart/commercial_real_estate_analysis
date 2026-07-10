"""
Сервис для управления Telegram ботом
"""
import asyncio
import logging
from typing import List, Optional
from core.models import Lot
from datetime import timedelta, datetime
from bot.telegram_bot import RealEstateBot
from parser.google_sheets import find_lots_by_date

from pathlib import Path

from core.config import CONFIG

logger = logging.getLogger(__name__)

class BotService:
    def __init__(self):
        self.bot: None
        self._initialized = False
        self._semaphore = asyncio.Semaphore(CONFIG.get('bot_max_concurrent_requests', 10))
    
    def initialize(self, token: str = None):
        """Инициализация бота"""
        if self._initialized:
            return
        
        bot_token = token or CONFIG.get('telegram_bot_token')
        if not bot_token:
            logger.warning("Telegram bot token not found, bot disabled")
            return
        
        try:
            self.bot = RealEstateBot(bot_token)
            self._initialized = True
            logger.info("Telegram bot service initialized")
        except Exception as e:
            logger.error(f"Failed to initialize bot service: {e}")
    
    def is_enabled(self) -> bool:
        """Проверяет, включен ли бот"""
        return self._initialized and self.bot is not None

    async def send_yesterdays_lots(self):
        """Отправляет все лоты за вчерашний день в Telegram"""
        from core.feature_flags import feature_flags
        
        # Проверяем, включены ли уведомления
        if not feature_flags.notifications_enabled:
            logger.info("🔕 Рассылка лотов отключена через админ-панель")
            return
        
        yesterday = (datetime.now() - timedelta(days=1)).strftime('%d.%m.%Y')
        lots = find_lots_by_date(yesterday)
        logger.info(f"📊 Найдено {len(lots)} лотов за {yesterday} для отправки")
        for lot in lots:
            await self.bot.send_lot_analysis(lot)
            await asyncio.sleep(1)  # задержка между отправками

    async def send_todays_lots(self):
        """Отправляет все лоты за сегодняшний день в Telegram"""
        from core.feature_flags import feature_flags
        
        if not feature_flags.notifications_enabled:
            logger.info("🔕 Рассылка лотов отключена через админ-панель")
            return
        
        today = datetime.now().strftime('%d.%m.%Y')
        lots = find_lots_by_date(today)
        logger.info(f"📊 Найдено {len(lots)} лотов за {today} для отправки")
        for lot in lots:
            await self.bot.send_lot_analysis(lot)
            await asyncio.sleep(1)  # задержка между отправками

    async def notify_new_lots(self, lots: List[Lot]):
        """Уведомляет о новых лотах"""
        if not self._initialized or not self.bot:
            logger.debug("Bot not initialized, skipping notifications")
            return
        
        if not lots:
            logger.debug("No lots to notify about")
            return
        
        try:
            async with self._semaphore:
                await self.bot.notify_new_lots(lots)
                logger.info(f"Successfully processed notifications for {len(lots)} lots")
        except Exception as e:
            logger.error(f"Error sending lot notifications: {e}")
    
    async def send_daily_summary(self, total_lots: int, recommended_lots: int):
        """Отправляет ежедневную сводку"""
        if not self._initialized or not self.bot:
            return
        
        try:
            async with self._semaphore:
                await self.bot.send_daily_summary(total_lots, recommended_lots)
                logger.info(f"Daily summary sent: {total_lots} total, {recommended_lots} recommended")
        except Exception as e:
            logger.error(f"Error sending daily summary: {e}")

    async def send_admin_alert(self, text: str) -> None:
        """Отправляет уведомление всем админам (admin_user_ids из config).

        Используется для алертов о провале/восстановлении парсинга (Stage 3).
        Никогда не пробрасывает исключения. Текст отправляется как plain text
        (parse_mode=None), чтобы символы < > из трейсбеков не ломали разметку.
        """
        if not self._initialized or not self.bot:
            logger.debug("Bot not initialized, skip admin alert")
            return
        admin_ids = CONFIG.get("admin_user_ids") or []
        if not admin_ids:
            return
        for admin_id in admin_ids:
            try:
                await self.bot.send_message(chat_id=int(admin_id), text=str(text)[:4000], parse_mode=None)
                await asyncio.sleep(0.2)
            except Exception as e:
                logger.warning(f"Failed to send admin alert to {admin_id}: {e}")

    async def broadcast_to_subscribers(self, text: str) -> int:
        """Массовая рассылка всем подписчикам (bot_data/subscribers.json).

        Используется для уведомлений «парсинг не работает» / «восстановлен» (Stage 4).
        Возвращает количество успешно отправленных сообщений. Никогда не пробрасывает
        исключения — ошибка отправки одному подписчику не роняет рассылку остальным.
        """
        if not self._initialized or not self.bot:
            logger.debug("Bot not initialized, skip broadcast")
            return 0
        try:
            from bot.subscribers import load_subscribers
        except Exception as e:
            logger.error(f"Cannot import subscribers module: {e}")
            return 0
        ids = load_subscribers()
        if not ids:
            return 0
        rate_limit = float(CONFIG.get("bot_rate_limit_delay", 0.3))
        sent = 0
        for cid in ids:
            try:
                await self.bot.send_message(chat_id=int(cid), text=str(text)[:4000], parse_mode=None)
                sent += 1
                await asyncio.sleep(rate_limit)
            except Exception as e:
                logger.warning(f"Broadcast to subscriber {cid} failed: {e}")
        logger.info(f"Broadcast sent to {sent}/{len(ids)} subscribers")
        return sent

    async def start_bot_polling(self):
        """Запуск бота в режиме polling"""
        if not self._initialized or not self.bot:
            logger.error("Bot not initialized, cannot start polling")
            return None
        
        try:
            task = asyncio.create_task(self.bot.start_polling())
            return task
        except Exception as e:
            logger.error(f"Failed to start bot polling: {e}")
            return None
    
    async def stop(self):
        """Остановка бота"""
        # Остановить Chrome singleton
        try:
            from parser.chrome_singleton import get_chrome
            get_chrome().quit()
        except Exception:
            pass
        
        if self.bot:
            await self.bot.stop()
        self._initialized = False

# Создаем глобальный экземпляр сервиса
bot_service = BotService()