"""
Telegram Bot для анализа коммерческой недвижимости
"""
import asyncio
import logging
import time
from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from typing import List, Optional
from core.models import Lot, Offer
from core.config import CONFIG
from datetime import datetime
from pathlib import Path

logger = logging.getLogger(__name__)

class RealEstateBot:
    def __init__(self, token: str):
        try:
            from bot.message_formatter import MessageFormatter
            self.message_formatter = MessageFormatter()
            
            logger.info(f"Initializing bot with token: {token[:20]}...")
            self.bot = Bot(token=token)
            self.dp = Dispatcher()
            self.daily_lot_counter = 0
            self.current_date = datetime.now().date()
            self.counter_file = Path("data/daily_counter.json")
            self.counter_file.parent.mkdir(exist_ok=True)
            self._load_daily_counter()
            # УПРОЩЕНО: Работаем только с группой
            self.group_id = CONFIG.get('telegram_group_id', -1002863220161)
            
            # Мониторинг нагрузки
            self._request_count = 0
            self._active_requests = 0
            self._max_concurrent = 0
            self._start_time = time.time()
            
            # Семафор для ограничения нагрузки
            max_concurrent = CONFIG.get('bot_max_concurrent_requests', 10)
            self._semaphore = asyncio.Semaphore(max_concurrent)
            
            # Настройки производительности
            self._rate_limit_delay = CONFIG.get('bot_rate_limit_delay', 0.1)
            
            self.setup_handlers()
            logger.info(f"Bot initialized successfully for group {self.group_id}")
        except Exception as e:
            logger.error(f"Failed to initialize bot: {e}")
            raise
    def _load_daily_counter(self):
        """Загружает счетчик из файла"""
        try:
            if self.counter_file.exists():
                with open(self.counter_file, 'r') as f:
                    data = json.load(f)
                    saved_date = datetime.fromisoformat(data['date']).date()
                    today = datetime.now().date()
                    
                    if saved_date == today:
                        self.daily_lot_counter = data['counter']
                        self.current_date = today
                        logger.info(f"📂 Загружен счетчик: {self.daily_lot_counter} лотов за {today}")
                    else:
                        # Новый день - сбрасываем
                        self.daily_lot_counter = 0
                        self.current_date = today
                        logger.info(f"🔄 Новый день, счетчик сброшен: {today}")
            else:
                self.daily_lot_counter = 0
                self.current_date = datetime.now().date()
                
        except Exception as e:
            logger.error(f"Ошибка загрузки счетчика: {e}")
            self.daily_lot_counter = 0
            self.current_date = datetime.now().date()
    
    def _save_daily_counter(self):
        """Сохраняет счетчик в файл"""
        try:
            data = {
                'counter': self.daily_lot_counter,
                'date': self.current_date.isoformat()
            }
            with open(self.counter_file, 'w') as f:
                json.dump(data, f)
        except Exception as e:
            logger.error(f"Ошибка сохранения счетчика: {e}")
    
    def _reset_daily_counter_if_needed(self):
        """Сбрасывает счетчик если наступил новый день"""
        today = datetime.now().date()
        if today != self.current_date:
            self.daily_lot_counter = 0
            self.current_date = today
            self._save_daily_counter()
            logger.info(f"🔄 Сброс счетчика лотов на новый день: {today}")


    def setup_handlers(self):
        """Настройка обработчиков команд"""
        self.dp.message(Command("start"))(self.start_command)
        self.dp.message(Command("subscribe"))(self.subscribe_command)
        self.dp.message(Command("unsubscribe"))(self.unsubscribe_command)
        self.dp.message(Command("analogs"))(self.analogs_command)
        self.dp.message(Command("help"))(self.help_command)
        self.dp.callback_query()(self.handle_callback)
    
    async def start_command(self, message: types.Message):
        """Обработчик команды /start"""
        chat_type = message.chat.type
        
        if chat_type in ["group", "supergroup"]:
            welcome_text = (
                "🏢 *Бот анализа коммерческой недвижимости запущен в группе!*\n\n"
                "*Доступные команды:*\n"
                "• `/analogs [адрес]` - найти аналоги\n"
                "• `/help` - справка\n\n"
                "Бот будет автоматически отправлять уведомления о выгодных лотах в эту группу."
            )
        else:
            welcome_text = (
                "🏢 *Бот анализа коммерческой недвижимости*\n\n"
                "Я отправляю уведомления о выгодных лотах в группу @real_estate_analytics_group.\n\n"
                "*Доступные команды:*\n"
                "• `/analogs [адрес]` - найти аналоги для адреса\n"
                "• `/help` - справка по командам"
            )
        
        await message.answer(welcome_text, parse_mode="Markdown")
    
    async def subscribe_command(self, message: types.Message):
        """Информационная команда о подписке"""
        chat_type = message.chat.type
        
        if chat_type in ["group", "supergroup"]:
            response_text = (
                "ℹ️ Группа уже получает уведомления!\n\n"
                "Бот автоматически отправляет анализ новых выгодных лотов в эту группу.\n\n"
                "Чтобы отключить уведомления, удалите бота из группы."
            )
        else:
            response_text = (
                "ℹ️ Подписка не требуется!\n\n"
                "Бот отправляет уведомления в группу @real_estate_analytics_group.\n\n"
                "Присоединитесь к группе чтобы получать уведомления."
            )
        
        await message.answer(response_text)
    
    async def unsubscribe_command(self, message: types.Message):
        """Информационная команда об отписке"""
        chat_type = message.chat.type
        
        if chat_type in ["group", "supergroup"]:
            response_text = (
                "ℹ️ Чтобы отключить уведомления в группе:\n\n"
                "1. Удалите бота из группы, или\n"
                "2. Заблокируйте бота в настройках группы"
            )
        else:
            response_text = (
                "ℹ️ Отписка не требуется!\n\n"
                "Просто покиньте группу @real_estate_analytics_group."
            )
        
        await message.answer(response_text)
    
    async def analogs_command(self, message: types.Message):
        """Поиск аналогов для указанного адреса"""
        command_parts = message.text.split(' ', 1)
        if len(command_parts) < 2:
            await message.answer(
                "📍 Укажите адрес для поиска аналогов:\n"
                "Пример: `/analogs Москва, ул. Тверская, 1`",
                parse_mode="Markdown"
            )
            return
        
        address = command_parts[1].strip()
        username = message.from_user.username or message.from_user.first_name or "Пользователь"
        
        search_message = await message.answer(
            f"🔍 **{username}** ищет аналоги для: {address}\n"
            "⏳ Поиск может занять несколько секунд...",
            parse_mode="Markdown"
        )
        
        try:
            async with self._semaphore:
                from .analog_search import AnalogSearchService
                offers = await AnalogSearchService.find_analogs_for_address(address, radius_km=3.0)
                
                if offers:
                    from .message_formatter import MessageFormatter
                    analogs_text = MessageFormatter.format_analogs_list(offers)
                    
                    await search_message.edit_text(
                        f"📊 **Аналоги найдены** (запрос от {username})\n\n"
                        f"📍 {address}\n\n{analogs_text}",
                        parse_mode="Markdown"
                    )
                else:
                    await search_message.edit_text(
                        f"❌ **Аналоги не найдены** (запрос от {username})\n\n"
                        f"📍 {address}\n\n"
                        "**Возможные причины:**\n"
                        "• Нет подходящих предложений в радиусе 3 км\n"
                        "• Недоступность онлайн-поиска\n"
                        "• Слишком специфичный адрес",
                        parse_mode="Markdown"
                    )
                    
        except Exception as e:
            logger.error(f"Error searching analogs for address '{address}': {e}")
            await search_message.edit_text(
                f"❌ **Ошибка поиска** (запрос от {username})\n\n"
                f"📍 {address}\n\n"
                "Попробуйте позже или проверьте корректность адреса.",
                parse_mode="Markdown"
            )
    
    async def help_command(self, message: types.Message):
        """Справка по командам"""
        help_text = (
            "🤖 *Справка по командам бота*\n\n"
            "*Основные команды:*\n"
            "• `/start` - начать работу с ботом\n"
            "• `/analogs [адрес]` - найти аналоги\n"
            "• `/help` - эта справка\n\n"
            "*Примеры использования:*\n"
            "• `/analogs Москва, Тверская улица, 1`\n"
            "• `/analogs Московская область, Химки`\n\n"
            "*О боте:*\n"
            "Бот анализирует лоты коммерческой недвижимости на торгах "
            "и предоставляет детальную аналитику с рекомендациями.\n\n"
            "🎯 Автоматические уведомления отправляются в группу."
        )
        
        await message.answer(help_text, parse_mode="Markdown")
    
    async def handle_callback(self, callback: types.CallbackQuery):
        """Обработчик callback кнопок с мониторингом нагрузки"""
        self._request_count += 1
        self._active_requests += 1
        self._max_concurrent = max(self._max_concurrent, self._active_requests)
        
        data = callback.data
        user_id = callback.from_user.id
        username = callback.from_user.username or callback.from_user.first_name or "Пользователь"
        
        # Быстро отвечаем на callback
        await callback.answer("🔍 Обрабатываю запрос...")
        
        try:
            async with self._semaphore:
                if data.startswith("analogs_"):
                    await self._handle_analogs_callback(callback, data, username)
                elif data.startswith("back_to_lot_"):
                    await self._handle_back_to_lot_callback(callback, data, username)
                elif data.startswith("usage_"):  # НОВЫЙ ОБРАБОТЧИК
                    await self._handle_usage_callback(callback, data, username)
                elif data.startswith("back_from_usage_"):  # НОВЫЙ ОБРАБОТЧИК
                    await self._handle_back_from_usage_callback(callback, data, username)
                else:
                    logger.warning(f"Unknown callback data: {data}")
                    
        except Exception as e:
            logger.error(f"Error in callback handler for user {user_id}: {e}")
            await callback.message.answer(
                f"❌ **Ошибка обработки запроса** (от {username})\n\n"
                "Попробуйте позже или используйте команду `/analogs [адрес]`",
                parse_mode="Markdown"
            )
        finally:
            self._active_requests -= 1
            
            # Логируем статистику каждые 10 запросов
            if self._request_count % 10 == 0:
                uptime = time.time() - self._start_time
                logger.info(f"📊 Bot stats: {self._request_count} requests, "
                        f"max concurrent: {self._max_concurrent}, "
                        f"uptime: {uptime:.0f}s, "
                        f"active: {self._active_requests}")
    
    async def _handle_analogs_callback(self, callback: types.CallbackQuery, data: str, username: str):
        """Обработка callback'а для поиска аналогов - ПОКАЗЫВАЕМ В ТОМ ЖЕ СООБЩЕНИИ"""
        lot_uuid = data.replace("analogs_", "")
        
        try:
            # Сначала получаем информацию о лоте
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден** (запрос от {username})\n\n"
                    f"UUID: `{lot_uuid[:8]}...`\n\n"
                    "Возможно, данные еще не синхронизированы с таблицей.",
                    parse_mode="Markdown"
                )
                return
            
            # Показываем индикатор загрузки
            loading_text = (
                f"🔍 **{username}** ищет аналоги...\n\n"
                f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                f"📍 **Адрес:** {lot.address}\n"
                f"📐 **Площадь:** {lot.area:,.0f} м²\n\n"
                "⏳ Поиск в базе данных..."
            )
            
            # Создаем кнопку "Назад к лоту"
            back_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_to_lot_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                loading_text,
                parse_mode="Markdown",
                reply_markup=back_keyboard
            )
            
            # БЫСТРЫЙ поиск аналогов в базе данных
            from .analog_search import AnalogSearchService
            offers = await AnalogSearchService.find_analogs_for_lot_uuid(lot_uuid, radius_km=3.0)
            
            if offers:
                from .message_formatter import MessageFormatter
                analogs_text = MessageFormatter.format_analogs_with_lot_info(lot, offers)
                
                # Кнопки: Назад к лоту + Открыть торги
                analogs_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_to_lot_{lot_uuid}")],
                    [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)]
                ])
                
                await callback.message.edit_text(
                    f"📊 **Аналоги найдены** (запрос от {username})\n\n{analogs_text}",
                    parse_mode="Markdown",
                    reply_markup=analogs_keyboard,
                    disable_web_page_preview = True
                )
            else:
                no_analogs_text = (
                    f"❌ **Аналоги не найдены** (запрос от {username})\n\n"
                    f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                    f"📍 **Адрес:** {lot.address}\n"
                    f"📐 **Площадь:** {lot.area:,.0f} м²\n\n"
                    "**Возможные причины:**\n"
                    "• Для этого лота еще не собраны аналоги\n"
                    "• Лот слишком специфичный\n"
                    "• Данные обновляются"
                )
                
                await callback.message.edit_text(
                    no_analogs_text,
                    parse_mode="Markdown",
                    reply_markup=back_keyboard
                )
                
        except Exception as e:
            logger.error(f"Error in analogs callback for UUID {lot_uuid}: {e}")
            
            error_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_to_lot_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                f"❌ **Ошибка поиска аналогов** (запрос от {username})\n\n"
                f"UUID: `{lot_uuid[:8]}...`\n\n"
                "Попробуйте позже или используйте команду `/analogs [адрес]`",
                parse_mode="Markdown",
                reply_markup=error_keyboard
            )
    async def _handle_back_to_lot_callback(self, callback: types.CallbackQuery, data: str, username: str):
        """Обработка кнопки 'Назад к лоту' - ВОЗВРАЩАЕМ ИСХОДНОЕ СООБЩЕНИЕ"""
        lot_uuid = data.replace("back_to_lot_", "")
        
        try:
            # Получаем информацию о лоте
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден**\n\nUUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            # Восстанавливаем исходное сообщение с анализом лота
            from .message_formatter import MessageFormatter
            message_text = MessageFormatter.format_lot_analysis(lot)
            
            # ИСПРАВЛЕНО: Используем тот же UUID, что пришел в callback
            original_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)],
                [InlineKeyboardButton(text="📊 Найти аналоги", callback_data=f"analogs_{lot_uuid}")],  # НЕ lot.uuid!
                [InlineKeyboardButton(text="🎯 Использование", callback_data=f"usage_{lot_uuid}")]     # НЕ lot.uuid!
            ])
            
            await callback.message.edit_text(
                message_text,
                parse_mode="Markdown",
                reply_markup=original_keyboard
            )
            
            logger.info(f"✅ Возврат к лоту {lot_uuid[:8]} (пользователь: {username})")
            
        except Exception as e:
            logger.error(f"Error returning to lot {lot_uuid}: {e}")
            await callback.message.edit_text(
                f"❌ **Ошибка возврата к лоту**\n\nUUID: `{lot_uuid[:8]}...`",
                parse_mode="Markdown"
            )

    async def send_lot_analysis(self, lot: Lot):
        """Отправка анализа лота в группу"""
        if not self.group_id:
            logger.warning("No group id configured to send lot analysis")
            return

        self.daily_lot_counter += 1
        self._save_daily_counter()
        
        try:
            from .message_formatter import MessageFormatter
            message_text = MessageFormatter.format_lot_analysis(lot)
            
            # ДОБАВЛЕНО: Детальное логирование UUID
            logger.info(f"🔬 ДИАГНОСТИКА отправки лота:")
            logger.info(f"   Лот ID: {lot.id}")
            logger.info(f"   Лот UUID: {lot.uuid} (тип: {type(lot.uuid)})")
            logger.info(f"   Название: {lot.name[:50]}...")
            logger.info(f"   Адрес: {lot.address}")
            
            # ИСПРАВЛЕНО: Принудительно конвертируем UUID в строку
            lot_uuid_str = str(lot.uuid)
            
            # ОБНОВЛЕНО: Добавляем кнопку "Использование"
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)],
                [InlineKeyboardButton(text="📊 Найти аналоги", callback_data=f"analogs_{lot_uuid_str}")],
                [InlineKeyboardButton(text="🎯 Использование", callback_data=f"usage_{lot_uuid_str}")]
            ])
            
            logger.info(f"📊 Создаем кнопки с UUID: {lot_uuid_str}")
            
            await self.bot.send_message(
                chat_id=self.group_id,
                text=message_text,
                parse_mode="Markdown",
                reply_markup=keyboard,
                disable_web_page_preview=True
            )
            
            # Rate limiting
            await asyncio.sleep(self._rate_limit_delay)
            
            logger.info(f"Lot analysis sent to group {self.group_id} with UUID {lot_uuid_str}")
            
        except Exception as e:
            logger.error(f"Failed to send lot analysis to group {self.group_id}: {e}")
    

    async def _handle_usage_callback(self, callback: types.CallbackQuery, data: str, username: str):
        """Обработка кнопки 'Использование' - GPT анализ возможностей объекта"""
        lot_uuid = data.replace("usage_", "")
        
        try:
            # Получаем информацию о лоте
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден** (запрос от {username})\n\n"
                    f"UUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            # Показываем индикатор загрузки
            loading_text = (
                f"🎯 **{username}** запросил анализ использования...\n\n"
                f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                f"📍 **Адрес:** {lot.address}\n"
                f"📐 **Площадь:** {lot.area:,.0f} м²\n\n"
                "🤖 ИИ анализирует возможности использования..."
            )
            
            # Кнопка "Назад к лоту"
            back_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_from_usage_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                loading_text,
                parse_mode="Markdown",
                reply_markup=back_keyboard
            )
            
            # GPT анализ использования
            usage_analysis = await self._analyze_lot_usage_with_gpt(lot)
            
            if usage_analysis:
                # Кнопки: Назад к лоту + Открыть торги
                usage_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_from_usage_{lot_uuid}")],
                    [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)]
                ])
                
                await callback.message.edit_text(
                    f"🎯 **Анализ использования** (запрос от {username})\n\n{usage_analysis}",
                    parse_mode="Markdown",
                    reply_markup=usage_keyboard
                )
            else:
                await callback.message.edit_text(
                    f"❌ **Ошибка анализа** (запрос от {username})\n\n"
                    f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                    f"📍 **Адрес:** {lot.address}\n\n"
                    "ИИ временно недоступен. Попробуйте позже.",
                    parse_mode="Markdown",
                    reply_markup=back_keyboard
                )
                
        except Exception as e:
            logger.error(f"Error in usage callback for UUID {lot_uuid}: {e}")
            
            error_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_from_usage_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                f"❌ **Ошибка анализа использования** (запрос от {username})\n\n"
                f"UUID: `{lot_uuid[:8]}...`\n\n"
                "Попробуйте позже.",
                parse_mode="Markdown",
                reply_markup=error_keyboard
            )

    async def _handle_back_from_usage_callback(self, callback: types.CallbackQuery, data: str, username: str):
        """Обработка кнопки 'Назад к лоту' из анализа использования"""
        lot_uuid = data.replace("back_from_usage_", "")
        
        try:
            # Получаем информацию о лоте
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден**\n\nUUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            # Восстанавливаем исходное сообщение с анализом лота
            from .message_formatter import MessageFormatter
            message_text = MessageFormatter.format_lot_analysis(lot)
            
            # ИСПРАВЛЕНО: Используем тот же UUID, что пришел в callback
            original_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)],
                [InlineKeyboardButton(text="📊 Найти аналоги", callback_data=f"analogs_{lot_uuid}")],  # НЕ lot.uuid!
                [InlineKeyboardButton(text="🎯 Использование", callback_data=f"usage_{lot_uuid}")]     # НЕ lot.uuid!
            ])
            
            await callback.message.edit_text(
                message_text,
                parse_mode="Markdown",
                reply_markup=original_keyboard
            )
            
            logger.info(f"✅ Возврат к лоту из анализа использования {lot_uuid[:8]} (пользователь: {username})")
            
        except Exception as e:
            logger.error(f"Error returning to lot from usage {lot_uuid}: {e}")
            await callback.message.edit_text(
                f"❌ **Ошибка возврата к лоту**\n\nUUID: `{lot_uuid[:8]}...`",
                parse_mode="Markdown"
            )

    async def _analyze_lot_usage_with_gpt(self, lot: Lot) -> str:
        """GPT анализ возможностей использования лота"""
        try:
            from core.gpt_tunnel_client import chat
            
            prompt = f"""
    Проанализируй коммерческую недвижимость и предложи варианты использования.

    ДАННЫЕ ОБЪЕКТА:
    • Название: {lot.name}
    • Адрес: {lot.address}
    • Площадь: {lot.area:,.0f} м²
    • Категория: {lot.property_category}
    • Стартовая цена: {lot.price:,.0f} ₽
    • Цена за м²: {lot.price/lot.area:,.0f} ₽/м²

    ЗАДАЧА:
    Проанализируй потенциальное использование этого объекта и оформи ответ СТРОГО по шаблону:

    **🎯 Анализ потенциального использования**

    📍 **Адрес:** {lot.address}

    **💼 Потенциальные арендаторы:**
    • [Тип бизнеса 1]: [конкретные компании]
    • [Тип бизнеса 2]: [конкретные компании]  
    • [Тип бизнеса 3]: [конкретные компании]

    **🔝 Топ-3 сценария использования:**
    1. **[Название сценария]** - [краткое обоснование выгоды]
    2. **[Название сценария]** - [краткое обоснование выгоды]
    3. **[Название сценария]** - [краткое обоснование выгоды]

    **💡 Вывод:** [1-2 предложения с главной рекомендацией]

    ТРЕБОВАНИЯ:
    - Учитывай местоположение, площадь и категорию объекта
    - Предлагай реальных арендаторов (крупные сети, известные компании)
    - Сценарии должны быть конкретными и практичными
    - Вывод должен содержать четкую рекомендацию
    - Используй только российские компании и реалии
    """

            response = await chat(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "Ты эксперт по коммерческой недвижимости в России. Дай практичные советы по использованию объекта."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=800
            )
            
            return response.strip()
            
        except Exception as e:
            logger.error(f"Error analyzing lot usage with GPT: {e}")
            return ""


    def _reset_daily_counter_if_needed(self):
        """Сбрасывает счетчик если наступил новый день"""
        today = datetime.now().date()
        if today != self.current_date:
            self.daily_lot_counter = 0
            self.current_date = today
            logger.info(f"🔄 Сброс счетчика лотов на новый день: {today}")
    
    async def send_lot_analysis(self, lot: Lot):
        """Отправка анализа лота в группу с порядковым номером"""
        if not self.group_id:
            logger.warning("No group id configured to send lot analysis")
            return
        
        try:
            # Сбрасываем счетчик если новый день
            self._reset_daily_counter_if_needed()
            
            # Увеличиваем счетчик лотов за сегодня
            self.daily_lot_counter += 1
            
            from .message_formatter import MessageFormatter
            # ИСПРАВЛЕНО: Передаем номер лота за сегодня
            message_text = MessageFormatter.format_lot_analysis(lot, self.daily_lot_counter)
            
            logger.info(f"📊 Отправляем лот #{self.daily_lot_counter} за сегодня: {lot.uuid}")
            
            # Остальной код отправки остается без изменений...
            lot_uuid_str = str(lot.uuid)
            
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)],
                [InlineKeyboardButton(text="📊 Найти аналоги", callback_data=f"analogs_{lot_uuid_str}")],
                [InlineKeyboardButton(text="🎯 Использование", callback_data=f"usage_{lot_uuid_str}")]
            ])
            
            await self.bot.send_message(
                chat_id=self.group_id,
                text=message_text,
                parse_mode="Markdown",
                reply_markup=keyboard
            )
            
            logger.info(f"✅ Лот #{self.daily_lot_counter} отправлен в группу")
            
        except Exception as e:
            logger.error(f"Failed to send lot analysis: {e}")

    async def notify_new_lots(self, lots: List[Lot]):
        """Уведомления о новых лотах в группу"""
        if not lots:
            return
        
        # Сбрасываем счетчик если новый день
        self._reset_daily_counter_if_needed()
        
        for lot in lots:
            if self._should_notify_about_lot(lot):
                await self.send_lot_analysis(lot)
                # Небольшая задержка между отправками
                await asyncio.sleep(1)
    
    def _should_notify_about_lot(self, lot: Lot) -> bool:
        """ИСПРАВЛЕНО: Отправляем ВСЕ лоты"""
        return True  # Отправляем все лоты без исключения
    
    async def send_daily_summary(self, total_lots: int, recommended_lots: int):
        """Отправка ежедневной сводки в группу"""
        if not self.group_id:
            return
        
        try:
            from .message_formatter import MessageFormatter
            summary_text = MessageFormatter.format_subscription_stats(total_lots, recommended_lots)
            
            await self.bot.send_message(
                chat_id=self.group_id,
                text=summary_text,
                parse_mode="Markdown"
            )
            
            logger.info(f"Daily summary sent to group {self.group_id}")
            
        except Exception as e:
            logger.error(f"Failed to send daily summary to group: {e}")
    
    async def start_polling(self):
        """Запуск бота в режиме polling"""
        logger.info("Starting Telegram bot polling...")
        
        try:
            await self.dp.start_polling(self.bot)
        except Exception as e:
            logger.error(f"Bot polling error: {e}")
            raise
    
    async def stop(self):
        """Остановка бота"""
        await self.bot.session.close()
        logger.info("Telegram bot stopped")