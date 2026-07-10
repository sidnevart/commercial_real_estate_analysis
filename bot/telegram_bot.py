"""
Telegram Bot для анализа коммерческой недвижимости
"""
import asyncio
import logging
import os
import time
from aiohttp import ClientTimeout
from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.client.default import DefaultBotProperties
from typing import List, Optional
from core.models import Lot, Offer
from core.config import CONFIG
from core.feature_flags import feature_flags
from datetime import datetime, timedelta
from parser.google_sheets import find_lots_by_date
from parser.google_sheets import export_lots_to_csv, export_lots_to_xlsx, export_sale_to_csv, export_sale_to_xlsx, export_rent_to_csv, export_rent_to_xlsx
from pathlib import Path
import json

logger = logging.getLogger(__name__)

class RealEstateBot:
    def __init__(self, token: str):
        try:
            from bot.message_formatter import MessageFormatter
            self.message_formatter = MessageFormatter()
            
            logger.info("Initializing Telegram bot")
            # Устанавливаем таймауты для HTTP клиента чтобы избежать TelegramNetworkError
            timeout = ClientTimeout(total=60, connect=10, sock_read=30, sock_connect=10)
            bot_options = {
                "token": token,
                "default": DefaultBotProperties(parse_mode="HTML"),
                "timeout": timeout,
            }
            telegram_proxy = os.getenv("TG_PROXY", "").strip()
            if telegram_proxy:
                from aiogram.client.session.aiohttp import AiohttpSession

                bot_options["session"] = AiohttpSession(proxy=telegram_proxy)
                logger.info("Telegram proxy transport configured")

            self.bot = Bot(
                **bot_options
            )
            self.dp = Dispatcher()
            self.daily_lot_counter = 0
            self.current_date = datetime.now().date()
            self.counter_file = Path("data/daily_counter.json")
            self.counter_file.parent.mkdir(exist_ok=True)
            self._load_daily_counter()
            self.group_id = CONFIG.get('telegram_group_id', -1002863220161)
            
            # Private chat mode для тестирования
            self._private_chat_mode = feature_flags.private_chat_mode
            self._private_chat_id: Optional[int] = None  # Устанавливается при первом сообщении
            
            if self._private_chat_mode:
                logger.info("🧪 PRIVATE CHAT MODE: Уведомления будут в личный чат")
            
            self._request_count = 0
            self._active_requests = 0
            self._max_concurrent = 0
            self._start_time = time.time()
            
            max_concurrent = CONFIG.get('bot_max_concurrent_requests', 10)
            self._semaphore = asyncio.Semaphore(max_concurrent)
            
            self._rate_limit_delay = CONFIG.get('bot_rate_limit_delay', 0.1)
            
            self.setup_handlers()
            logger.info(f"Bot initialized successfully for group {self.group_id}")
        except Exception as e:
            logger.error(f"Failed to initialize bot: {e}")
            raise
    def _load_daily_counter(self):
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
        today = datetime.now().date()
        if today != self.current_date:
            self.daily_lot_counter = 0
            self.current_date = today
            self._save_daily_counter()
            logger.info(f"🔄 Сброс счетчика лотов на новый день: {today}")

    async def download_command(self, message: types.Message):
        try:
            csv_path = export_lots_to_csv("lots_all")
            xlsx_path = export_lots_to_xlsx("lots_all")
            await message.answer_document(types.FSInputFile(csv_path), caption="Таблица lots_all (CSV)")
            await message.answer_document(types.FSInputFile(xlsx_path), caption="Таблица lots_all (Excel)")

            csv_path = export_sale_to_csv("cian_sale_all")
            xlsx_path = export_sale_to_xlsx("cian_sale_all")
            await message.answer_document(types.FSInputFile(csv_path), caption="Таблица cian_sale_all (CSV)")
            await message.answer_document(types.FSInputFile(xlsx_path), caption="Таблица cian_sale_all (Excel)")

            csv_path = export_rent_to_csv("cian_rent_all")
            xlsx_path = export_rent_to_xlsx("cian_rent_all")
            await message.answer_document(types.FSInputFile(csv_path), caption="Таблица cian_rent_all (CSV)")
            await message.answer_document(types.FSInputFile(xlsx_path), caption="Таблица cian_rent_all (Excel)")
        except Exception as e:
            logger.error(f"Ошибка выгрузки таблицы: {e}")
            await message.answer("❌ Ошибка выгрузки таблицы. Попробуйте позже.")


    def setup_handlers(self):
        # Middleware для блокировки команд в группах (если group_mode выключен)
        @self.dp.message.outer_middleware()
        async def group_filter_middleware(handler, event: types.Message, data):
            """Блокирует команды в группах если group_mode_enabled = False.
            Всегда пропускает сообщения пользователей у которых активен FSM-диалог
            (иначе ввод адреса/площади/etc дропается в середине сценария).
            """
            chat_type = event.chat.type

            # Личные чаты — всегда работаем
            if chat_type == "private":
                return await handler(event, data)

            # Группы
            if chat_type in ["group", "supergroup"]:
                if not feature_flags.group_mode_enabled:
                    # Проверяем: есть ли у пользователя активный FSM-стейт?
                    # Если да — пропускаем, иначе диалог сломается на середине.
                    fsm_context = data.get("state")
                    if fsm_context is not None:
                        current_state = await fsm_context.get_state()
                        if current_state is not None:
                            # Пользователь в середине диалога — пропускаем
                            return await handler(event, data)

                    # FSM не активен — разрешаем админские команды (/admin, /parse_*, /set_send_time, /alerts_*)
                    if event.text and (
                        event.text.startswith('/admin')
                        or event.text.startswith('/parse')
                        or event.text.startswith('/set_send_time')
                        or event.text.startswith('/alerts')
                    ):
                        return await handler(event, data)

                    logger.debug(f"🚫 Group mode disabled, ignoring: {repr(event.text or '')[:50]}")
                    return  # Игнорируем

            return await handler(event, data)
        
        @self.dp.callback_query.outer_middleware()
        async def group_callback_filter_middleware(handler, event: types.CallbackQuery, data):
            """Блокирует callback в группах если group_mode_enabled = False.
            Пропускает callbacks когда у пользователя активен FSM-диалог.
            """
            if event.message:
                chat_type = event.message.chat.type
                if chat_type in ["group", "supergroup"]:
                    if not feature_flags.group_mode_enabled:
                        # Проверяем активный FSM-стейт
                        fsm_context = data.get("state")
                        if fsm_context is not None:
                            current_state = await fsm_context.get_state()
                            if current_state is not None:
                                return await handler(event, data)

                        # FSM не активен — разрешаем только admin callbacks
                        if event.data and not event.data.startswith('admin'):
                            await event.answer("⛔ Бот отключён в этой группе", show_alert=True)
                            return

            return await handler(event, data)
        
        # Подключаем новые роутеры для MVP сценариев
        try:
            from bot.handlers import market_router, evaluation_router, admin_router, parse_router
            self.dp.include_router(market_router)
            self.dp.include_router(evaluation_router)
            self.dp.include_router(admin_router)
            self.dp.include_router(parse_router)
            logger.info("✅ MVP handlers (market, evaluation, admin, parse_control) registered")
        except ImportError as e:
            logger.warning(f"⚠️ Could not import MVP handlers: {e}")
        
        # Существующие обработчики
        self.dp.message(Command("start"))(self.start_command)
        self.dp.message(Command("subscribe"))(self.subscribe_command)
        self.dp.message(Command("unsubscribe"))(self.unsubscribe_command)
        self.dp.message(Command("download"))(self.download_command)
        self.dp.message(Command("analogs"))(self.analogs_command)
        self.dp.message(Command("help"))(self.help_command)
        
        # Callback handler для кнопок /start
        from aiogram import F
        start_callbacks = F.data.startswith("start_")
        self.dp.callback_query(start_callbacks)(self.handle_start_callback)
        
        # Callback handler ТОЛЬКО для старых callback-ов (analogs_, back_to_lot_, usage_)
        # НЕ перехватывает market_*, eval_*, admin_* - они обрабатываются роутерами
        legacy_callbacks = F.data.startswith("analogs_") | F.data.startswith("back_to_lot_") | F.data.startswith("usage_") | F.data.startswith("back_from_usage_")
        self.dp.callback_query(legacy_callbacks)(self.handle_callback)
    
    async def start_command(self, message: types.Message):
        chat_type = message.chat.type
        
        # В private_chat_mode запоминаем chat_id для отправки уведомлений
        if self._private_chat_mode and chat_type == "private":
            self._private_chat_id = message.chat.id
            logger.info(f"🧪 Private chat mode: сохранён chat_id {self._private_chat_id}")
        
        # Создаём клавиатуру с основными действиями
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [
                InlineKeyboardButton(text="📈 Анализ рынка", callback_data="start_market"),
                InlineKeyboardButton(text="🎯 Оценка лота", callback_data="start_evaluate"),
            ],
            [
                InlineKeyboardButton(text="❓ Помощь", callback_data="start_help"),
                InlineKeyboardButton(text="⚙️ Админ-панель", callback_data="start_admin"),
            ],
            [
                InlineKeyboardButton(text="📖 Документация", url="http://45.11.93.22"),
            ]
        ])
        
        if chat_type in ["group", "supergroup"]:
            welcome_text = (
                "🏢 *Бот анализа коммерческой недвижимости*\n\n"
                "Бот запущен в группе!\n\n"
                "*Выберите действие:*"
            )
        elif self._private_chat_mode:
            welcome_text = (
                "🏢 *Бот анализа коммерческой недвижимости*\n\n"
                "🧪 *Тестовый режим* — все функции доступны\n\n"
                "📊 *Что умеет бот:*\n"
                "• Анализировать рынок по адресу\n"
                "• Оценивать лоты с torgi.gov.ru\n"
                "• Рассчитывать инвестиционные метрики\n\n"
                "*Выберите действие:*"
            )
        else:
            welcome_text = (
                "🏢 *Бот анализа коммерческой недвижимости*\n\n"
                "Помогаю анализировать рынок коммерческой недвижимости "
                "и находить выгодные лоты на торгах.\n\n"
                "📊 *Что умеет бот:*\n"
                "• Анализировать цены в локации\n"
                "• Оценивать лоты по ID или ссылке\n"
                "• Сравнивать с рыночными аналогами\n\n"
                "*Выберите действие:*"
            )
        
        await message.answer(welcome_text, parse_mode="Markdown", reply_markup=keyboard)
    
    async def handle_start_callback(self, callback: types.CallbackQuery):
        """Обработчик кнопок из меню /start"""
        action = callback.data.replace("start_", "")
        
        if action == "market":
            await callback.message.answer(
                "📈 *Анализ рынка*\n\n"
                "Отправьте команду /market и следуйте инструкциям.\n\n"
                "Бот запросит:\n"
                "1️⃣ Адрес объекта\n"
                "2️⃣ Сегмент недвижимости\n"
                "3️⃣ Тип сделки (аренда/продажа)\n\n"
                "И покажет рыночные цены в локации.",
                parse_mode="Markdown"
            )
        elif action == "evaluate":
            await callback.message.answer(
                "🎯 *Оценка лота*\n\n"
                "Отправьте команду /evaluate и следуйте инструкциям.\n\n"
                "Можно ввести:\n"
                "• Адрес объекта\n"
                "• ID лота с torgi.gov.ru\n"
                "• Ссылку на лот\n\n"
                "Бот рассчитает GAP, доходность и даст вердикт.",
                parse_mode="Markdown"
            )
        elif action == "help":
            await self.help_command(callback.message)
        elif action == "admin":
            await callback.message.answer(
                "⚙️ *Панель администратора*\n\n"
                "Отправьте команду /admin для доступа к настройкам.\n\n"
                "Доступно только администраторам.",
                parse_mode="Markdown"
            )
        
        await callback.answer()
    
    async def subscribe_command(self, message: types.Message):
        """Подписка на уведомления о работе парсинга (bot_data/subscribers.json)."""
        from bot.subscribers import add_subscriber
        try:
            added = add_subscriber(message.chat.id)
        except Exception as e:
            logger.error(f"subscribe error: {e}")
            await message.answer("❌ Не удалось оформить подписку. Попробуйте позже.")
            return
        if added:
            await message.answer(
                "✅ Вы подписаны на уведомления о работе парсинга.\n\n"
                "Если парсинг перестанет работать — вы получите сообщение. "
                "Отписаться: /unsubscribe"
            )
        else:
            await message.answer("ℹ️ Вы уже подписаны на уведомления. Отписаться: /unsubscribe")

    async def unsubscribe_command(self, message: types.Message):
        """Отписка от уведомлений о работе парсинга."""
        from bot.subscribers import remove_subscriber
        try:
            removed = remove_subscriber(message.chat.id)
        except Exception as e:
            logger.error(f"unsubscribe error: {e}")
            await message.answer("❌ Не удалось отписаться. Попробуйте позже.")
            return
        if removed:
            await message.answer("✅ Вы отписаны от уведомлений о работе парсинга.")
        else:
            await message.answer("ℹ️ Вы не были подписаны.")
    
    async def analogs_command(self, message: types.Message):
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
                from core.geocoder import geocode_address
                
                # Геокодируем для получения координат и района
                geo_result = await geocode_address(address)
                lot_coords = None
                district = ""
                city = ""
                if geo_result.success:
                    lot_coords = (geo_result.longitude, geo_result.latitude)
                    district = geo_result.district
                    city = geo_result.city
                
                search_radius = CONFIG.get('area_search_radius', 5.0)
                offers = await AnalogSearchService.find_analogs_for_address(
                    address,
                    radius_km=search_radius,
                    district=district,
                    city=city,
                    lot_coords=lot_coords,
                )
                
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
        from core.schedule_utils import get_schedule_times
        parse_time, send_time, offset = get_schedule_times()
        help_text = (
            "🤖 *Справка по командам бота*\n\n"
            "*📊 Анализ и оценка:*\n"
            "• `/market` - анализ рынка по адресу (результаты пишутся в таблицу)\n"
            "• `/evaluate` - оценка лота по KPI (результаты пишутся в таблицу)\n\n"
            "*🔍 Поиск:*\n"
            "• `/analogs [адрес]` - быстрый поиск аналогов\n\n"
            "*🏗 Парсинг и расписание* (админ):\n"
            f"• Парсинг CIAN ежедневно в *{parse_time} МСК*\n"
            f"• Отправка лотов в *{send_time} МСК* (parse = send − {offset}ч)\n"
            "• `/parse_start` / `/parse_stop` - вкл/выкл плановый парсинг\n"
            "• `/parse_now` - запустить парсинг немедленно\n"
            "• `/parse_status` - статус парсинга и расписание\n"
            "• `/set_send_time HH:MM` - настроить время отправки\n"
            "• `/alerts_on` / `/alerts_off` - вкл/выкл рассылку «не работает» подписчикам\n\n"
            "*⚙️ Прочее:*\n"
            "• `/start` - начать работу с ботом\n"
            "• `/subscribe` / `/unsubscribe` - уведомления о работе парсинга\n"
            "• `/download` - выгрузить данные (lots_all, cian_sale_all, cian_rent_all)\n"
            "• `/admin` - панель администратора\n"
            "• `/help` - эта справка\n\n"
            "*Примеры использования:*\n"
            "• `/market` → ввод адреса → параметры → результат\n"
            "• `/evaluate` → ввод данных лота → вердикт\n"
            "• `/analogs Москва, Тверская улица, 1`\n\n"
            "*О боте:*\n"
            "Бот анализирует лоты коммерческой недвижимости на торгах "
            "и предоставляет детальную аналитику с рекомендациями.\n\n"
            "📚 [Руководство администратора](https://teletype.in/@sidnevart/sJSJyV16-eW)\n\n"
            "🎯 Автоматические уведомления отправляются в группу."
        )

        await message.answer(help_text, parse_mode="Markdown")
    
    async def handle_callback(self, callback: types.CallbackQuery):
        self._request_count += 1
        self._active_requests += 1
        self._max_concurrent = max(self._max_concurrent, self._active_requests)
        
        data = callback.data
        user_id = callback.from_user.id
        username = callback.from_user.username or callback.from_user.first_name or "Пользователь"
        
        await callback.answer("🔍 Обрабатываю запрос...")
        
        try:
            async with self._semaphore:
                if data.startswith("analogs_"):
                    await self._handle_analogs_callback(callback, data, username)
                elif data.startswith("back_to_lot_"):
                    await self._handle_back_to_lot_callback(callback, data, username)
                elif data.startswith("usage_"):  
                    await self._handle_usage_callback(callback, data, username)
                elif data.startswith("back_from_usage_"):  
                    await self._handle_back_from_usage_callback(callback, data, username)
                # else: другие callback обрабатываются MVP роутерами
                    
        except Exception as e:
            logger.error(f"Error in callback handler for user {user_id}: {e}")
            await callback.message.answer(
                f"❌ **Ошибка обработки запроса** (от {username})\n\n"
                "Попробуйте позже или используйте команду `/analogs [адрес]`",
                parse_mode="Markdown"
            )
        finally:
            self._active_requests -= 1
            
            if self._request_count % 10 == 0:
                uptime = time.time() - self._start_time
                logger.info(f"📊 Bot stats: {self._request_count} requests, "
                        f"max concurrent: {self._max_concurrent}, "
                        f"uptime: {uptime:.0f}s, "
                        f"active: {self._active_requests}")
    
    async def _handle_analogs_callback(self, callback: types.CallbackQuery, data: str, username: str):
        lot_uuid = data.replace("analogs_", "")
        try:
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
            lot.source = "google_sheet"
            
            loading_text = (
                f"🔍 **{username}** ищет аналоги...\n\n"
                f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                f"📍 **Адрес:** {lot.address}\n"
                f"📐 **Площадь:** {lot.area:,.0f} м²\n\n"
                "⏳ Поиск в базе данных..."
            )
            
            back_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_to_lot_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                loading_text,
                parse_mode="Markdown",
                reply_markup=back_keyboard
            )
            
            from .analog_search import AnalogSearchService
            # Используем радиус из конфига
            search_radius = CONFIG.get('area_search_radius', 5.0)
            offers = await AnalogSearchService.find_analogs_for_lot_uuid(lot_uuid, radius_km=search_radius)
            
            if offers:
                from .message_formatter import MessageFormatter
                analogs_text = MessageFormatter.format_analogs_with_lot_info(lot, offers)
                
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
        lot_uuid = data.replace("back_to_lot_", "")
        
        try:
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден**\n\nUUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            from .message_formatter import MessageFormatter
            daily_lot_number = getattr(lot, 'daily_lot_number', None)
            message_text = MessageFormatter.format_lot_analysis(lot, daily_lot_number)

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
        # Определяем куда отправлять: в личный чат (тест) или группу (production)
        if self._private_chat_mode and self._private_chat_id:
            target_chat_id = self._private_chat_id
            logger.info(f"🧪 Отправка в личный чат: {target_chat_id}")
        else:
            target_chat_id = self.group_id
        
        if not target_chat_id:
            logger.warning("No chat id configured to send lot analysis")
            return

        self.daily_lot_counter += 1
        self._save_daily_counter()
        
        try:
            from .message_formatter import MessageFormatter
            message_text = MessageFormatter.format_lot_analysis(lot)
            
            logger.info(f"🔬 ДИАГНОСТИКА отправки лота:")
            logger.info(f"   Лот ID: {lot.id}")
            logger.info(f"   Лот UUID: {lot.uuid} (тип: {type(lot.uuid)})")
            logger.info(f"   Название: {lot.name[:50]}...")
            logger.info(f"   Адрес: {lot.address}")
            
            lot_uuid_str = str(lot.uuid)
            
            keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔗 Открыть торги", url=lot.auction_url)],
                [InlineKeyboardButton(text="📊 Найти аналоги", callback_data=f"analogs_{lot_uuid_str}")],
                [InlineKeyboardButton(text="🎯 Использование", callback_data=f"usage_{lot_uuid_str}")]
            ])
            
            logger.info(f"📊 Создаем кнопки с UUID: {lot_uuid_str}")
            
            await self.bot.send_message(
                chat_id=target_chat_id,
                text=message_text,
                parse_mode="Markdown",
                reply_markup=keyboard,
                disable_web_page_preview=True
            )
            
            await asyncio.sleep(self._rate_limit_delay)
            
            logger.info(f"Lot analysis sent to chat {target_chat_id} with UUID {lot_uuid_str}")
            
        except Exception as e:
            logger.error(f"Failed to send lot analysis to chat {target_chat_id}: {e}")
    

    async def _handle_usage_callback(self, callback: types.CallbackQuery, data: str, username: str):
        lot_uuid = data.replace("usage_", "")
        
        try:
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден** (запрос от {username})\n\n"
                    f"UUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            loading_text = (
                f"🎯 **{username}** запросил анализ использования...\n\n"
                f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
                f"📍 **Адрес:** {lot.address}\n"
                f"📐 **Площадь:** {lot.area:,.0f} м²\n\n"
                "🤖 ИИ анализирует возможности использования..."
            )
            
            back_keyboard = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔙 Назад к лоту", callback_data=f"back_from_usage_{lot_uuid}")]
            ])
            
            await callback.message.edit_text(
                loading_text,
                parse_mode="Markdown",
                reply_markup=back_keyboard
            )
            
            usage_analysis = await self._analyze_lot_usage_with_gpt(lot)
            
            if usage_analysis:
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
        lot_uuid = data.replace("back_from_usage_", "")
        
        try:
            from parser.google_sheets import find_lot_by_uuid
            lot = find_lot_by_uuid(lot_uuid)
            
            if not lot:
                await callback.message.edit_text(
                    f"❌ **Лот не найден**\n\nUUID: `{lot_uuid[:8]}...`",
                    parse_mode="Markdown"
                )
                return
            
            from .message_formatter import MessageFormatter
            message_text = MessageFormatter.format_lot_analysis(lot)
            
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
        today = datetime.now().date()
        if today != self.current_date:
            self.daily_lot_counter = 0
            self.current_date = today
            logger.info(f"🔄 Сброс счетчика лотов на новый день: {today}")
    
    async def send_lot_analysis(self, lot: Lot):
        if not self.group_id:
            logger.warning("No group id configured to send lot analysis")
            return
        
        try:
            from .message_formatter import MessageFormatter

            self._reset_daily_counter_if_needed()
            self.daily_lot_counter += 1
            self._save_daily_counter()
            message_text = MessageFormatter.format_lot_analysis(lot, self.daily_lot_counter)
            
            
            logger.info(f"📊 Отправляем лот #{self.daily_lot_counter} за сегодня: {lot.uuid}")
            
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
        if not lots:
            return
        
        self._reset_daily_counter_if_needed()
        
        for lot in lots:
            if self._should_notify_about_lot(lot):
                await self.send_lot_analysis(lot)
                await asyncio.sleep(1)
    
    def _should_notify_about_lot(self, lot: Lot) -> bool:
        return True 
    
    async def send_daily_summary(self, total_lots: int, recommended_lots: int):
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
        logger.info("Starting Telegram bot polling...")
        
        try:
            # Добавляем параметры для стабильности polling
            await self.dp.start_polling(
                self.bot,
                polling_timeout=30,  # Таймаут ожидания updates
                handle_signals=False,  # Не перехватываем сигналы (оставляем родителю)
                close_bot_session=True,  # Закрываем сессию при остановке
                allowed_updates=["message", "callback_query"],  # Только нужные updates
            )
        except asyncio.CancelledError:
            logger.info("Bot polling cancelled")
        except Exception as e:
            logger.error(f"Bot polling error: {e}")
            raise
    
    async def stop(self):
        await self.bot.session.close()
        logger.info("Telegram bot stopped")
