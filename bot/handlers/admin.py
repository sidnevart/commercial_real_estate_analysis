"""
Админ-панель бота

Позволяет администраторам:
- Просматривать статистику
- Управлять настройками KPI
- Включать/выключать уведомления о новых лотах
- Управлять парсером
"""

import logging
import os
from aiogram import Router, types, F
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup

from core.config import CONFIG, update_config
from core.feature_flags import feature_flags, toggle_parser

logger = logging.getLogger(__name__)

admin_router = Router(name="admin")

# Супер-админ задаётся только окружением конкретного deployment. Нулевое
# значение намеренно отключает эту роль и не открывает доступ посторонним.
try:
    SUPER_ADMIN_ID = int(os.getenv("SUPER_ADMIN_ID", "0") or 0)
except ValueError:
    SUPER_ADMIN_ID = 0


def is_super_admin(user_id: int) -> bool:
    """Проверка, является ли пользователь главным админом"""
    return SUPER_ADMIN_ID > 0 and user_id == SUPER_ADMIN_ID


# ID администраторов
def get_admin_ids() -> set:
    """Получить список ID администраторов"""
    admin_ids = set()
    
    # Из переменной окружения
    admin_ids_str = os.getenv('ADMIN_USER_IDS') or os.getenv('ADMIN_IDS', '')
    if admin_ids_str:
        for id_str in admin_ids_str.split(','):
            try:
                admin_ids.add(int(id_str.strip()))
            except ValueError:
                pass
    
    # Из конфига
    config_admin_ids = CONFIG.get('admin_user_ids', CONFIG.get('admin_ids', []))
    if isinstance(config_admin_ids, list):
        admin_ids.update(config_admin_ids)
    
    # Из файла (динамически добавленные)
    file_admins = load_admins_from_file()
    admin_ids.update(file_admins)
    
    return admin_ids


def is_admin(user_id: int) -> bool:
    """Проверка, является ли пользователь администратором"""
    admin_ids = get_admin_ids()
    
    # Fail closed: initial setup happens through deployment configuration, not
    # by exposing the production admin panel to every Telegram user.
    if not admin_ids:
        logger.error("Admin IDs are not configured; denying admin access")
        return False
    
    return user_id in admin_ids


class AdminStates(StatesGroup):
    """Состояния для админ-панели"""
    editing_radius = State()
    editing_yield = State()
    editing_capitalization = State()
    adding_admin = State()
    removing_admin = State()


# Хранилище админов (в памяти + файл)
ADMIN_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), 'bot_data', 'admins.json')


def load_admins_from_file() -> set:
    """Загрузить админов из файла"""
    try:
        if os.path.exists(ADMIN_FILE):
            import json
            with open(ADMIN_FILE, 'r') as f:
                data = json.load(f)
                return set(data.get('admin_ids', []))
    except Exception as e:
        logger.error(f"Error loading admins: {e}")
    return set()


def save_admins_to_file(admin_ids: set):
    """Сохранить админов в файл"""
    try:
        import json
        os.makedirs(os.path.dirname(ADMIN_FILE), exist_ok=True)
        with open(ADMIN_FILE, 'w') as f:
            json.dump({'admin_ids': list(admin_ids)}, f)
    except Exception as e:
        logger.error(f"Error saving admins: {e}")


def add_admin(user_id: int) -> bool:
    """Добавить админа"""
    admin_ids = get_admin_ids()
    if user_id in admin_ids:
        return False
    admin_ids.add(user_id)
    save_admins_to_file(admin_ids)
    return True


def remove_admin(user_id: int) -> bool:
    """Удалить админа"""
    admin_ids = get_admin_ids()
    if user_id not in admin_ids:
        return False
    admin_ids.discard(user_id)
    save_admins_to_file(admin_ids)
    return True


# =====================
# КЛАВИАТУРЫ
# =====================

def get_admin_main_keyboard(user_id: int = None) -> InlineKeyboardMarkup:
    """Главное меню админки"""
    parser_on = feature_flags.parser_enabled
    torgi_parser_on = feature_flags.torgi_parser_enabled
    notifications_on = feature_flags.notifications_enabled
    group_mode_on = feature_flags.group_mode_enabled
    
    buttons = [
        [InlineKeyboardButton(
            text="📊 Статистика системы", 
            callback_data="admin_stats"
        )],
        [InlineKeyboardButton(
            text="⚙️ Настройки KPI", 
            callback_data="admin_settings"
        )],
        [InlineKeyboardButton(
            text=f"👥 Работа в группах {'✅' if group_mode_on else '❌'}", 
            callback_data="admin_group_mode"
        )],
        [InlineKeyboardButton(
            text=f"🔔 Рассылка новых лотов {'✅' if notifications_on else '❌'}", 
            callback_data="admin_notifications"
        )],
        [InlineKeyboardButton(
            text=f"🏛️ Парсер torgi.gov.ru {'✅' if torgi_parser_on else '❌'}", 
            callback_data="admin_torgi_parser"
        )],
        [InlineKeyboardButton(
            text=f"🔧 Парсер CIAN {'✅' if parser_on else '❌'}", 
            callback_data="admin_parser"
        )],
    ]
    
    # Управление админами — только для главного админа
    if user_id and is_super_admin(user_id):
        buttons.append([
            InlineKeyboardButton(
                text="👥 Управление админами", 
                callback_data="admin_manage_admins"
            )
        ])
    
    buttons.append([
        InlineKeyboardButton(text="❌ Закрыть", callback_data="admin_close")
    ])
    
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def get_notifications_keyboard() -> InlineKeyboardMarkup:
    """Меню управления уведомлениями"""
    is_enabled = feature_flags.notifications_enabled
    toggle_text = "🔴 Выключить рассылку" if is_enabled else "🟢 Включить рассылку"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=toggle_text, callback_data="admin_toggle_notifications")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


def get_settings_keyboard() -> InlineKeyboardMarkup:
    """Меню настроек KPI"""
    radius = CONFIG.get('area_search_radius', 5)
    yield_thresh = CONFIG.get('market_yield_threshold', 10)
    cap_thresh = CONFIG.get('min_capitalization_percent', 10)
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(
            text=f"📍 Радиус поиска: {radius} км", 
            callback_data="admin_edit_radius"
        )],
        [InlineKeyboardButton(
            text=f"📈 Мин. доходность: {yield_thresh}%", 
            callback_data="admin_edit_yield"
        )],
        [InlineKeyboardButton(
            text=f"💰 Мин. капитализация: {cap_thresh}%", 
            callback_data="admin_edit_capitalization"
        )],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


def get_parser_keyboard() -> InlineKeyboardMarkup:
    """Меню управления парсером CIAN"""
    is_enabled = feature_flags.parser_enabled
    toggle_text = "🔴 Выключить" if is_enabled else "🟢 Включить"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=toggle_text, callback_data="admin_toggle_parser")],
        [InlineKeyboardButton(text="🔄 Запустить сейчас", callback_data="admin_run_parser")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


def get_torgi_parser_keyboard() -> InlineKeyboardMarkup:
    """Меню управления парсером torgi.gov.ru"""
    is_enabled = feature_flags.torgi_parser_enabled
    toggle_text = "🔴 Выключить" if is_enabled else "🟢 Включить"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=toggle_text, callback_data="admin_toggle_torgi_parser")],
        [InlineKeyboardButton(text="🔄 Запустить сейчас", callback_data="admin_run_torgi_parser")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


def get_group_mode_keyboard() -> InlineKeyboardMarkup:
    """Меню управления режимом работы в группах"""
    is_enabled = feature_flags.group_mode_enabled
    toggle_text = "🔴 Выключить в группах" if is_enabled else "🟢 Включить в группах"
    
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=toggle_text, callback_data="admin_toggle_group_mode")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


def get_admin_management_keyboard() -> InlineKeyboardMarkup:
    """Меню управления админами"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📋 Список админов", callback_data="admin_list_admins")],
        [InlineKeyboardButton(text="➕ Добавить админа", callback_data="admin_add_admin")],
        [InlineKeyboardButton(text="➖ Удалить админа", callback_data="admin_remove_admin")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])


# =====================
# ХЭНДЛЕРЫ
# =====================

@admin_router.message(Command("admin"))
async def cmd_admin(message: types.Message, state: FSMContext):
    """Открыть админ-панель"""
    await state.clear()
    
    if not is_admin(message.from_user.id):
        await message.answer("⛔ У вас нет доступа к этой команде.")
        return
    
    # Статусы в понятном формате
    parser_on = feature_flags.parser_enabled
    notifications_on = feature_flags.notifications_enabled
    local_mode = feature_flags.local_mode
    
    text = (
        "⚙️ <b>Панель управления</b>\n\n"
        
        "<b>📌 Текущий режим работы:</b>\n"
    )
    
    if local_mode:
        text += "🏠 Локальный (работа с CSV-файлами, без парсинга)\n\n"
    else:
        text += "🚀 Боевой (полный функционал)\n\n"
    
    text += (
        "<b>🔔 Модули системы:</b>\n"
        f"• Рассылка новых лотов: {'✅ Включена' if notifications_on else '❌ Выключена'}\n"
        f"• Парсер CIAN: {'✅ Работает' if parser_on else '❌ Остановлен'}\n\n"
        
        "<b>📐 Настройки KPI:</b>\n"
        f"• Радиус поиска аналогов: {CONFIG.get('area_search_radius', 5)} км\n"
        f"• Мин. доходность: {CONFIG.get('market_yield_threshold', 10)}%\n"
        f"• Мин. капитализация: {CONFIG.get('min_capitalization_percent', 10)}%\n\n"
        
        "👇 <b>Выберите раздел:</b>"
    )
    
    await message.answer(text, reply_markup=get_admin_main_keyboard(message.from_user.id))


@admin_router.callback_query(F.data == "admin_close")
async def handle_admin_close(callback: types.CallbackQuery):
    """Закрыть админ-панель"""
    await callback.answer()
    await callback.message.delete()


@admin_router.callback_query(F.data == "admin_back_main")
async def handle_back_to_main(callback: types.CallbackQuery, state: FSMContext):
    """Назад в главное меню"""
    await callback.answer()
    await state.clear()
    
    parser_on = feature_flags.parser_enabled
    notifications_on = feature_flags.notifications_enabled
    
    text = (
        "⚙️ <b>Панель управления</b>\n\n"
        f"🔔 Рассылка: {'✅' if notifications_on else '❌'}\n"
        f"🔧 Парсер: {'✅' if parser_on else '❌'}\n\n"
        "Выберите раздел:"
    )
    
    await callback.message.edit_text(text, reply_markup=get_admin_main_keyboard(callback.from_user.id))


# =====================
# СТАТИСТИКА
# =====================

@admin_router.callback_query(F.data == "admin_stats")
async def handle_stats(callback: types.CallbackQuery):
    """Показать статистику"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    try:
        from core.deduplication_db import dedup_db
        stats = dedup_db.get_stats()
        
        total_lots = stats.get('total_lots', 0)
        total_offers = stats.get('total_offers', 0)
        
        text = (
            "📊 <b>Статистика системы</b>\n\n"
            
            "<b>📦 База данных:</b>\n"
            f"• Лотов в базе: {total_lots:,}\n"
            f"• Предложений CIAN: {total_offers:,}\n\n"
            
            "<b>⚙️ Состояние модулей:</b>\n"
            f"• Рассылка лотов: {'✅ Работает' if feature_flags.notifications_enabled else '❌ Выключена'}\n"
            f"• Парсер CIAN: {'✅ Работает' if feature_flags.parser_enabled else '❌ Остановлен'}\n"
            f"• GPT-аналитика: {'✅ Включена' if feature_flags.gpt_enabled else '❌ Выключена'}\n"
        )
        
    except Exception as e:
        logger.error(f"Stats error: {e}")
        text = f"❌ Ошибка загрузки статистики:\n{e}"
    
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_back_main")]
    ])
    
    await callback.message.edit_text(text, reply_markup=keyboard)


# =====================
# УВЕДОМЛЕНИЯ О ЛОТАХ
# =====================

@admin_router.callback_query(F.data == "admin_notifications")
async def handle_notifications(callback: types.CallbackQuery):
    """Меню управления уведомлениями"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    is_enabled = feature_flags.notifications_enabled
    
    text = (
        "🔔 <b>Рассылка новых лотов</b>\n\n"
        f"Текущий статус: {'✅ Включена' if is_enabled else '❌ Выключена'}\n\n"
        "<b>Что это?</b>\n"
        "Когда парсер находит новые выгодные лоты, "
        "бот автоматически отправляет их в рабочую группу.\n\n"
        "<b>Когда рассылка?</b>\n"
        "Каждый день в 13:00 МСК — лоты за вчерашний день.\n\n"
        "👇 <b>Управление:</b>"
    )
    
    await callback.message.edit_text(text, reply_markup=get_notifications_keyboard())


@admin_router.callback_query(F.data == "admin_toggle_notifications")
async def handle_toggle_notifications(callback: types.CallbackQuery):
    """Переключить уведомления"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    # Переключаем флаг
    new_value = not feature_flags.notifications_enabled
    feature_flags.set_flag('notifications_enabled', new_value)
    
    status = "✅ включена" if new_value else "❌ выключена"
    await callback.answer(f"Рассылка {status}", show_alert=True)
    
    # Обновляем сообщение
    text = (
        "🔔 <b>Рассылка новых лотов</b>\n\n"
        f"Текущий статус: {'✅ Включена' if new_value else '❌ Выключена'}\n\n"
        "<b>Что это?</b>\n"
        "Когда парсер находит новые выгодные лоты, "
        "бот автоматически отправляет их в рабочую группу.\n\n"
        "<b>Когда рассылка?</b>\n"
        "Каждый день в 13:00 МСК — лоты за вчерашний день.\n\n"
        "👇 <b>Управление:</b>"
    )
    
    await callback.message.edit_text(text, reply_markup=get_notifications_keyboard())


# =====================
# НАСТРОЙКИ KPI
# =====================

@admin_router.callback_query(F.data == "admin_settings")
async def handle_settings(callback: types.CallbackQuery):
    """Меню настроек KPI"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    radius = CONFIG.get('area_search_radius', 5)
    yield_thresh = CONFIG.get('market_yield_threshold', 10)
    cap_thresh = CONFIG.get('min_capitalization_percent', 10)
    
    text = (
        "⚙️ <b>Настройки KPI</b>\n\n"
        
        "<b>Что это значит:</b>\n\n"
        
        f"📍 <b>Радиус поиска: {radius} км</b>\n"
        "В каком радиусе от объекта искать аналоги для сравнения цен.\n\n"
        
        f"📈 <b>Мин. доходность: {yield_thresh}%</b>\n"
        "Минимальная годовая доходность, при которой лот считается выгодным.\n"
        "Формула: (аренда в год) / (цена покупки) × 100%\n\n"
        
        f"💰 <b>Мин. капитализация: {cap_thresh}%</b>\n"
        "На сколько % цена объекта должна быть ниже рынка.\n\n"
        
        "👇 <b>Нажмите для изменения:</b>"
    )
    
    await callback.message.edit_text(text, reply_markup=get_settings_keyboard())


@admin_router.callback_query(F.data == "admin_edit_radius")
async def handle_edit_radius(callback: types.CallbackQuery, state: FSMContext):
    """Редактирование радиуса"""
    await callback.answer()
    
    current = CONFIG.get('area_search_radius', 5)
    
    text = (
        "📍 <b>Радиус поиска аналогов</b>\n\n"
        f"Сейчас: <b>{current} км</b>\n\n"
        "Введите новое значение (от 1 до 20 км):\n\n"
        "<i>Рекомендации:\n"
        "• 2-3 км — для центра города\n"
        "• 5 км — стандартное значение\n"
        "• 10+ км — для области</i>"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(AdminStates.editing_radius)


@admin_router.message(AdminStates.editing_radius)
async def handle_radius_input(message: types.Message, state: FSMContext):
    """Обработка ввода радиуса"""
    try:
        value = float(message.text.strip().replace(',', '.'))
        if value < 1 or value > 20:
            raise ValueError("Значение должно быть от 1 до 20")
        
        update_config('area_search_radius', value)
        await state.clear()
        
        await message.answer(
            f"✅ Радиус изменён на <b>{value} км</b>",
            reply_markup=get_settings_keyboard()
        )
    except ValueError as e:
        await message.answer(f"⚠️ Ошибка: введите число от 1 до 20")


@admin_router.callback_query(F.data == "admin_edit_yield")
async def handle_edit_yield(callback: types.CallbackQuery, state: FSMContext):
    """Редактирование порога доходности"""
    await callback.answer()
    
    current = CONFIG.get('market_yield_threshold', 10)
    
    text = (
        "📈 <b>Минимальная доходность</b>\n\n"
        f"Сейчас: <b>{current}%</b>\n\n"
        "Введите новое значение (от 1 до 50%):\n\n"
        "<i>Рекомендации:\n"
        "• 8-10% — консервативно\n"
        "• 10-15% — стандартно\n"
        "• 15-20% — агрессивно</i>"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(AdminStates.editing_yield)


@admin_router.message(AdminStates.editing_yield)
async def handle_yield_input(message: types.Message, state: FSMContext):
    """Обработка ввода доходности"""
    try:
        value = float(message.text.strip().replace(',', '.').replace('%', ''))
        if value < 1 or value > 50:
            raise ValueError()
        
        update_config('market_yield_threshold', value)
        await state.clear()
        
        await message.answer(
            f"✅ Мин. доходность изменена на <b>{value}%</b>",
            reply_markup=get_settings_keyboard()
        )
    except ValueError:
        await message.answer("⚠️ Ошибка: введите число от 1 до 50")


@admin_router.callback_query(F.data == "admin_edit_capitalization")
async def handle_edit_capitalization(callback: types.CallbackQuery, state: FSMContext):
    """Редактирование порога капитализации"""
    await callback.answer()
    
    current = CONFIG.get('min_capitalization_percent', 10)
    
    text = (
        "💰 <b>Минимальная капитализация</b>\n\n"
        f"Сейчас: <b>{current}%</b>\n\n"
        "На сколько % цена должна быть ниже рынка.\n\n"
        "Введите значение (от -50 до 50%):\n\n"
        "<i>Примеры:\n"
        "• 10% — объект на 10% дешевле рынка\n"
        "• 0% — объект по рыночной цене\n"
        "• -10% — объект на 10% дороже рынка</i>"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(AdminStates.editing_capitalization)


@admin_router.message(AdminStates.editing_capitalization)
async def handle_capitalization_input(message: types.Message, state: FSMContext):
    """Обработка ввода капитализации"""
    try:
        value = float(message.text.strip().replace(',', '.').replace('%', ''))
        if value < -50 or value > 50:
            raise ValueError()
        
        update_config('min_capitalization_percent', value)
        await state.clear()
        
        await message.answer(
            f"✅ Мин. капитализация изменена на <b>{value}%</b>",
            reply_markup=get_settings_keyboard()
        )
    except ValueError:
        await message.answer("⚠️ Ошибка: введите число от -50 до 50")


# =====================
# ПАРСЕР
# =====================

@admin_router.callback_query(F.data == "admin_parser")
async def handle_parser(callback: types.CallbackQuery):
    """Меню управления парсером"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    is_enabled = feature_flags.parser_enabled
    local_mode = feature_flags.local_mode
    
    text = (
        "🔧 <b>Парсер CIAN</b>\n\n"
        f"Статус: {'✅ Работает' if is_enabled else '❌ Остановлен'}\n\n"
    )
    
    if local_mode:
        text += (
            "⚠️ <b>Локальный режим включён</b>\n"
            "Парсер отключён, система работает с CSV-файлами.\n"
            "Для включения парсера нужно отключить локальный режим.\n"
        )
    else:
        text += (
            "<b>Что делает парсер:</b>\n"
            "• Собирает данные о предложениях с CIAN\n"
            "• Запускается каждый день в 14:00 МСК\n"
            "• Сохраняет новые лоты в базу\n"
        )
    
    await callback.message.edit_text(text, reply_markup=get_parser_keyboard())


@admin_router.callback_query(F.data == "admin_toggle_parser")
async def handle_toggle_parser(callback: types.CallbackQuery):
    """Переключить парсер"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    if feature_flags.local_mode:
        await callback.answer("⚠️ В локальном режиме парсер недоступен", show_alert=True)
        return
    
    new_value = toggle_parser()
    status = "✅ включён" if new_value else "❌ выключен"
    await callback.answer(f"Парсер {status}", show_alert=True)
    
    # Обновляем меню
    text = (
        "🔧 <b>Парсер CIAN</b>\n\n"
        f"Статус: {'✅ Работает' if new_value else '❌ Остановлен'}\n\n"
        "<b>Что делает парсер:</b>\n"
        "• Собирает данные о предложениях с CIAN\n"
        "• Запускается каждый день в 14:00 МСК\n"
        "• Сохраняет новые лоты в базу\n"
    )
    
    await callback.message.edit_text(text, reply_markup=get_parser_keyboard())


@admin_router.callback_query(F.data == "admin_run_parser")
async def handle_run_parser(callback: types.CallbackQuery):
    """Запустить парсер вручную"""
    await callback.answer("⏳ Запуск парсера...")
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    if feature_flags.local_mode:
        await callback.answer("⚠️ В локальном режиме парсер недоступен", show_alert=True)
        return
    
    try:
        from bot.parser_runner import run_parser_now, is_parser_running

        if is_parser_running():
            await callback.answer("⏳ Парсер уже запущен, дождитесь завершения", show_alert=True)
            return

        await callback.message.edit_text(
            "🔧 <b>Парсер CIAN</b>\n\n"
            "⏳ <b>Парсер запущен...</b>\n"
            "Это может занять несколько минут."
        )

        # Запускаем в фоне (общий хелпер с /parse_now)
        started = run_parser_now(max_pages=5, production_mode=True)
        if started:
            await callback.answer("✅ Парсер запущен в фоне", show_alert=True)
        else:
            await callback.answer("⏳ Парсер уже запущен, дождитесь завершения", show_alert=True)

    except Exception as e:
        logger.error(f"Parser error: {e}")
        await callback.answer(f"❌ Ошибка: {e}", show_alert=True)


# =====================
# ПАРСЕР TORGI.GOV.RU
# =====================

@admin_router.callback_query(F.data == "admin_torgi_parser")
async def handle_torgi_parser(callback: types.CallbackQuery):
    """Меню управления парсером торгов"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    is_enabled = feature_flags.torgi_parser_enabled
    local_mode = feature_flags.local_mode
    
    text = (
        "🏛️ <b>Парсер torgi.gov.ru</b>\n\n"
        f"Статус: {'✅ Работает' if is_enabled else '❌ Остановлен'}\n\n"
    )
    
    if local_mode:
        text += (
            "⚠️ <b>Локальный режим включён</b>\n"
            "Парсер отключён, система работает с CSV-файлами.\n"
        )
    else:
        text += (
            "<b>Что делает парсер:</b>\n"
            "• Собирает лоты с государственных торгов\n"
            "• Фильтрует по площади (≥60 м²) и типу\n"
            "• Запускается каждый день в 14:00 МСК\n"
            "• Сохраняет новые лоты для анализа\n\n"
            "<b>Регионы:</b> Москва, Московская область\n"
        )
    
    await callback.message.edit_text(text, reply_markup=get_torgi_parser_keyboard())


@admin_router.callback_query(F.data == "admin_toggle_torgi_parser")
async def handle_toggle_torgi_parser(callback: types.CallbackQuery):
    """Переключить парсер торгов"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    if feature_flags.local_mode:
        await callback.answer("⚠️ В локальном режиме парсер недоступен", show_alert=True)
        return
    
    new_value = not feature_flags.torgi_parser_enabled
    feature_flags.set_flag('torgi_parser_enabled', new_value)
    
    status = "✅ включён" if new_value else "❌ выключен"
    await callback.answer(f"Парсер торгов {status}", show_alert=True)
    
    # Обновляем меню
    text = (
        "🏛️ <b>Парсер torgi.gov.ru</b>\n\n"
        f"Статус: {'✅ Работает' if new_value else '❌ Остановлен'}\n\n"
        "<b>Что делает парсер:</b>\n"
        "• Собирает лоты с государственных торгов\n"
        "• Фильтрует по площади (≥60 м²) и типу\n"
        "• Запускается каждый день в 14:00 МСК\n"
    )
    
    await callback.message.edit_text(text, reply_markup=get_torgi_parser_keyboard())


@admin_router.callback_query(F.data == "admin_group_mode")
async def handle_group_mode(callback: types.CallbackQuery):
    """Меню управления режимом работы в группах"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    is_enabled = feature_flags.group_mode_enabled
    
    text = (
        "👥 <b>Работа бота в группах</b>\n\n"
        f"Статус: {'✅ Включено' if is_enabled else '❌ Выключено'}\n\n"
        "<b>Когда выключено:</b>\n"
        "• Бот игнорирует все команды в группах\n"
        "• Пользователи не могут взаимодействовать с ботом\n"
        "• Уведомления всё ещё отправляются в группу\n\n"
        "<b>Когда включено:</b>\n"
        "• Все команды работают в группах\n"
        "• /market, /evaluate, /analogs доступны\n\n"
        "⚠️ <i>Рекомендуется держать выключенным и использовать бота в личных сообщениях</i>"
    )
    
    await callback.message.edit_text(text, reply_markup=get_group_mode_keyboard())


@admin_router.callback_query(F.data == "admin_toggle_group_mode")
async def handle_toggle_group_mode(callback: types.CallbackQuery):
    """Переключить режим работы в группах"""
    await callback.answer()
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    new_value = not feature_flags.group_mode_enabled
    feature_flags.set_flag('group_mode_enabled', new_value)
    
    status = "✅ включён" if new_value else "❌ выключен"
    await callback.answer(f"Режим группы {status}", show_alert=True)
    
    # Обновляем меню
    text = (
        "👥 <b>Работа бота в группах</b>\n\n"
        f"Статус: {'✅ Включено' if new_value else '❌ Выключено'}\n\n"
        "<b>Когда выключено:</b>\n"
        "• Бот игнорирует все команды в группах\n"
        "• Пользователи не могут взаимодействовать с ботом\n"
        "• Уведомления всё ещё отправляются в группу\n\n"
        "<b>Когда включено:</b>\n"
        "• Все команды работают в группах\n"
        "• /market, /evaluate, /analogs доступны\n\n"
        "⚠️ <i>Рекомендуется держать выключенным</i>"
    )
    
    await callback.message.edit_text(text, reply_markup=get_group_mode_keyboard())


@admin_router.callback_query(F.data == "admin_run_torgi_parser")
async def handle_run_torgi_parser(callback: types.CallbackQuery):
    """Запустить парсер торгов вручную"""
    await callback.answer("⏳ Запуск парсера торгов...")
    
    if not is_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    if feature_flags.local_mode:
        await callback.answer("⚠️ В локальном режиме парсер недоступен", show_alert=True)
        return
    
    try:
        import asyncio
        from parser.torgi_async import fetch_lots
        
        await callback.message.edit_text(
            "🏛️ <b>Парсер torgi.gov.ru</b>\n\n"
            "⏳ <b>Парсер запущен...</b>\n"
            "Собираем лоты с 20 страниц, это займёт ~1-2 минуты."
        )
        
        # Запускаем и ждём результат
        lots = await fetch_lots(max_pages=20)
        
        text = (
            "🏛️ <b>Парсер torgi.gov.ru</b>\n\n"
            f"✅ <b>Готово!</b>\n\n"
            f"📦 Найдено лотов: <b>{len(lots)}</b>\n"
        )
        
        if lots:
            text += "\n<b>Примеры:</b>\n"
            for lot in lots[:3]:
                text += f"• {lot.area}м², {lot.price:,.0f}₽\n"
        
        await callback.message.edit_text(text, reply_markup=get_torgi_parser_keyboard())
        
    except Exception as e:
        logger.error(f"Torgi parser error: {e}")
        await callback.message.edit_text(
            f"🏛️ <b>Парсер torgi.gov.ru</b>\n\n"
            f"❌ <b>Ошибка:</b> {e}",
            reply_markup=get_torgi_parser_keyboard()
        )


# =====================
# УПРАВЛЕНИЕ АДМИНАМИ
# =====================

@admin_router.callback_query(F.data == "admin_manage_admins")
async def handle_manage_admins(callback: types.CallbackQuery):
    """Меню управления админами (только для супер-админа)"""
    await callback.answer()
    
    if not is_super_admin(callback.from_user.id):
        await callback.answer("⛔ Только главный админ может управлять админами", show_alert=True)
        return
    
    admin_ids = get_admin_ids()
    
    text = (
        "👥 <b>Управление администраторами</b>\n\n"
        f"Всего админов: {len(admin_ids)}\n\n"
        "Выберите действие:"
    )
    
    await callback.message.edit_text(text, reply_markup=get_admin_management_keyboard())


@admin_router.callback_query(F.data == "admin_list_admins")
async def handle_list_admins(callback: types.CallbackQuery):
    """Показать список админов"""
    await callback.answer()
    
    if not is_super_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    admin_ids = get_admin_ids()
    
    text = "📋 <b>Список администраторов</b>\n\n"
    
    if admin_ids:
        for idx, admin_id in enumerate(sorted(admin_ids), 1):
            marker = " (главный)" if admin_id == SUPER_ADMIN_ID else ""
            text += f"{idx}. <code>{admin_id}</code>{marker}\n"
    else:
        text += "⚠️ Список пуст\n"
    
    text += f"\n<i>Ваш ID: <code>{callback.from_user.id}</code></i>"
    
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_manage_admins")]
    ])
    
    await callback.message.edit_text(text, reply_markup=keyboard)


@admin_router.callback_query(F.data == "admin_add_admin")
async def handle_add_admin_start(callback: types.CallbackQuery, state: FSMContext):
    """Начать добавление админа"""
    await callback.answer()
    
    if not is_super_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    text = (
        "➕ <b>Добавление администратора</b>\n\n"
        "Введите Telegram ID пользователя:\n\n"
        "<i>Пользователь может узнать свой ID через @userinfobot</i>\n\n"
        "Для отмены: /cancel"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(AdminStates.adding_admin)


@admin_router.message(AdminStates.adding_admin)
async def handle_add_admin_input(message: types.Message, state: FSMContext):
    """Обработка ввода ID нового админа"""
    if message.text == "/cancel":
        await state.clear()
        await message.answer("❌ Отменено", reply_markup=get_admin_management_keyboard())
        return
    
    try:
        new_admin_id = int(message.text.strip())
        
        if add_admin(new_admin_id):
            await message.answer(
                f"✅ Админ <code>{new_admin_id}</code> добавлен",
                reply_markup=get_admin_management_keyboard()
            )
        else:
            await message.answer(
                f"⚠️ Пользователь <code>{new_admin_id}</code> уже админ",
                reply_markup=get_admin_management_keyboard()
            )
        
        await state.clear()
        
    except ValueError:
        await message.answer("⚠️ Введите числовой ID")


@admin_router.callback_query(F.data == "admin_remove_admin")
async def handle_remove_admin_start(callback: types.CallbackQuery, state: FSMContext):
    """Начать удаление админа"""
    await callback.answer()
    
    if not is_super_admin(callback.from_user.id):
        await callback.answer("⛔ Нет доступа", show_alert=True)
        return
    
    admin_ids = get_admin_ids()
    
    text = (
        "➖ <b>Удаление администратора</b>\n\n"
        "Текущие админы:\n"
    )
    
    for admin_id in sorted(admin_ids):
        if admin_id != SUPER_ADMIN_ID:
            text += f"• <code>{admin_id}</code>\n"
    
    text += "\nВведите ID для удаления:\n\nДля отмены: /cancel"
    
    await callback.message.edit_text(text)
    await state.set_state(AdminStates.removing_admin)


@admin_router.message(AdminStates.removing_admin)
async def handle_remove_admin_input(message: types.Message, state: FSMContext):
    """Обработка удаления админа"""
    if message.text == "/cancel":
        await state.clear()
        await message.answer("❌ Отменено", reply_markup=get_admin_management_keyboard())
        return
    
    try:
        admin_id = int(message.text.strip())
        
        if admin_id == SUPER_ADMIN_ID:
            await message.answer("⚠️ Нельзя удалить главного админа")
            return
        
        if remove_admin(admin_id):
            await message.answer(
                f"✅ Админ <code>{admin_id}</code> удалён",
                reply_markup=get_admin_management_keyboard()
            )
        else:
            await message.answer(
                f"⚠️ Пользователь <code>{admin_id}</code> не является админом",
                reply_markup=get_admin_management_keyboard()
            )
        
        await state.clear()
        
    except ValueError:
        await message.answer("⚠️ Введите числовой ID")
