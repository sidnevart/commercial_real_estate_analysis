"""
Сценарий 2: Оценка лота

Пошаговый диалог:
1. Ввод адреса / ссылки / ID лота с torgi.gov.ru
2. Подтверждение геометки
3. Выбор сегмента
4. Ввод площади
5. Ввод цены
6. Выбор типа сделки
7. Выбор базы сравнения
8. Настройка KPI (опционально)
9. Вывод вердикта
"""

import asyncio
import logging
import re
from typing import Dict, Any, Optional, Tuple
from aiogram import Router, types, F
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardRemove

from core.geocoder import geocode_address
from core.market_analyzer import Segment, DealType
from core.config import CONFIG
from bot.handlers.shared import heavy_semaphore, get_waiting_message
from bot.message_formatter import MessageFormatter
from core.lot_evaluator import (
    LotEvaluationInput,
    LotEvaluationResult,
    KPIThresholds,
    Verdict,
    evaluate_lot
)
from parser.torgi_async import fetch_lot_by_id
from bot.search_trace import SearchTrace
from core.feature_flags import feature_flags

logger = logging.getLogger(__name__)


# Регулярки для распознавания ввода
TORGI_URL_PATTERN = re.compile(r'torgi\.gov\.ru/new/public/lots/lot/([A-Za-z0-9_]+)', re.IGNORECASE)
TORGI_ID_PATTERN = re.compile(r'^(\d{17,25}(?:_\d+)?)$')  # ID типа 21000005000000029048 или 21000005000000029048_1
CIAN_OFFER_URL_PATTERN = re.compile(
    r'(https?://(?:[\w-]+\.)?cian\.ru/(?:sale|rent)/commercial/\d+/?(?:\?[^ ]*)?)',
    re.IGNORECASE,
)


def parse_torgi_input(text: str) -> Optional[str]:
    """
    Распознаёт ID лота из ввода пользователя.
    
    Поддерживает:
    - Прямой ID: 21000005000000029048
    - ID с суффиксом: 21000005000000029048_1
    - Ссылку: https://torgi.gov.ru/new/public/lots/lot/21000005000000029048
    
    Returns:
        ID лота или None если не распознано
    """
    text = text.strip()
    
    # Проверяем ссылку на torgi.gov.ru
    url_match = TORGI_URL_PATTERN.search(text)
    if url_match:
        return url_match.group(1)
    
    # Проверяем прямой ID
    id_match = TORGI_ID_PATTERN.match(text)
    if id_match:
        return text
    
    return None


def parse_cian_offer_input(text: str) -> Optional[str]:
    """
    Возвращает нормализованный URL объявления CIAN или None.
    Поддерживаются ссылки вида:
      https://www.cian.ru/sale/commercial/123456789/
      https://www.cian.ru/rent/commercial/123456789/?...
    """
    text = (text or "").strip()
    match = CIAN_OFFER_URL_PATTERN.search(text)
    if not match:
        return None
    url = match.group(1).split("?")[0].rstrip("/")
    return url

evaluation_router = Router(name="lot_evaluation")

# Кэш для хранения последних результатов оценки (user_id -> result_data)
_evaluation_cache: Dict[int, Dict[str, Any]] = {}


class LotEvaluationStates(StatesGroup):
    """Состояния для сценария оценки лота"""
    waiting_for_address = State()
    confirming_location = State()
    selecting_segment = State()
    entering_area = State()
    entering_price = State()
    selecting_deal_type = State()
    selecting_search_mode = State()     # выбор режима поиска аналогов (map/list/both)
    selecting_comparison_mode = State()
    configuring_custom_params = State()
    selecting_kpi_mode = State()
    entering_custom_yield = State()
    entering_custom_capitalization = State()
    processing = State()


# Клавиатуры

def get_segment_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора сегмента"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🏢 Офис", callback_data="eval_seg_office"),
            InlineKeyboardButton(text="🏪 Стрит-ритейл", callback_data="eval_seg_retail")
        ],
        [
            InlineKeyboardButton(text="🏛️ ОСЗ / здание", callback_data="eval_seg_building"),
            InlineKeyboardButton(text="📦 Склад", callback_data="eval_seg_warehouse")
        ],
        [
            InlineKeyboardButton(text="🏭 Производство", callback_data="eval_seg_industrial"),
            InlineKeyboardButton(text="🌍 Земля", callback_data="eval_seg_land")
        ],
        [
            InlineKeyboardButton(text="❌ Отмена", callback_data="eval_cancel")
        ]
    ])


def get_deal_type_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора типа сделки"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🏷️ Аренда", callback_data="eval_deal_rent"),
            InlineKeyboardButton(text="💰 Покупка", callback_data="eval_deal_sale")
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="eval_back_price"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="eval_cancel")
        ]
    ])


def get_search_mode_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора режима поиска аналогов"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔀 Оба источника", callback_data="eval_mode_both")],
        [
            InlineKeyboardButton(text="📋 Только cat.php", callback_data="eval_mode_list"),
            InlineKeyboardButton(text="🗺️ Только карта", callback_data="eval_mode_map"),
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="eval_back_deal_from_mode"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="eval_cancel"),
        ],
    ])


def get_confirm_address_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура подтверждения адреса"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Да, верно", callback_data="eval_address_confirm"),
            InlineKeyboardButton(text="❌ Нет", callback_data="eval_address_reject")
        ]
    ])


def get_comparison_mode_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора базы сравнения"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🤖 Автоматическая", callback_data="eval_compare_auto"),
        ],
        [
            InlineKeyboardButton(text="⚙️ Кастомная", callback_data="eval_compare_custom"),
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="eval_back_deal"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="eval_cancel")
        ]
    ])


def get_kpi_mode_keyboard(kpi: KPIThresholds) -> InlineKeyboardMarkup:
    """Клавиатура настройки KPI"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(
                text=f"✅ Использовать (доход. {kpi.min_yield_percent}%, капит. {kpi.min_capitalization_percent}%)", 
                callback_data="eval_kpi_default"
            ),
        ],
        [
            InlineKeyboardButton(text="⚙️ Изменить пороги", callback_data="eval_kpi_custom"),
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="eval_back_compare"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="eval_cancel")
        ]
    ])


def get_result_keyboard(show_breakdown: bool = True) -> InlineKeyboardMarkup:
    """Клавиатура после результата"""
    buttons = []
    
    if show_breakdown:
        buttons.append([
            InlineKeyboardButton(text="📊 Показать расчёты", callback_data="eval_show_breakdown")
        ])
    
    buttons.append([
        InlineKeyboardButton(text="🔄 Новая оценка", callback_data="eval_new"),
        InlineKeyboardButton(text="📈 Анализ рынка", callback_data="market_new")
    ])
    
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def get_breakdown_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура после показа расчётов"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="⬅️ К результату", callback_data="eval_back_to_result")
        ],
        [
            InlineKeyboardButton(text="🔄 Новая оценка", callback_data="eval_new"),
            InlineKeyboardButton(text="📈 Анализ рынка", callback_data="market_new")
        ]
    ])


# Хэндлеры

@evaluation_router.message(Command("evaluate"))
async def cmd_evaluate(message: types.Message, state: FSMContext):
    """Начало сценария оценки лота"""
    await state.clear()
    
    text = (
        "🎯 <b>Оценка лота</b>\n\n"
        "Введите данные объекта для оценки:\n\n"
        "• Адрес объекта, или\n"
        "• Ссылку на CIAN, или\n"
        "• ID лота с torgi.gov.ru\n\n"
        "<b>Примеры:</b>\n"
        "• Москва, Ленинский пр-т 42\n"
        "• 21000005000000029048\n"
        "• https://torgi.gov.ru/new/public/lots/lot/...\n\n"
        "Для отмены введите /cancel"
    )
    
    await message.answer(text)
    await state.set_state(LotEvaluationStates.waiting_for_address)


@evaluation_router.callback_query(F.data.in_({"start_evaluation", "market_start_evaluation"}))
async def start_evaluation_from_callback(callback: types.CallbackQuery, state: FSMContext):
    """Начало оценки через callback (из результата анализа рынка)"""
    await callback.answer()
    await state.clear()
    
    text = (
        "🎯 <b>Оценка лота</b>\n\n"
        "Введите адрес, ID лота или ссылку на torgi.gov.ru:"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(LotEvaluationStates.waiting_for_address)


@evaluation_router.message(Command("cancel"), StateFilter(LotEvaluationStates))
async def cmd_cancel(message: types.Message, state: FSMContext):
    """Отмена сценария"""
    await state.clear()
    await message.answer(
        "❌ Операция отменена.\n\n"
        "Доступные команды:\n"
        "• /market — анализ рынка\n"
        "• /evaluate — оценка лота\n"
        "• /help — справка",
        reply_markup=ReplyKeyboardRemove()
    )


@evaluation_router.message(LotEvaluationStates.waiting_for_address)
async def handle_address_input(message: types.Message, state: FSMContext):
    """Обработка ввода адреса или ID лота"""
    if not message.text:
        await message.answer("⚠️ Пожалуйста, введите адрес текстом.")
        return
    text_input = message.text.strip()

    # Проверка на ID лота или ссылку torgi.gov.ru
    lot_id = parse_torgi_input(text_input)
    if lot_id:
        await _handle_lot_id_input(message, state, lot_id)
        return

    # Проверка на ссылку CIAN
    cian_url = parse_cian_offer_input(text_input)
    if cian_url:
        await _handle_cian_link_input(message, state, cian_url)
        return

    if len(text_input) < 3:
        await message.answer(
            "⚠️ Адрес слишком короткий. Введите полный адрес."
        )
        return
    
    # Показываем процесс
    processing_msg = await message.answer("🔍 Определяю координаты...")
    
    # Геокодируем
    result = await geocode_address(text_input)
    
    if not result.success:
        await processing_msg.edit_text(
            "❌ <b>Адрес не найден</b>\n\n"
            "Попробуйте ввести адрес заново с указанием города."
        )
        return
    
    # Сохраняем данные
    await state.update_data(
        original_address=text_input,
        normalized_address=result.normalized_address,
        latitude=result.latitude,
        longitude=result.longitude,
        district=result.district,
        city=result.city,
        geocoder_warning=result.quality_warning  # Предупреждение о качестве
    )
    
    # Отправляем геометку
    await processing_msg.delete()
    
    await message.answer_location(
        latitude=result.latitude,
        longitude=result.longitude
    )
    
    # Формируем сообщение с возможным предупреждением
    warning_text = f"\n\n{result.quality_warning}" if result.quality_warning else ""
    
    await message.answer(
        f"📍 <b>Найден адрес:</b>\n"
        f"{result.normalized_address}{warning_text}\n\n"
        f"Это верный адрес?",
        reply_markup=get_confirm_address_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.confirming_location)


async def _handle_lot_id_input(message: types.Message, state: FSMContext, lot_id: str):
    """Обработка ввода ID лота с torgi.gov.ru"""
    processing_msg = await message.answer("🔍 Загружаю данные лота с torgi.gov.ru...")
    
    try:
        lot = await fetch_lot_by_id(lot_id)
        
        if not lot:
            await processing_msg.edit_text(
                "❌ <b>Лот не найден</b>\n\n"
                f"ID: <code>{lot_id}</code>\n\n"
                "Проверьте правильность ID или введите адрес вручную."
            )
            return
        
        # Геокодируем адрес лота
        geo_result = await geocode_address(lot.address)
        
        if not geo_result.success:
            await processing_msg.edit_text(
                f"⚠️ <b>Лот найден, но адрес не геокодируется</b>\n\n"
                f"📍 Адрес: {lot.address}\n"
                f"📐 Площадь: {lot.area:,.1f} м²\n"
                f"💰 Цена: {lot.price:,.0f} ₽\n\n"
                "Введите адрес вручную для продолжения."
            )
            return
        
        # Сохраняем все данные лота
        await state.update_data(
            lot_id=lot.id,
            original_address=lot.address,
            normalized_address=geo_result.normalized_address,
            latitude=geo_result.latitude,
            longitude=geo_result.longitude,
            district=geo_result.district,
            city=geo_result.city,
            geocoder_warning=geo_result.quality_warning,
            # Автозаполняемые поля
            prefilled_area=lot.area,
            prefilled_price=lot.price,
            lot_name=lot.name,
            auction_url=lot.auction_url
        )
        
        await processing_msg.delete()
        
        # Показываем геометку
        await message.answer_location(
            latitude=geo_result.latitude,
            longitude=geo_result.longitude
        )
        
        # Показываем данные лота
        warning_text = f"\n{geo_result.quality_warning}\n" if geo_result.quality_warning else ""
        text = (
            f"✅ <b>Лот найден!</b>\n\n"
            f"📍 <b>Адрес:</b> {geo_result.normalized_address}\n"
            f"📐 <b>Площадь:</b> {lot.area:,.1f} м²\n"
            f"💰 <b>Цена:</b> {lot.price:,.0f} ₽\n"
            f"💵 <b>Цена за м²:</b> {lot.price / lot.area:,.0f} ₽\n\n"
            f"🔗 <a href=\"{lot.auction_url}\">Открыть на torgi.gov.ru</a>\n"
            f"{warning_text}\n"
            f"Данные верны?"
        )
        
        await message.answer(text, reply_markup=get_confirm_lot_keyboard(), disable_web_page_preview=True)
        await state.set_state(LotEvaluationStates.confirming_location)
        
    except Exception as e:
        logger.error(f"Ошибка при загрузке лота {lot_id}: {e}")
        await processing_msg.edit_text(
            "❌ <b>Ошибка загрузки лота</b>\n\n"
            f"Попробуйте позже или введите адрес вручную."
        )


def _load_cian_offer_from_url_sync(cian_url: str):
    """Синхронная загрузка объявления CIAN (выполняется в thread)."""
    from parser.chrome_singleton import get_chrome
    from parser.cian_parser_v2 import CianParserV2

    offer_type = "rent" if "/rent/" in cian_url.lower() else "sale"
    chrome = get_chrome()
    driver = chrome.get_driver()
    parser = CianParserV2(driver=driver)
    offer = parser.parse_single_offer_with_driver(
        driver=driver,
        offer_url=cian_url,
        lot_uuid="cian_direct_input",
        offer_type=offer_type,
        lot_area=0.0,
    )
    return offer


async def _handle_cian_link_input(message: types.Message, state: FSMContext, cian_url: str):
    """Обработка ссылки CIAN: парсим карточку, геокодируем, заполняем state."""
    processing_msg = await message.answer("🔍 Загружаю объявление CIAN...")

    try:
        offer = await asyncio.to_thread(_load_cian_offer_from_url_sync, cian_url)
        if not offer:
            await processing_msg.edit_text(
                "❌ <b>Не удалось разобрать объявление CIAN</b>\n\n"
                "Проверьте ссылку или введите адрес вручную."
            )
            return

        geo_result = await geocode_address(offer.address)
        if not geo_result.success:
            await processing_msg.edit_text(
                "⚠️ <b>Объявление CIAN прочитано, но адрес не геокодируется</b>\n\n"
                f"📍 Адрес из CIAN: {offer.address}\n\n"
                "Введите адрес вручную для продолжения."
            )
            return

        update_payload: Dict[str, Any] = {
            "original_address": offer.address,
            "normalized_address": geo_result.normalized_address,
            "latitude": geo_result.latitude,
            "longitude": geo_result.longitude,
            "district": geo_result.district,
            "city": geo_result.city,
            "geocoder_warning": geo_result.quality_warning,
            "cian_offer_url": cian_url,
            "prefilled_deal_type": "Аренда" if getattr(offer, "type", "") == "rent" else "Покупка",
        }
        if getattr(offer, "area", 0) > 0:
            update_payload["prefilled_area"] = float(offer.area)
        if getattr(offer, "price", 0) > 0:
            update_payload["prefilled_price"] = float(offer.price)

        await state.update_data(**update_payload)
        await processing_msg.delete()

        await message.answer_location(
            latitude=geo_result.latitude,
            longitude=geo_result.longitude,
        )

        area_txt = f"{offer.area:,.1f} м²" if getattr(offer, "area", 0) > 0 else "не определена"
        is_rent_offer = getattr(offer, "type", "") == "rent"
        price_txt = (
            f"{offer.price:,.0f} ₽/мес" if getattr(offer, "price", 0) > 0 and is_rent_offer
            else f"{offer.price:,.0f} ₽" if getattr(offer, "price", 0) > 0
            else "не определена"
        )
        deal_txt = "Аренда" if getattr(offer, "type", "") == "rent" else "Покупка"
        warning_text = f"\n{geo_result.quality_warning}\n" if geo_result.quality_warning else ""

        await message.answer(
            "✅ <b>Объявление CIAN прочитано</b>\n\n"
            f"📍 <b>Адрес:</b> {geo_result.normalized_address}\n"
            f"📐 <b>Площадь:</b> {area_txt}\n"
            f"💰 <b>{'Ставка' if is_rent_offer else 'Цена'}:</b> {price_txt}\n"
            f"🏷️ <b>Тип:</b> {deal_txt}\n"
            f"🔗 <a href=\"{cian_url}\">Открыть объявление CIAN</a>\n"
            f"{warning_text}\n"
            "Данные верны?",
            reply_markup=get_confirm_lot_keyboard(),
            disable_web_page_preview=True,
        )
        await state.set_state(LotEvaluationStates.confirming_location)

    except Exception as e:
        logger.error(f"Ошибка при обработке CIAN ссылки '{cian_url}': {e}", exc_info=True)
        await processing_msg.edit_text(
            "❌ <b>Ошибка разбора CIAN-ссылки</b>\n\n"
            "Попробуйте позже или введите адрес вручную."
        )


def get_confirm_lot_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура подтверждения данных лота"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Да, продолжить", callback_data="eval_lot_confirm"),
            InlineKeyboardButton(text="❌ Нет", callback_data="eval_address_reject")
        ]
    ])


@evaluation_router.callback_query(F.data == "eval_lot_confirm", LotEvaluationStates.confirming_location)
async def handle_lot_confirm(callback: types.CallbackQuery, state: FSMContext):
    """Подтверждение данных лота — пропускаем ввод площади и цены"""
    await callback.answer()
    
    data = await state.get_data()
    
    # Если есть предзаполненные данные — сохраняем и переходим к выбору сегмента
    if data.get('prefilled_area') and data.get('prefilled_price'):
        await state.update_data(
            area=data['prefilled_area'],
            price=data['prefilled_price']
        )
    
    await callback.message.edit_text(
        "✅ Данные подтверждены!\n\n"
        "🏢 <b>Выберите сегмент недвижимости:</b>",
        reply_markup=get_segment_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.selecting_segment)


@evaluation_router.callback_query(F.data == "eval_address_confirm", LotEvaluationStates.confirming_location)
async def handle_address_confirm(callback: types.CallbackQuery, state: FSMContext):
    """Подтверждение адреса"""
    await callback.answer()
    
    await callback.message.edit_text(
        "✅ Адрес подтверждён!\n\n"
        "🏢 <b>Выберите сегмент недвижимости:</b>",
        reply_markup=get_segment_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.selecting_segment)


@evaluation_router.callback_query(F.data == "eval_address_reject", LotEvaluationStates.confirming_location)
async def handle_address_reject(callback: types.CallbackQuery, state: FSMContext):
    """Отклонение адреса"""
    await callback.answer()
    
    await callback.message.edit_text("📍 Введите адрес заново:")
    await state.set_state(LotEvaluationStates.waiting_for_address)


@evaluation_router.callback_query(F.data.startswith("eval_seg_"), LotEvaluationStates.selecting_segment)
async def handle_segment_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор сегмента"""
    await callback.answer()
    
    segment_map = {
        "eval_seg_office": Segment.OFFICE,
        "eval_seg_retail": Segment.RETAIL,
        "eval_seg_building": Segment.BUILDING,
        "eval_seg_warehouse": Segment.WAREHOUSE,
        "eval_seg_industrial": Segment.INDUSTRIAL,
        "eval_seg_land": Segment.LAND,
    }
    
    segment = segment_map.get(callback.data, Segment.OTHER)
    await state.update_data(segment=segment.value, segment_key=segment.key)
    
    data = await state.get_data()
    
    # Если данные уже предзаполнены (из лота) — пропускаем ввод площади и цены
    if data.get('area') and data.get('price'):
        prefilled_is_rent = data.get('prefilled_deal_type') == "Аренда"
        await callback.message.edit_text(
            f"✅ Сегмент: <b>{segment.value}</b>\n"
            f"📐 Площадь: <b>{data['area']:,.1f} м²</b>\n"
            f"💰 {'Ставка аренды' if prefilled_is_rent else 'Цена'}: "
            f"<b>{data['price']:,.0f} {'₽/мес' if prefilled_is_rent else '₽'}</b>\n\n"
            f"🏷️ <b>Выберите тип сделки:</b>",
            reply_markup=get_deal_type_keyboard()
        )
        await state.set_state(LotEvaluationStates.selecting_deal_type)
        return
    
    await callback.message.edit_text(
        f"✅ Сегмент: <b>{segment.value}</b>\n\n"
        f"📐 <b>Введите площадь объекта в м²:</b>\n\n"
        f"Примеры: 150, 500.5, 1200"
    )
    
    await state.set_state(LotEvaluationStates.entering_area)


@evaluation_router.message(LotEvaluationStates.entering_area)
async def handle_area_input(message: types.Message, state: FSMContext):
    """Обработка ввода площади"""
    text = message.text.strip().replace(',', '.').replace(' ', '')
    
    try:
        area = float(text)
        if area <= 0 or area > 100000:
            raise ValueError()
    except ValueError:
        await message.answer("⚠️ Некорректное значение. Введите число от 1 до 100000.")
        return
    
    await state.update_data(area=area)
    
    await message.answer(
        f"✅ Площадь: <b>{area:,.0f} м²</b>\n\n"
        f"💵 <b>Введите цену в рублях:</b>\n\n"
        f"• Для покупки — полная цена объекта\n"
        f"• Для аренды — ставка за месяц за весь объект\n\n"
        f"Примеры: 15000000, 25 500 000, 8.5 млн"
    )
    
    await state.set_state(LotEvaluationStates.entering_price)


@evaluation_router.message(LotEvaluationStates.entering_price)
async def handle_price_input(message: types.Message, state: FSMContext):
    """Обработка ввода цены"""
    text = message.text.strip().lower()
    
    # Парсинг разных форматов
    text = text.replace(' ', '').replace(',', '.')
    
    # Обработка "млн"
    if 'млн' in text:
        text = text.replace('млн', '')
        try:
            price = float(text) * 1_000_000
        except ValueError:
            price = None
    elif 'тыс' in text:
        text = text.replace('тыс', '')
        try:
            price = float(text) * 1_000
        except ValueError:
            price = None
    else:
        try:
            price = float(text)
        except ValueError:
            price = None
    
    if price is None or price <= 0 or price > 100_000_000_000:
        await message.answer(
            "⚠️ Некорректная цена. Введите число.\n\n"
            "Примеры: 15000000, 25 500 000, 8.5 млн"
        )
        return
    
    await state.update_data(price=price)
    
    await message.answer(
        f"✅ Цена: <b>{price:,.0f} ₽</b>\n\n"
        f"💼 <b>Выберите тип сделки:</b>\n"
        f"<i>Если выберете аренду, сумма будет трактоваться как ₽/мес за весь объект.</i>",
        reply_markup=get_deal_type_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.selecting_deal_type)


@evaluation_router.callback_query(F.data == "eval_back_price", LotEvaluationStates.selecting_deal_type)
async def handle_back_to_price(callback: types.CallbackQuery, state: FSMContext):
    """Назад к вводу цены"""
    await callback.answer()
    
    await callback.message.edit_text(
        "💵 <b>Введите цену в рублях:</b>\n\n"
        "• Для покупки — полная цена объекта\n"
        "• Для аренды — ставка за месяц за весь объект\n\n"
        "Примеры: 15000000, 25 500 000, 8.5 млн"
    )
    
    await state.set_state(LotEvaluationStates.entering_price)


@evaluation_router.callback_query(F.data.startswith("eval_deal_"), LotEvaluationStates.selecting_deal_type)
async def handle_deal_type_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор типа сделки"""
    await callback.answer()

    deal_type = DealType.RENT if callback.data == "eval_deal_rent" else DealType.SALE
    await state.update_data(deal_type=deal_type.value)

    ask_mode = bool(CONFIG.get("cian_search_mode_ask_user", True))

    if ask_mode:
        await callback.message.edit_text(
            f"✅ Тип сделки: <b>{deal_type.value}</b>\n\n"
            f"🔍 <b>Выберите режим поиска аналогов:</b>\n\n"
            f"🔀 <b>Оба источника</b> — карта CIAN + cat.php (рекомендуется)\n"
            f"📋 <b>Только cat.php</b> — традиционный поиск по списку\n"
            f"🗺️ <b>Только карта</b> — только CIAN map API",
            reply_markup=get_search_mode_keyboard(),
        )
        await state.set_state(LotEvaluationStates.selecting_search_mode)
    else:
        # Используем дефолт из config, сразу к выбору базы сравнения
        search_mode = str(CONFIG.get("cian_search_mode", "both"))
        await state.update_data(search_mode=search_mode)
        rent_hint = (
            "💡 Введённая сумма будет интерпретирована как ставка аренды за весь объект в месяц.\n\n"
            if deal_type == DealType.RENT else ""
        )
        await callback.message.edit_text(
            f"✅ Тип сделки: <b>{deal_type.value}</b>\n\n"
            f"{rent_hint}"
            f"📊 <b>Выберите базу для сравнения:</b>\n\n"
            f"🤖 <b>Автоматическая</b> — система подберёт аналоги\n"
            f"⚙️ <b>Кастомная</b> — настроить параметры вручную",
            reply_markup=get_comparison_mode_keyboard(),
        )
        await state.set_state(LotEvaluationStates.selecting_comparison_mode)


@evaluation_router.callback_query(
    F.data.in_({"eval_mode_both", "eval_mode_list", "eval_mode_map"}),
    LotEvaluationStates.selecting_search_mode,
)
async def handle_search_mode_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор режима поиска аналогов"""
    await callback.answer()

    mode_map = {
        "eval_mode_both": "both",
        "eval_mode_list": "list_only",
        "eval_mode_map": "map_only",
    }
    mode_labels = {
        "both": "🔀 Оба источника",
        "list_only": "📋 Только cat.php",
        "map_only": "🗺️ Только карта",
    }
    search_mode = mode_map.get(callback.data, "both")
    await state.update_data(search_mode=search_mode)

    data = await state.get_data()
    deal_type_val = data.get("deal_type", DealType.SALE.value)
    deal_type = DealType.RENT if deal_type_val == DealType.RENT.value else DealType.SALE
    rent_hint = (
        "💡 Введённая сумма будет интерпретирована как ставка аренды за весь объект в месяц.\n\n"
        if deal_type == DealType.RENT else ""
    )
    await callback.message.edit_text(
        f"✅ Режим поиска: <b>{mode_labels[search_mode]}</b>\n\n"
        f"{rent_hint}"
        f"📊 <b>Выберите базу для сравнения:</b>\n\n"
        f"🤖 <b>Автоматическая</b> — система подберёт аналоги\n"
        f"⚙️ <b>Кастомная</b> — настроить параметры вручную",
        reply_markup=get_comparison_mode_keyboard(),
    )
    await state.set_state(LotEvaluationStates.selecting_comparison_mode)


@evaluation_router.callback_query(
    F.data == "eval_back_deal_from_mode",
    LotEvaluationStates.selecting_search_mode,
)
async def handle_back_to_deal_from_mode(callback: types.CallbackQuery, state: FSMContext):
    """Назад к выбору типа сделки из шага выбора режима"""
    await callback.answer()
    await callback.message.edit_text(
        "💼 <b>Выберите тип сделки:</b>",
        reply_markup=get_deal_type_keyboard(),
    )
    await state.set_state(LotEvaluationStates.selecting_deal_type)


@evaluation_router.callback_query(F.data == "eval_back_deal", LotEvaluationStates.selecting_comparison_mode)
async def handle_back_to_deal(callback: types.CallbackQuery, state: FSMContext):
    """Назад к выбору типа сделки"""
    await callback.answer()
    
    await callback.message.edit_text(
        "💼 <b>Выберите тип сделки:</b>",
        reply_markup=get_deal_type_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.selecting_deal_type)


@evaluation_router.callback_query(F.data == "eval_compare_auto", LotEvaluationStates.selecting_comparison_mode)
async def handle_auto_comparison(callback: types.CallbackQuery, state: FSMContext):
    """Автоматическая база сравнения"""
    await callback.answer()
    
    # Загружаем дефолтные KPI
    kpi = KPIThresholds.from_config()
    await state.update_data(kpi=kpi.to_dict())
    
    await callback.message.edit_text(
        f"📈 <b>Пороговые значения KPI:</b>\n\n"
        f"• Мин. доходность: {kpi.min_yield_percent}%\n"
        f"• Мин. капитализация: {kpi.min_capitalization_percent}%\n"
        f"• Макс. срок окупаемости: {kpi.max_payback_years} лет\n\n"
        f"Использовать эти значения или изменить?",
        reply_markup=get_kpi_mode_keyboard(kpi)
    )
    
    await state.set_state(LotEvaluationStates.selecting_kpi_mode)


@evaluation_router.callback_query(F.data == "eval_compare_custom", LotEvaluationStates.selecting_comparison_mode)
async def handle_custom_comparison(callback: types.CallbackQuery, state: FSMContext):
    """Кастомная база сравнения - TODO"""
    await callback.answer()
    
    # Пока переходим к KPI (кастомные параметры сравнения в MVP не реализованы)
    kpi = KPIThresholds.from_config()
    await state.update_data(kpi=kpi.to_dict())
    
    await callback.message.edit_text(
        f"⚙️ <i>Кастомные параметры сравнения будут доступны в следующей версии.</i>\n\n"
        f"📈 <b>Пороговые значения KPI:</b>\n\n"
        f"• Мин. доходность: {kpi.min_yield_percent}%\n"
        f"• Мин. капитализация: {kpi.min_capitalization_percent}%\n\n"
        f"Использовать эти значения или изменить?",
        reply_markup=get_kpi_mode_keyboard(kpi)
    )
    
    await state.set_state(LotEvaluationStates.selecting_kpi_mode)


@evaluation_router.callback_query(F.data == "eval_back_compare", LotEvaluationStates.selecting_kpi_mode)
async def handle_back_to_compare(callback: types.CallbackQuery, state: FSMContext):
    """Назад к выбору базы сравнения"""
    await callback.answer()
    
    await callback.message.edit_text(
        "📊 <b>Выберите базу для сравнения:</b>",
        reply_markup=get_comparison_mode_keyboard()
    )
    
    await state.set_state(LotEvaluationStates.selecting_comparison_mode)


@evaluation_router.callback_query(F.data == "eval_kpi_default", LotEvaluationStates.selecting_kpi_mode)
async def handle_kpi_default(callback: types.CallbackQuery, state: FSMContext):
    """Использование дефолтных KPI - запуск оценки"""
    await callback.answer("⏳ Оцениваю объект...")
    await run_evaluation(callback, state)


@evaluation_router.callback_query(F.data == "eval_kpi_custom", LotEvaluationStates.selecting_kpi_mode)
async def handle_kpi_custom(callback: types.CallbackQuery, state: FSMContext):
    """Кастомные KPI"""
    await callback.answer()
    
    await callback.message.edit_text(
        "📈 <b>Настройка KPI</b>\n\n"
        "Введите минимальную доходность (%):\n\n"
        "Пример: 15"
    )
    
    await state.set_state(LotEvaluationStates.entering_custom_yield)


@evaluation_router.message(LotEvaluationStates.entering_custom_yield)
async def handle_custom_yield_input(message: types.Message, state: FSMContext):
    """Ввод кастомной доходности"""
    try:
        yield_val = float(message.text.strip().replace(',', '.').replace('%', ''))
        if yield_val < 0 or yield_val > 100:
            raise ValueError()
    except ValueError:
        await message.answer("⚠️ Введите число от 0 до 100.")
        return
    
    data = await state.get_data()
    kpi = data.get('kpi', {})
    kpi['min_yield_percent'] = yield_val
    await state.update_data(kpi=kpi)
    
    await message.answer(
        f"✅ Мин. доходность: <b>{yield_val}%</b>\n\n"
        f"Введите минимальную капитализацию (%):\n\n"
        f"Пример: 10"
    )
    
    await state.set_state(LotEvaluationStates.entering_custom_capitalization)


@evaluation_router.message(LotEvaluationStates.entering_custom_capitalization)
async def handle_custom_cap_input(message: types.Message, state: FSMContext):
    """Ввод кастомной капитализации и запуск оценки"""
    try:
        cap_val = float(message.text.strip().replace(',', '.').replace('%', ''))
        if cap_val < -100 or cap_val > 100:
            raise ValueError()
    except ValueError:
        await message.answer("⚠️ Введите число от -100 до 100.")
        return
    
    data = await state.get_data()
    kpi = data.get('kpi', {})
    kpi['min_capitalization_percent'] = cap_val
    await state.update_data(kpi=kpi)
    
    processing_msg = await message.answer(
        f"✅ Мин. капитализация: <b>{cap_val}%</b>\n\n"
        f"⏳ Оцениваю объект..."
    )
    
    # Создаём fake callback для запуска оценки
    await run_evaluation_from_message(message, state, processing_msg)


async def run_evaluation(callback: types.CallbackQuery, state: FSMContext):
    """Запуск оценки лота"""
    data = await state.get_data()
    user_id = callback.from_user.id

    await callback.message.edit_text(
        f"⏳ <b>Оцениваю объект...</b>\n\n"
        f"📍 {data.get('normalized_address', '')}\n"
        f"🏢 {data.get('segment', '')}\n"
        f"📐 {data.get('area', 0):,.0f} м²\n"
        f"💵 {data.get('price', 0):,.0f} ₽"
    )

    await state.set_state(LotEvaluationStates.processing)

    try:
        # Показываем предупреждение если семафор занят
        if heavy_semaphore.locked():
            try:
                await callback.message.edit_text(get_waiting_message())
            except Exception:
                pass

        async with heavy_semaphore:
            # Собираем KPI
            kpi_data = data.get('kpi', {})
            kpi = KPIThresholds(
                min_yield_percent=kpi_data.get('min_yield_percent', 10),
                min_capitalization_percent=kpi_data.get('min_capitalization_percent', 10),
            )

            # Режим поиска из FSM или из config
            search_mode = data.get("search_mode") or str(CONFIG.get("cian_search_mode", "both"))

            # Создаём input
            input_data = LotEvaluationInput(
                address=data.get('original_address', ''),
                normalized_address=data.get('normalized_address', ''),
                latitude=data.get('latitude', 0),
                longitude=data.get('longitude', 0),
                segment=Segment.from_key(data.get('segment_key', '')) if data.get('segment_key') else Segment.from_string(data.get('segment', 'Другое')),
                area=data.get('area', 0),
                price=data.get('price', 0),
                deal_type=DealType.from_string(data.get('deal_type', 'Покупка')),
                district=data.get('district', ''),
                city=data.get('city', ''),
                kpi_thresholds=kpi,
                search_mode=search_mode,
            )

            # Промежуточное сообщение через 15 сек
            async def _send_progress():
                await asyncio.sleep(15)
                try:
                    await callback.message.edit_text(
                        f"⏳ <b>Ищем аналоги на CIAN...</b>\n\n"
                        f"📍 {data.get('normalized_address', '')}\n"
                        f"Это может занять до 5-7 минут."
                    )
                except Exception:
                    pass

            progress_task = asyncio.create_task(_send_progress())

            trace = SearchTrace() if feature_flags.show_search_trace else None

            try:
                result = await evaluate_lot(input_data, search_trace=trace)
            finally:
                progress_task.cancel()

            if result.success:
                response = format_evaluation_result(result)
                if trace is not None:
                    spoiler = trace.render_telegram()
                    if spoiler:
                        response = response + "\n\n" + spoiler

                # Кэшируем результат и KPI для показа расчётов
                _evaluation_cache[user_id] = {
                    'result': result,
                    'kpi': kpi,
                    'formatted_response': response
                }

                await callback.message.edit_text(
                    response,
                    reply_markup=get_result_keyboard()
                )
                # Записываем on-demand результат в ту же Google-таблицу, что и утренний
                # парсинг (cian_sale_all/cian_rent_all + сводка в on_demand_results).
                # В фоне через to_thread — не блокирует ответ пользователю.
                try:
                    from bot.sheets_persist import persist_lot_evaluation, fire_and_forget
                    fire_and_forget(persist_lot_evaluation, result, input_data, user_id)
                except Exception:
                    logger.exception("persist_lot_evaluation scheduling failed")
            else:
                await callback.message.edit_text(
                    f"❌ <b>Оценка не удалась</b>\n\n"
                    f"{result.error_message}",
                    reply_markup=get_result_keyboard(show_breakdown=False)
                )

    except Exception as e:
        logger.exception(f"Evaluation error: {e}")
        await callback.message.edit_text(
            "❌ <b>Ошибка оценки</b>\n\n"
            "Произошла внутренняя ошибка. Попробуйте позже.",
            reply_markup=get_result_keyboard(show_breakdown=False)
        )

    finally:
        await state.clear()


async def run_evaluation_from_message(message: types.Message, state: FSMContext, processing_msg: types.Message):
    """Запуск оценки лота (из сообщения, а не callback)"""
    data = await state.get_data()
    user_id = message.from_user.id

    await state.set_state(LotEvaluationStates.processing)

    try:
        if heavy_semaphore.locked():
            try:
                await processing_msg.edit_text(get_waiting_message())
            except Exception:
                pass

        async with heavy_semaphore:
            kpi_data = data.get('kpi', {})
            kpi = KPIThresholds(
                min_yield_percent=kpi_data.get('min_yield_percent', 10),
                min_capitalization_percent=kpi_data.get('min_capitalization_percent', 10),
            )

            # Режим поиска из FSM или из config
            search_mode = data.get("search_mode") or str(CONFIG.get("cian_search_mode", "both"))

            input_data = LotEvaluationInput(
                address=data.get('original_address', ''),
                normalized_address=data.get('normalized_address', ''),
                latitude=data.get('latitude', 0),
                longitude=data.get('longitude', 0),
                segment=Segment.from_key(data.get('segment_key', '')) if data.get('segment_key') else Segment.from_string(data.get('segment', 'Другое')),
                area=data.get('area', 0),
                price=data.get('price', 0),
                deal_type=DealType.from_string(data.get('deal_type', 'Покупка')),
                district=data.get('district', ''),
                city=data.get('city', ''),
                kpi_thresholds=kpi,
                search_mode=search_mode,
            )

            async def _send_progress():
                await asyncio.sleep(15)
                try:
                    await processing_msg.edit_text(
                        f"⏳ <b>Ищем аналоги на CIAN...</b>\n\n"
                        f"📍 {data.get('normalized_address', '')}\n"
                        f"Это может занять до 5-7 минут."
                    )
                except Exception:
                    pass

            progress_task = asyncio.create_task(_send_progress())
            trace = SearchTrace() if feature_flags.show_search_trace else None
            try:
                result = await evaluate_lot(input_data, search_trace=trace)
            finally:
                progress_task.cancel()

            if result.success:
                response = format_evaluation_result(result)
                if trace is not None:
                    spoiler = trace.render_telegram()
                    if spoiler:
                        response = response + "\n\n" + spoiler

                # Кэшируем результат для показа расчётов
                _evaluation_cache[user_id] = {
                    'result': result,
                    'kpi': kpi,
                    'formatted_response': response
                }

                await processing_msg.edit_text(
                    response,
                    reply_markup=get_result_keyboard()
                )
                # Записываем on-demand результат в ту же Google-таблицу, что и утренний
                # парсинг (cian_sale_all/cian_rent_all + сводка в on_demand_results).
                # В фоне через to_thread — не блокирует ответ пользователю.
                try:
                    from bot.sheets_persist import persist_lot_evaluation, fire_and_forget
                    fire_and_forget(persist_lot_evaluation, result, input_data, user_id)
                except Exception:
                    logger.exception("persist_lot_evaluation scheduling failed")
            else:
                await processing_msg.edit_text(
                    f"❌ <b>Оценка не удалась</b>\n\n{result.error_message}",
                    reply_markup=get_result_keyboard(show_breakdown=False)
                )

    except Exception as e:
        logger.exception(f"Evaluation error: {e}")
        await processing_msg.edit_text(
            "❌ <b>Ошибка оценки</b>\n\nПроизошла ошибка. Попробуйте позже.",
            reply_markup=get_result_keyboard(show_breakdown=False)
        )

    finally:
        await state.clear()


@evaluation_router.callback_query(F.data == "eval_new")
async def handle_new_evaluation(callback: types.CallbackQuery, state: FSMContext):
    """Новая оценка"""
    await callback.answer()
    await state.clear()
    
    # Очищаем кэш для этого пользователя
    user_id = callback.from_user.id
    if user_id in _evaluation_cache:
        del _evaluation_cache[user_id]
    
    await callback.message.edit_text(
        "🎯 <b>Оценка лота</b>\n\n"
        "Введите адрес объекта для оценки:"
    )
    
    await state.set_state(LotEvaluationStates.waiting_for_address)


@evaluation_router.callback_query(F.data == "eval_show_breakdown")
async def handle_show_breakdown(callback: types.CallbackQuery):
    """Показать детальный расчёт"""
    await callback.answer()
    
    user_id = callback.from_user.id
    cached = _evaluation_cache.get(user_id)
    
    if not cached:
        await callback.answer("⚠️ Данные не найдены. Выполните оценку заново.", show_alert=True)
        return
    
    result: LotEvaluationResult = cached['result']
    kpi: KPIThresholds = cached['kpi']
    
    # Генерируем детальный расчёт
    breakdown = result.generate_calculation_breakdown(kpi)
    
    await callback.message.edit_text(
        breakdown,
        reply_markup=get_breakdown_keyboard()
    )


@evaluation_router.callback_query(F.data == "eval_back_to_result")
async def handle_back_to_result(callback: types.CallbackQuery):
    """Вернуться к результату оценки"""
    await callback.answer()
    
    user_id = callback.from_user.id
    cached = _evaluation_cache.get(user_id)
    
    if not cached:
        await callback.answer("⚠️ Данные не найдены. Выполните оценку заново.", show_alert=True)
        return
    
    response = cached['formatted_response']
    
    await callback.message.edit_text(
        response,
        reply_markup=get_result_keyboard()
    )


@evaluation_router.callback_query(F.data == "eval_cancel")
async def handle_cancel_callback(callback: types.CallbackQuery, state: FSMContext):
    """Отмена через callback"""
    await callback.answer()
    await state.clear()
    
    await callback.message.edit_text(
        "❌ Операция отменена.\n\n"
        "Доступные команды:\n"
        "• /market — анализ рынка\n"
        "• /evaluate — оценка лота\n"
        "• /help — справка"
    )


def format_evaluation_result(result: LotEvaluationResult) -> str:
    """Форматирование результата оценки"""
    
    # Эмодзи вердикта
    if result.verdict == Verdict.PROFITABLE:
        verdict_emoji = "✅"
        verdict_color = "ВЫГОДНО"
    elif result.verdict == Verdict.NEEDS_REVIEW:
        verdict_emoji = "⚠️"
        verdict_color = "ТРЕБУЕТ АНАЛИЗА"
    else:
        verdict_emoji = "❌"
        verdict_color = "НЕ ВЫГОДНО"
    
    price_label = "Ставка" if result.deal_type == "Аренда" else "Цена"
    price_unit = "₽/мес" if result.deal_type == "Аренда" else "₽"
    price_per_sqm_label = "Ваша ставка за м²" if result.deal_type == "Аренда" else "Ваша цена за м²"
    market_price_per_sqm_label = "Рыночная ставка за м²" if result.deal_type == "Аренда" else "Рыночная цена за м²"
    price_per_sqm_unit = "₽/м²/мес" if result.deal_type == "Аренда" else "₽"

    text = (
        f"🎯 <b>ОЦЕНКА ЛОТА</b>\n\n"
        f"📍 <b>Адрес:</b> {result.address}\n"
        f"🏗️ <b>Сегмент:</b> {result.segment}\n"
        f"📐 <b>Площадь:</b> {result.area:,.0f} м²\n"
        f"💵 <b>{price_label}:</b> {result.price:,.0f} {price_unit}\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📊 <b>СРАВНЕНИЕ С РЫНКОМ</b>\n\n"
        f"• {price_per_sqm_label}: {result.price_per_sqm:,.0f} {price_per_sqm_unit}\n"
        f"• {market_price_per_sqm_label}: {result.market_price_per_sqm:,.0f} {price_per_sqm_unit}\n"
    )

    historical_warning = MessageFormatter.historical_benchmark_warning(
        result.all_analogs or result.analogs
    )
    if historical_warning:
        text += f"\n{historical_warning}\n"
    
    # Отклонение с эмодзи
    if result.market_deviation_percent < 0:
        text += f"• Отклонение от рынка: 📉 <b>{result.market_deviation_percent:.1f}%</b> (ниже рынка!)\n"
    else:
        text += f"• Отклонение от рынка: 📈 {result.market_deviation_percent:+.1f}%\n"
    
    text += "\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    
    if result.deal_type == "Аренда" and result.gap_yearly > 0:
        text += f"• Рыночная ставка за объект: {result.gap_yearly / 12.0:,.0f} ₽/мес\n"

    # Инвестиционные показатели (для покупки)
    if result.deal_type == "Покупка":
        text += "💰 <b>ИНВЕСТИЦИОННЫЕ ПОКАЗАТЕЛИ</b>\n\n"
        
        if result.gap_yearly > 0:
            text += f"• ГАП (годовой): {result.gap_yearly:,.0f} ₽\n"
        
        yield_emoji = "✅" if result.annual_yield_percent >= 10 else "❌"
        text += f"• Доходность: {yield_emoji} <b>{result.annual_yield_percent:.1f}%</b>\n"
        
        if result.payback_years > 0:
            payback_emoji = "✅" if result.payback_years <= 15 else "❌"
            text += f"• Срок окупаемости: {payback_emoji} {result.payback_years:.1f} лет\n"
        
        cap_emoji = "✅" if result.capitalization_percent >= 10 else "❌"
        text += f"• Капитализация: {cap_emoji} {result.capitalization_rub:,.0f} ₽ (<b>{result.capitalization_percent:.1f}%</b>)\n"
        
        text += "\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    
    # Вердикт
    text += f"🧠 <b>ВЕРДИКТ:</b> {verdict_emoji} <b>{verdict_color}</b>\n\n"
    
    text += "━━━━━━━━━━━━━━━━━━━━━━\n\n"
    
    # Объяснение
    text += f"💡 <b>ОБОСНОВАНИЕ</b>\n\n{result.explanation}\n"
    
    # Цена отсечения (если есть)
    if result.cutoff_price > 0 and result.deal_type == "Покупка":
        text += "\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        text += f"🎯 <b>ЦЕНА ОТСЕЧЕНИЯ</b>\n\n"
        text += f"Макс. цена для прохождения KPI: <b>{result.cutoff_price:,.0f} ₽</b>\n"
        
        if result.savings_potential > 0:
            text += f"Потенциальная экономия: {result.savings_potential:,.0f} ₽"
    
    # Мнение ИИ (экранируем HTML)
    if result.ai_opinion:
        import html
        safe_opinion = html.escape(result.ai_opinion)
        text += "\n\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        text += f"💬 <b>МНЕНИЕ ИИ</b>\n\n{safe_opinion}"
    
    return text
