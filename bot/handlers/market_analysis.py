"""
Сценарий 1: Анализ рынка по адресу

Пошаговый диалог:
1. Ввод адреса
2. Подтверждение геометки
3. Выбор сегмента
4. Ввод площади
5. Выбор типа сделки
6. Вывод результата
"""

import logging
import asyncio
from aiogram import Router, types, F
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardRemove

from core.config import CONFIG
from core.geocoder import geocode_address
from core.market_analyzer import (
    MarketAnalysisInput, 
    MarketAnalyzer, 
    Segment, 
    DealType,
    analyze_market
)
from bot.handlers.shared import heavy_semaphore, get_waiting_message
from bot.message_formatter import MessageFormatter
from bot.search_trace import SearchTrace
from core.feature_flags import feature_flags

logger = logging.getLogger(__name__)

market_router = Router(name="market_analysis")


def _make_source_label(analog, src_url: str) -> str:
    """Короткая метка источника для per-offer трассировки."""
    from urllib.parse import urlparse, parse_qs
    source = getattr(analog, "source", "") or ""
    if source == "map_api":
        return "из карты ↗"
    if not src_url:
        return "из CSV"
    try:
        p = urlparse(src_url)
        qs = parse_qs(p.query)
        host = p.netloc
        # Определяем fallback по параметрам
        region = qs.get("region", [""])[0]
        has_location = "location[0]" in p.query
        has_street = "street[0]" in p.query
        has_district = "district[0]" in p.query
        if has_location:
            label = "микрорайон"
        elif has_street:
            label = "улица"
        elif has_district:
            label = "район"
        elif region == "4593":
            label = "вся МО"
        elif "московская_область" in host or region == "4593":
            label = "вся МО"
        else:
            label = host.replace("www.cian.ru", "МО").replace(".cian.ru", "")
        return f"из списка ({label}) ↗"
    except Exception:
        return "из списка ↗"


class MarketAnalysisStates(StatesGroup):
    """Состояния для сценария анализа рынка"""
    waiting_for_address = State()
    confirming_location = State()
    selecting_segment = State()
    entering_area = State()
    selecting_deal_type = State()
    selecting_search_mode = State()
    processing = State()


# Клавиатуры
def get_segment_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора сегмента"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🏢 Офис", callback_data="market_seg_office"),
            InlineKeyboardButton(text="🏪 Стрит-ритейл", callback_data="market_seg_retail")
        ],
        [
            InlineKeyboardButton(text="🏛️ ОСЗ / здание", callback_data="market_seg_building"),
            InlineKeyboardButton(text="📦 Склад", callback_data="market_seg_warehouse")
        ],
        [
            InlineKeyboardButton(text="🏭 Производство", callback_data="market_seg_industrial"),
            InlineKeyboardButton(text="🌍 Земля", callback_data="market_seg_land")
        ],
        [
            InlineKeyboardButton(text="❌ Отмена", callback_data="market_cancel")
        ]
    ])


def get_deal_type_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора типа сделки"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🏷️ Аренда", callback_data="market_deal_rent"),
            InlineKeyboardButton(text="💰 Покупка", callback_data="market_deal_sale")
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="market_back_area"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="market_cancel")
        ]
    ])


def get_confirm_address_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура подтверждения адреса"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Да, верно", callback_data="market_address_confirm"),
            InlineKeyboardButton(text="❌ Нет, ввести заново", callback_data="market_address_reject")
        ]
    ])


def get_search_mode_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура выбора режима поиска"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🔀 Оба источника", callback_data="market_mode_both"),
        ],
        [
            InlineKeyboardButton(text="📋 Только cat.php (список)", callback_data="market_mode_list"),
            InlineKeyboardButton(text="🗺️ Только карта CIAN", callback_data="market_mode_map"),
        ],
        [
            InlineKeyboardButton(text="⬅️ Назад", callback_data="market_back_deal"),
            InlineKeyboardButton(text="❌ Отмена", callback_data="market_cancel")
        ]
    ])


def get_result_keyboard() -> InlineKeyboardMarkup:
    """Клавиатура после результата"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🔄 Новый анализ", callback_data="market_new"),
            InlineKeyboardButton(text="📋 Оценить лот", callback_data="market_start_evaluation")
        ]
    ])


# Хэндлеры

@market_router.message(Command("market"))
async def cmd_market(message: types.Message, state: FSMContext):
    """Начало сценария анализа рынка"""
    await state.clear()
    
    text = (
        "📊 <b>Анализ рынка недвижимости</b>\n\n"
        "Введите адрес объекта для анализа.\n\n"
        "<b>Примеры:</b>\n"
        "• Москва, ул. Тверская, 12\n"
        "• Подольск, Ленина 15\n"
        "• МО, Химки, Юбилейный пр-т 1\n\n"
        "💡 <i>Совет: указывайте полный адрес для точного геокодирования.</i>\n\n"
        "Для отмены введите /cancel"
    )
    
    await message.answer(text)
    await state.set_state(MarketAnalysisStates.waiting_for_address)


@market_router.message(Command("cancel"), StateFilter(MarketAnalysisStates))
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


@market_router.message(MarketAnalysisStates.waiting_for_address)
async def handle_address_input(message: types.Message, state: FSMContext):
    """Обработка ввода адреса"""
    logger.info(f"📨 handle_address_input вызван: text={repr(message.text)[:80]}, user={message.from_user.id}")
    if not message.text:
        await message.answer("⚠️ Пожалуйста, введите адрес текстом.")
        return
    address = message.text.strip()

    if len(address) < 3:
        await message.answer(
            "⚠️ Адрес слишком короткий. Введите полный адрес."
        )
        return
    
    # Показываем процесс
    processing_msg = await message.answer("🔍 Определяю координаты...")

    try:
        # Геокодируем
        result = await geocode_address(address)
    except Exception as e:
        logger.exception(f"Geocode error for address '{address}': {e}")
        await processing_msg.edit_text(
            "❌ <b>Ошибка геокодирования</b>\n\n"
            "Сервис определения координат недоступен. Попробуйте позже."
        )
        return

    if not result.success:
        await processing_msg.edit_text(
            "❌ <b>Адрес не найден</b>\n\n"
            "Возможные причины:\n"
            "• Опечатка в названии улицы\n"
            "• Отсутствует номер дома\n"
            "• Некорректный формат\n\n"
            "Попробуйте ввести адрес заново."
        )
        return

    # Сохраняем данные в state
    await state.update_data(
        original_address=address,
        normalized_address=result.normalized_address,
        latitude=result.latitude,
        longitude=result.longitude,
        district=result.district,
        city=result.city,
        geocoder_warning=result.quality_warning
    )

    try:
        await processing_msg.delete()
        await message.answer_location(
            latitude=result.latitude,
            longitude=result.longitude
        )
    except Exception as e:
        logger.warning(f"Failed to send location for '{address}': {e}")

    # Формируем сообщение с возможным предупреждением
    warning_text = f"\n\n{result.quality_warning}" if result.quality_warning else ""

    await message.answer(
        f"📍 <b>Найден адрес:</b>\n"
        f"{result.normalized_address}{warning_text}\n\n"
        f"Это верный адрес?",
        reply_markup=get_confirm_address_keyboard()
    )

    await state.set_state(MarketAnalysisStates.confirming_location)


@market_router.callback_query(F.data == "market_address_confirm", MarketAnalysisStates.confirming_location)
async def handle_address_confirm(callback: types.CallbackQuery, state: FSMContext):
    """Подтверждение адреса"""
    await callback.answer()
    
    await callback.message.edit_text(
        "✅ Адрес подтверждён!\n\n"
        "🏢 <b>Выберите сегмент недвижимости:</b>",
        reply_markup=get_segment_keyboard()
    )
    
    await state.set_state(MarketAnalysisStates.selecting_segment)


@market_router.callback_query(F.data == "market_address_reject", MarketAnalysisStates.confirming_location)
async def handle_address_reject(callback: types.CallbackQuery, state: FSMContext):
    """Отклонение адреса - ввести заново"""
    await callback.answer()
    
    await callback.message.edit_text(
        "📍 Введите адрес заново:"
    )
    
    await state.set_state(MarketAnalysisStates.waiting_for_address)


@market_router.callback_query(F.data.startswith("market_seg_"), MarketAnalysisStates.selecting_segment)
async def handle_segment_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор сегмента"""
    await callback.answer()
    
    segment_map = {
        "market_seg_office": Segment.OFFICE,
        "market_seg_retail": Segment.RETAIL,
        "market_seg_building": Segment.BUILDING,
        "market_seg_warehouse": Segment.WAREHOUSE,
        "market_seg_industrial": Segment.INDUSTRIAL,
        "market_seg_land": Segment.LAND,
    }
    
    segment = segment_map.get(callback.data, Segment.OTHER)
    await state.update_data(segment=segment.value, segment_key=segment.key)
    
    await callback.message.edit_text(
        f"✅ Сегмент: <b>{segment.value}</b>\n\n"
        f"📐 <b>Введите площадь объекта в м²:</b>\n\n"
        f"Примеры: 150, 500.5, 1200"
    )
    
    await state.set_state(MarketAnalysisStates.entering_area)


@market_router.message(MarketAnalysisStates.entering_area)
async def handle_area_input(message: types.Message, state: FSMContext):
    """Обработка ввода площади"""
    text = message.text.strip().replace(',', '.').replace(' ', '')
    
    try:
        area = float(text)
        if area <= 0:
            raise ValueError("Area must be positive")
        if area > 100000:
            await message.answer("⚠️ Слишком большая площадь. Введите реальное значение в м².")
            return
    except ValueError:
        await message.answer(
            "⚠️ Некорректное значение. Введите число.\n\n"
            "Примеры: 150, 500.5, 1200"
        )
        return
    
    await state.update_data(area=area)
    
    await message.answer(
        f"✅ Площадь: <b>{area:,.0f} м²</b>\n\n"
        f"💼 <b>Выберите тип сделки:</b>",
        reply_markup=get_deal_type_keyboard()
    )
    
    await state.set_state(MarketAnalysisStates.selecting_deal_type)


@market_router.callback_query(F.data == "market_back_area", MarketAnalysisStates.selecting_deal_type)
async def handle_back_to_area(callback: types.CallbackQuery, state: FSMContext):
    """Назад к вводу площади"""
    await callback.answer()
    
    data = await state.get_data()
    
    await callback.message.edit_text(
        f"📐 <b>Введите площадь объекта в м²:</b>\n\n"
        f"Текущее значение: {data.get('area', 'не указано')}\n"
        f"Примеры: 150, 500.5, 1200"
    )
    
    await state.set_state(MarketAnalysisStates.entering_area)


@market_router.callback_query(F.data.startswith("market_deal_"), MarketAnalysisStates.selecting_deal_type)
async def handle_deal_type_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор типа сделки — показываем выбор режима или сразу запускаем"""
    await callback.answer()

    deal_type = DealType.RENT if callback.data == "market_deal_rent" else DealType.SALE
    await state.update_data(deal_type=deal_type.value)

    data = await state.get_data()

    # Если флаг включён — спрашиваем режим поиска
    ask_mode = bool(CONFIG.get("cian_search_mode_ask_user", True))
    if ask_mode:
        await callback.message.edit_text(
            f"📍 {data.get('normalized_address', '')}\n"
            f"🏢 {data.get('segment', '')}  |  📐 {data.get('area', 0):,.0f} м²  |  💼 {deal_type.value}\n\n"
            f"🔍 <b>Выберите источник поиска аналогов:</b>\n\n"
            f"• <b>Оба источника</b> — наибольшее покрытие\n"
            f"• <b>Список</b> — cat.php, стандартная выдача CIAN\n"
            f"• <b>Карта</b> — пины на карте, точные координаты",
            reply_markup=get_search_mode_keyboard()
        )
        await state.set_state(MarketAnalysisStates.selecting_search_mode)
        return

    # Иначе — используем глобальный режим и сразу запускаем
    await state.update_data(search_mode=str(CONFIG.get("cian_search_mode", "both")))
    await _run_market_analysis(callback, state)


@market_router.callback_query(F.data.startswith("market_mode_"), MarketAnalysisStates.selecting_search_mode)
async def handle_search_mode_selection(callback: types.CallbackQuery, state: FSMContext):
    """Выбор режима поиска и запуск анализа"""
    await callback.answer()

    mode_map = {
        "market_mode_both": "both",
        "market_mode_list": "list_only",
        "market_mode_map": "map_only",
    }
    search_mode = mode_map.get(callback.data, "both")
    await state.update_data(search_mode=search_mode)
    await _run_market_analysis(callback, state)


async def _run_market_analysis(callback: types.CallbackQuery, state: FSMContext):
    """Запуск анализа рынка (общий код для обоих путей)"""
    data = await state.get_data()
    deal_type = DealType.RENT if data.get('deal_type') == DealType.RENT.value else DealType.SALE
    deal_type_val = deal_type.value
    search_mode = data.get('search_mode') or str(CONFIG.get("cian_search_mode", "both"))
    mode_labels = {"both": "оба источника", "list_only": "список", "map_only": "карта"}

    await callback.message.edit_text(
        f"⏳ <b>Анализирую рынок...</b>\n\n"
        f"📍 {data.get('normalized_address', '')}\n"
        f"🏢 {data.get('segment', '')}\n"
        f"📐 {data.get('area', 0):,.0f} м²\n"
        f"💼 {deal_type_val}  |  🔍 {mode_labels.get(search_mode, search_mode)}"
    )

    await state.set_state(MarketAnalysisStates.processing)

    # Запускаем анализ с семафором (макс 2 одновременных тяжёлых запроса)
    try:
        # Показываем предупреждение если семафор занят
        if heavy_semaphore.locked():
            try:
                await callback.message.edit_text(get_waiting_message())
            except Exception:
                pass

        async with heavy_semaphore:
            input_data = MarketAnalysisInput(
                address=data.get('original_address', ''),
                normalized_address=data.get('normalized_address', ''),
                latitude=data.get('latitude', 0),
                longitude=data.get('longitude', 0),
                segment=Segment.from_key(data.get('segment_key', '')) if data.get('segment_key') else Segment.from_string(data.get('segment', 'Другое')),
                area=data.get('area', 0),
                deal_type=deal_type,
                district=data.get('district', ''),
                city=data.get('city', ''),
                radius_km=CONFIG.get('area_search_radius', 5.0),
                # Всегда собираем оба типа — sale нужен для расчёта yield даже при выборе аренды.
                # Фильтрация по типу сделки происходит в market_analyzer._calculate_metrics.
                required_offer_types=("sale", "rent"),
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
                result = await analyze_market(input_data, search_trace=trace)
            finally:
                progress_task.cancel()

            if result.success:
                # Формируем результат
                response = format_market_analysis_result(result)
                if trace is not None:
                    spoiler = trace.render_telegram()
                    if spoiler:
                        response = response + "\n\n" + spoiler
                await callback.message.edit_text(
                    response,
                    reply_markup=get_result_keyboard()
                )
                # Записываем on-demand результат в ту же Google-таблицу, что и утренний
                # парсинг (cian_sale_all/cian_rent_all + сводка в on_demand_results).
                # В фоне через to_thread — не блокирует ответ пользователю.
                try:
                    from bot.sheets_persist import persist_market_analysis, fire_and_forget
                    fire_and_forget(persist_market_analysis, result, input_data, callback.from_user.id)
                except Exception:
                    logger.exception("persist_market_analysis scheduling failed")
            else:
                await callback.message.edit_text(
                    f"❌ <b>Анализ не удался</b>\n\n"
                    f"{result.error_message}\n\n"
                    f"Попробуйте изменить параметры поиска.",
                    reply_markup=get_result_keyboard()
                )
    
    except Exception as e:
        logger.exception(f"Market analysis error: {e}")
        await callback.message.edit_text(
            "❌ <b>Ошибка анализа</b>\n\n"
            "Произошла внутренняя ошибка. Попробуйте позже.",
            reply_markup=get_result_keyboard()
        )
    
    finally:
        await state.clear()


@market_router.callback_query(F.data == "market_new")
async def handle_new_analysis(callback: types.CallbackQuery, state: FSMContext):
    """Новый анализ"""
    await callback.answer()
    await state.clear()
    
    text = (
        "📊 <b>Анализ рынка недвижимости</b>\n\n"
        "Введите адрес объекта для анализа.\n\n"
        "<b>Примеры:</b>\n"
        "• Москва, ул. Тверская, 12\n"
        "• Подольск, Ленина 15\n\n"
        "Для отмены введите /cancel"
    )
    
    await callback.message.edit_text(text)
    await state.set_state(MarketAnalysisStates.waiting_for_address)


@market_router.callback_query(F.data == "market_cancel")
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


def format_market_analysis_result(result) -> str:
    """Форматирование результата анализа рынка"""
    
    # Определяем единицу измерения
    if result.deal_type == "Аренда":
        price_unit = "₽/м²/год"
        value_label = "Оценка аренды объекта"
    else:
        price_unit = "₽/м²"
        value_label = "Оценка стоимости объекта"
    
    text = (
        f"📊 <b>АНАЛИЗ РЫНКА</b>\n\n"
        f"📍 <b>Адрес:</b> {result.address}\n"
        f"🏗️ <b>Сегмент:</b> {result.segment}\n"
        f"📐 <b>Площадь:</b> {result.area:,.0f} м²\n"
        f"💼 <b>Тип сделки:</b> {result.deal_type}\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"💰 <b>РЫНОЧНЫЕ ПОКАЗАТЕЛИ</b>\n\n"
        f"• Медианная цена за м²: <b>{result.median_price_per_sqm:,.0f}</b> {price_unit}\n"
        f"• Диапазон: {result.min_price_per_sqm:,.0f} — {result.max_price_per_sqm:,.0f} {price_unit}\n"
        f"• {value_label}: <b>{result.estimated_value:,.0f}</b> ₽"
    )

    historical_warning = MessageFormatter.historical_benchmark_warning(
        result.analogs
    )
    if historical_warning:
        text += f"\n\n{historical_warning}"
    
    if result.gap_yearly > 0:
        text += f"\n• ГАП (годовой): <b>{result.gap_yearly:,.0f}</b> ₽"
        text += f"\n• ГАП (месячный): {result.gap_monthly:,.0f} ₽"
    
    text += f"\n• Найдено аналогов: <b>{result.analogs_count}</b>"
    
    text += "\n\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
    
    # Комментарий
    text += f"📝 <b>СИТУАЦИЯ НА РЫНКЕ</b>\n\n{result.market_comment}"
    
    # Топ аналоги
    if result.analogs:
        text += "\n\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
        text += f"🔗 <b>ТОП АНАЛОГИ</b> ({len(result.analogs)} шт.)\n\n"

        # Уникальные источники поиска (всегда видны — помогает понять откуда аналоги)
        seen_search_urls: dict = {}
        for _a in result.analogs:
            _su = getattr(_a, "search_url", "") or ""
            _smu = getattr(_a, "search_map_url", "") or ""
            _url = _su or _smu  # предпочитаем прямой список (/cat.php), не карту
            if _url and _url not in seen_search_urls:
                try:
                    from urllib.parse import urlparse, parse_qs
                    _p = urlparse(_url)
                    _host = _p.netloc.replace("www.cian.ru", "CIAN МО").replace(".cian.ru", "")
                    _qs = parse_qs(_p.query)
                    _dt = _qs.get("deal_type", [""])[0]
                    _dt_label = {"rent": "аренда", "sale": "продажа"}.get(_dt, _dt)
                    _label = f"{_host} ({_dt_label})" if _dt_label else _host
                except Exception:
                    _label = "CIAN"
                seen_search_urls[_url] = _label
        if seen_search_urls:
            _links = " · ".join(
                f'<a href="{u}">{lbl}</a>' for u, lbl in seen_search_urls.items()
            )
            text += f"🔍 Источники поиска: {_links}\n\n"

        for i, analog in enumerate(result.analogs[:10], 1):
            price_per_sqm = analog.price / analog.area if analog.area > 0 else 0
            addr_short = analog.address[:40] + "..." if len(analog.address) > 40 else analog.address
            text += f"{i}. {addr_short}\n"
            text += f"   {analog.area:,.0f} м², {price_per_sqm:,.0f} ₽/м²\n"
            dist = getattr(analog, 'distance_to_lot', 0.0) or 0.0
            district_name = getattr(analog, 'district', '') or ''
            if isinstance(dist, (int, float)) and dist > 0:
                text += f"   📏 {dist:.1f} км"
                if district_name:
                    text += f" ({district_name})"
                text += "\n"
            elif district_name:
                text += f"   📍 {district_name}\n"
            if getattr(analog, "source", "") == "historical_csv":
                text += "   🗄️ Архивная строка (ссылка не публикуется)\n"
            elif analog.url:
                _su = getattr(analog, "search_url", "") or ""
                _smu = getattr(analog, "search_map_url", "") or ""
                _src_url = _su or _smu
                _src_label = _make_source_label(analog, _src_url)
                if _src_url:
                    text += f"   <a href=\"{analog.url}\">Открыть</a> · <a href=\"{_src_url}\">{_src_label}</a>\n"
                else:
                    text += f"   <a href=\"{analog.url}\">Открыть</a>\n"
            if MessageFormatter.analog_debug_enabled():
                text += f"   • raw source: {MessageFormatter._source_label(analog)}\n"
    
    return text
