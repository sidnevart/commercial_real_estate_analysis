"""
Форматирование сообщений для Telegram бота
"""
import logging
from typing import List, Optional
from core.models import Lot, Offer
from core.config import CONFIG
from datetime import datetime
from pathlib import Path
import json



logger = logging.getLogger(__name__)

class MessageFormatter:
    @staticmethod
    def _source_label(offer: Offer) -> str:
        source = (getattr(offer, "source", "") or "").strip().lower()
        if source == "live":
            return "CIAN live"
        if source == "csv":
            return "локальная CSV/таблица"
        if source == "historical_csv":
            snapshot_date = getattr(offer, "source_snapshot_date", "") or ""
            suffix = f" ({snapshot_date})" if snapshot_date else ""
            return f"исторический CSV{suffix}"
        if source == "offers_cache":
            return "SQLite-кэш"
        return source or "неизвестно"

    @staticmethod
    def historical_benchmark_warning(offers: List[Offer]) -> str:
        historical = [
            offer
            for offer in (offers or [])
            if (getattr(offer, "source", "") or "") == "historical_csv"
        ]
        if not historical:
            return ""

        snapshot_dates = sorted(
            {
                getattr(offer, "source_snapshot_date", "") or ""
                for offer in historical
                if getattr(offer, "source_snapshot_date", "")
            }
        )
        display_dates = []
        for value in snapshot_dates:
            try:
                display_dates.append(
                    datetime.strptime(value, "%Y-%m-%d").strftime("%d.%m.%Y")
                )
            except ValueError:
                display_dates.append(value)
        date_suffix = (
            f" · снимок от {', '.join(display_dates)}" if display_dates else ""
        )
        return (
            f"⚠️ <b>ИСТОРИЧЕСКИЙ ОРИЕНТИР</b>{date_suffix}\n"
            "Снимок помогает оценить рынок, но не подтверждает активность объявлений."
        )

    @staticmethod
    def _analog_trace_markdown(offer: Offer) -> str:
        parts = [f"   • *Источник:* {MessageFormatter._source_label(offer)}"]
        search_map_url = getattr(offer, "search_map_url", "") or ""
        search_url = getattr(offer, "search_url", "") or ""
        if search_map_url:
            parts.append(f"   • *Выдача CIAN:* [Карта]({search_map_url})")
        elif search_url:
            parts.append(f"   • *Выдача CIAN:* [Список]({search_url})")
        return "\n".join(parts)

    @staticmethod
    def analog_debug_enabled() -> bool:
        if CONFIG.get("analog_source_debug_enabled", False):
            return True
        try:
            from core.feature_flags import feature_flags
            return feature_flags.debug_mode
        except Exception:
            return False

    @staticmethod
    def _safe_float(value, default=0.0):
        """Безопасное преобразование значения в float"""
        if value is None:
            return default
        try:
            if isinstance(value, str):
                # Убираем пробелы и запятые
                value = value.replace(' ', '').replace(',', '')
            return float(value)
        except (ValueError, TypeError):
            return default

    @staticmethod
    def _canonical_rent_metrics(offer: Offer) -> tuple[float, float]:
        """Возвращает rent total и ₽/м²/мес в каноническом виде для UI."""
        area = MessageFormatter._safe_float(getattr(offer, "area", 0), 0)
        price = MessageFormatter._safe_float(getattr(offer, "price", 0), 0)
        price_per_sqm = MessageFormatter._safe_float(
            getattr(offer, "price_per_sqm", 0),
            0,
        )

        if price >= 1000 and area > 0:
            return price, price / area

        if price_per_sqm > 15000:
            price_per_sqm /= 12.0

        if price_per_sqm > 0 and area > 0:
            return price_per_sqm * area, price_per_sqm

        return price, price_per_sqm
    
    @staticmethod
    def format_lot_analysis(lot: Lot, daily_lot_number: Optional[int] = None) -> str:
        """Форматирует анализ лота по образцу из ТЗ"""
        
        # ИСПРАВЛЕНО: Используем порядковый номер лота за сегодня
        lot_display = f"Лот №{lot.daily_lot_number} сегодня"
        source = getattr(lot, 'source', 'memory')
        
        # Основная информация
        message = f"🔷 *{lot_display}*\n\n"
        
        # Остальной код остается без изменений...
        message += f"🏢 *Лот:* {lot.name}\n"
        message += f"📍 *Адрес:* {lot.address}\n"
        
        # Категория из классификации
        category = "Не определена"
        if hasattr(lot, 'category') and lot.category:
            category = lot.category or "Не определена"
        message += f"🏗️ *Категория:* {category}\n\n"
        
        # Финансовые показатели
        message += "📊 *Финансовые показатели*\n"
        
        # Площадь - безопасное преобразование
        area = MessageFormatter._safe_float(lot.area, 0)
        area_display = f"{area:,.1f}" if area != int(area) else f"{area:,.0f}"
        message += f"• *Площадь:* {area_display} м²\n"
        
        # Цена за м² - безопасное преобразование
        current_price_per_sqm = MessageFormatter._safe_float(getattr(lot, 'current_price_per_sqm', 0), 0)
        if current_price_per_sqm == 0:
            price = MessageFormatter._safe_float(lot.price, 0)
            current_price_per_sqm = price / area if area > 0 else 0
        message += f"• *Цена за м² (текущая):* {current_price_per_sqm:,.0f} ₽\n"
        
        # Рыночная цена за м² - безопасное преобразование
        market_price_per_sqm = MessageFormatter._safe_float(getattr(lot, 'market_price_per_sqm', 0), 0)
        if market_price_per_sqm == 0:
            market_price_per_sqm = current_price_per_sqm
        message += f"• *Рыночная цена за м²:* {market_price_per_sqm:,.0f} ₽\n"
        
        # Общие цены - безопасное преобразование
        price = MessageFormatter._safe_float(lot.price, 0)
        message += f"• *Текущая цена:* {price:,.0f} ₽\n"
        
        market_value = MessageFormatter._safe_float(getattr(lot, 'market_value', lot.price), price)
        message += f"• *Рыночная оценка:* {market_value:,.0f} ₽\n"
        
        # ГАП - безопасное преобразование
        monthly_gap = MessageFormatter._safe_float(getattr(lot, 'monthly_gap', 0), 0)
        if source == "memory":
            yearly_gap = monthly_gap * 12
        else:
            yearly_gap = monthly_gap
        message += f"• *ГАП:* {yearly_gap:,.0f} ₽/год\n"
        
        # 💰 КЛЮЧЕВОЕ ИСПРАВЛЕНИЕ: ДОХОДНОСТЬ - УМНОЖАЕМ НА 100 
        # Доходность - безопасное преобразование
        annual_yield_percent = MessageFormatter._safe_float(getattr(lot, 'annual_yield_percent', 0), 0)
        if source == "memory":
            annual_yield_percent *= 100
        yield_display = annual_yield_percent
        message += f"• *Доходность:* {yield_display:.2f}%\n"
        
        # 💰 КЛЮЧЕВОЕ ИСПРАВЛЕНИЕ: КАПИТАЛИЗАЦИЯ - УМНОЖАЕМ НА 100
        # Капитализация - безопасное преобразование
        capitalization_rub = MessageFormatter._safe_float(getattr(lot, 'capitalization_rub', 0), 0)
        capitalization_percent = MessageFormatter._safe_float(getattr(lot, 'capitalization_percent', 0), 0)
        if source == "memory":
            capitalization_percent *= 100
        cap_display = capitalization_percent
        message += f"• *Капитализация:* {capitalization_rub:,.0f} ₽ ({cap_display:.2f}%)\n"
    
        # Капитализация без офисов - безопасное преобразование
        cap_wo_offices_rub = MessageFormatter._safe_float(getattr(lot, 'capitalization_without_offices', 0), 0)
        cap_wo_offices_percent = MessageFormatter._safe_float(getattr(lot, 'capitalization_without_offices_percent', 0), 0)
        if source == 'memory':
            cap_wo_offices_percent *= 100
        cap_wo_display = cap_wo_offices_percent
        message += f"• *Капитализация без учета офисов:* {cap_wo_offices_rub:,.0f} ₽ ({cap_wo_display:.2f}%)\n"
        
        # Отклонение от рынка
        if market_price_per_sqm > 0 and current_price_per_sqm > 0:
            market_deviation_percent = ((current_price_per_sqm - market_price_per_sqm) / market_price_per_sqm) * 100
            deviation_emoji = "📉" if market_deviation_percent < 0 else "📈"
            message += f"• *Отклонение от рынка:* {deviation_emoji} {market_deviation_percent:.1f}%\n\n"
        else:
            message += f"• *Отклонение от рынка:* ❓ Нет данных\n\n"
        
        # Информация о торгах
        message += "🏛️ *Инфо о торгах*\n"
        message += f"• *Начальная цена:* {lot.price:,.0f} ₽\n"
        message += f"• *Аукцион:* {lot.auction_type}\n"
        message += f"• *Документ:* {lot.notice_number}\n\n"
        
        # 💰 ИСПРАВЛЕНО: Рекомендации с правильными процентами (используем уже умноженные)
        plus_count = getattr(lot, 'plus_count', 0)
        plus_rental = getattr(lot, 'plus_rental', 0)
        plus_sale = getattr(lot, 'plus_sale', 0)
        
        # Логика рекомендаций (используем умноженные значения)
        if yield_display >= 20 and cap_display >= 10:
            recommendation_emoji = "🔥"
            recommendation_text = "идеальный лот!"
            recommendation_reason = (
                f"Превосходные показатели: доходность {yield_display:.1f}% (≥20%), "
                f"капитализация {cap_display:.1f}% (≥10%). "
                f"Объект значительно выгоднее рынка."
            )
        elif yield_display >= 20:
            recommendation_emoji = "✅"
            recommendation_text = "хороший лот"
            recommendation_reason = (
                f"Высокая доходность {yield_display:.1f}% (≥20%). "
                f"Отличный объект для получения арендного дохода."
            )
        elif cap_display >= 10:
            recommendation_emoji = "✅"
            recommendation_text = "хороший лот"
            recommendation_reason = (
                f"Хорошая капитализация {cap_display:.1f}% (≥10%). "
                f"Выгодная покупка для перепродажи."
            )
        else:
            recommendation_emoji = "❌"
            recommendation_text = "НЕ рекомендовано"
            
            reasons = []
            if yield_display < 20:
                reasons.append(f"доходность {yield_display:.1f}% (<20%)")
            if cap_display < 10:
                reasons.append(f"капитализация {cap_display:.1f}% (<10%)")
            
            recommendation_reason = f"Показатели ниже порогов: {', '.join(reasons)}. Требует дополнительного анализа."
        
        message += f"🧠 *Мнение ИИ:* {recommendation_emoji} {recommendation_text}\n"
        message += f"💡 *Обоснование:* {recommendation_reason}\n"
        
        # Показываем фактические плюсики
        if plus_count > 0:
            message += f"⭐ *Плюсы:* {plus_count}/2 (аренда: {'✅' if plus_rental else '❌'}, продажа: {'✅' if plus_sale else '❌'})\n"
        
        message += "\n"
        
        # Ссылка на торги
        message += f"🔗 [Лот на torgi.gov.ru]({lot.auction_url})"
        
        return message


    @staticmethod
    def format_analogs_list(offers: List[Offer]) -> str:
        """ИСПРАВЛЕНО: Форматирует список аналогов с правильными ценами"""
        if not offers:
            return "❌ Аналоги не найдены"
        
        # Разделяем по типу предложений
        sale_offers = [o for o in offers if getattr(o, 'type', 'sale') == 'sale']
        rent_offers = [o for o in offers if getattr(o, 'type', 'rent') == 'rent']
        
        historical_warning = MessageFormatter.historical_benchmark_warning(offers)
        message = f"{historical_warning}\n\n" if historical_warning else ""
        
        # Продажа
        if sale_offers:
            message += "🔷 *Продажа:*\n"
            for i, offer in enumerate(sale_offers[:3], 1):  # Максимум 3 объявления
                # ИСПРАВЛЕНО: Правильный расчет цены за м²
                if hasattr(offer, 'price_per_sqm') and offer.price_per_sqm > 0:
                    price_per_sqm = offer.price_per_sqm
                else:
                    price_per_sqm = offer.price / offer.area if offer.area > 0 else 0
                
                message += f"{i}. 📍 {offer.address}\n"
                message += f"   • {offer.area:,.0f} м²\n"
                
                # ИСПРАВЛЕНО: Проверяем что цены больше 0
                if price_per_sqm > 0:
                    message += f"   • {price_per_sqm:,.0f} ₽/м²\n"
                else:
                    message += f"   • Цена не указана\n"
                    
                if offer.price > 0:
                    message += f"   • *Цена:* {offer.price:,.0f} ₽\n"
                else:
                    message += f"   • *Цена:* Не указана\n"
                
                # Расстояние если есть
                if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                    message += f"   • *Расстояние:* {offer.distance_to_lot:.1f} км\n"
                
                # Район если есть
                if hasattr(offer, 'district') and offer.district:
                    message += f"   • *Район:* {offer.district}\n"
                
                # Ссылка если есть
                if getattr(offer, "source", "") == "historical_csv":
                    message += "   🗄️ Архивная строка (ссылка не публикуется)\n"
                elif hasattr(offer, 'url') and offer.url:
                    message += f"   🔗 [Ссылка]({offer.url})\n"

                if MessageFormatter.analog_debug_enabled():
                    message += MessageFormatter._analog_trace_markdown(offer) + "\n"
                
                message += "\n"
        
        # Аренда
        if rent_offers:
            message += "🔷 *Аренда:*\n"
            for i, offer in enumerate(rent_offers[:3], 1):  # Максимум 3 объявления
                total_rent, price_per_sqm = MessageFormatter._canonical_rent_metrics(offer)
                
                message += f"{i}. 📍 {offer.address}\n"
                message += f"   • {offer.area:,.0f} м²\n"
                
                if price_per_sqm > 0:
                    message += f"   • {price_per_sqm:,.0f} ₽/м²/мес\n"
                else:
                    message += f"   • Цена не указана\n"
                    
                if total_rent > 0:
                    message += f"   • *Общая аренда:* {total_rent:,.0f} ₽/мес\n"
                else:
                    message += f"   • *Общая аренда:* Не указана\n"
                
                # Расстояние если есть
                if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                    message += f"   • *Расстояние:* {offer.distance_to_lot:.1f} км\n"
                
                # Район если есть
                if hasattr(offer, 'district') and offer.district:
                    message += f"   • *Район:* {offer.district}\n"
                
                # Ссылка если есть
                if getattr(offer, "source", "") == "historical_csv":
                    message += "   🗄️ Архивная строка (ссылка не публикуется)\n"
                elif hasattr(offer, 'url') and offer.url:
                    message += f"   🔗 [Ссылка]({offer.url})\n"

                if MessageFormatter.analog_debug_enabled():
                    message += MessageFormatter._analog_trace_markdown(offer) + "\n"
                
                message += "\n"
        
        # Статистика
        total_offers = len(offers)
        message += f"📊 *Всего найдено:* {total_offers} объявлений"
        if sale_offers and rent_offers:
            message += f" ({len(sale_offers)} продажа, {len(rent_offers)} аренда)"
        
        return message
    
    @staticmethod
    def format_error_message(error_text: str) -> str:
        """Форматирует сообщение об ошибке"""
        return f"❌ *Ошибка:* {error_text}\n\nПопробуйте позже или обратитесь к администратору."
    
    @staticmethod
    def format_subscription_stats(total_lots: int, recommended_lots: int) -> str:
        """Форматирует статистику по подписке"""
        return (
            f"📊 *Статистика за сегодня:*\n"
            f"• Всего лотов: {total_lots}\n"
            f"• Рекомендованных: {recommended_lots}\n"
            f"• Эффективность фильтра: {(recommended_lots/total_lots*100):.1f}%" 
            if total_lots > 0 else "📊 Сегодня новых лотов не было"
        )

    @staticmethod
    def format_short_lot_summary(lot) -> str:
        """Краткое описание лота для списков"""
        try:
            yield_percent = getattr(lot, 'annual_yield_percent', 0)
            price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
            
            summary = f"🏢 {lot.name[:50]}{'...' if len(lot.name) > 50 else ''}\n"
            summary += f"📍 {lot.address}\n"
            summary += f"💰 {price_per_sqm:,.0f} ₽/м² • {lot.area:,.0f} м²"
            
            if yield_percent > 0:
                summary += f" • {yield_percent:.1f}% доходность"
            
            return summary
            
        except Exception as e:
            logger.error(f"Error formatting lot summary: {e}")
            return f"❌ Ошибка форматирования лота {getattr(lot, 'id', 'unknown')}"
    @staticmethod
    def format_analogs_with_lot_info(lot: Lot, offers: List[Offer]) -> str:
        """Форматирует аналоги с информацией о лоте"""
        if not lot:
            return MessageFormatter.format_analogs_list(offers)
        
        # Информация о лоте
        message = f"🏢 **Лот:** {lot.name[:100]}{'...' if len(lot.name) > 100 else ''}\n"
        message += f"📍 **Адрес:** {lot.address}\n"
        message += f"📐 **Площадь лота:** {lot.area:,.0f} м²\n"
        
        if lot.price > 0:
            price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
            message += f"💰 **Цена лота:** {lot.price:,.0f} ₽ ({price_per_sqm:,.0f} ₽/м²)\n"
        
        message += "\n" + "─" * 30 + "\n\n"
        message += MessageFormatter.format_analogs_list(offers)
        
        return message
