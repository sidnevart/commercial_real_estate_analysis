"""
Форматирование сообщений для Telegram бота
"""
import logging
from typing import List
from core.models import Lot, Offer

logger = logging.getLogger(__name__)

class MessageFormatter:
    @staticmethod
    def format_lot_analysis(lot: Lot) -> str:
        """Форматирует анализ лота по образцу из ТЗ"""
        
        # Основная информация
        message = f"🔷 *Лот №{lot.id} сегодня*\n\n"
        
        # Описание объекта
        message += f"🏢 *Лот:* {lot.name}\n"
        message += f"📍 *Адрес:* {lot.address}\n"
        
        # Категория из классификации
        category = "Не определена"
        if hasattr(lot, 'classification') and lot.classification:
            category = lot.classification.category or "Не определена"
        message += f"🏗️ *Категория:* {category}\n\n"
        
        # Финансовые показатели
        message += "📊 *Финансовые показатели*\n"
        
        # ИСПРАВЛЕНО: Берем точную площадь из Excel
        area_display = f"{lot.area:,.1f}" if lot.area != int(lot.area) else f"{lot.area:,.0f}"
        message += f"• *Площадь:* {area_display} м²\n"
        
        # ИСПРАВЛЕНО: Цена за м² напрямую из метрик лота
        current_price_per_sqm = getattr(lot, 'current_price_per_sqm', 0)
        if current_price_per_sqm == 0:
            current_price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
        message += f"• *Цена за м² (текущая):* {current_price_per_sqm:,.0f} ₽\n"
        
        # ИСПРАВЛЕНО: Рыночная цена за м² из метрик
        market_price_per_sqm = getattr(lot, 'market_price_per_sqm', 0)
        if market_price_per_sqm == 0:
            market_price_per_sqm = current_price_per_sqm  # Fallback
        message += f"• *Рыночная цена за м²:* {market_price_per_sqm:,.0f} ₽\n"
        
        # Общие цены
        message += f"• *Текущая цена:* {lot.price:,.0f} ₽\n"
        
        market_value = getattr(lot, 'market_value', lot.price)  # Fallback к текущей цене
        message += f"• *Рыночная оценка:* {market_value:,.0f} ₽\n"
        
        # ИСПРАВЛЕНО: ГАП напрямую из метрик
        monthly_gap = getattr(lot, 'monthly_gap', 0)
        message += f"• *ГАП:* {monthly_gap:,.0f} ₽/мес\n"
        
        # ИСПРАВЛЕНО: Доходность напрямую из Excel (НЕ ПЕРЕСЧИТЫВАЕМ!)
        annual_yield_percent = getattr(lot, 'annual_yield_percent', 0)
        # ИСПРАВЛЕНО: Инициализируем yield_display ДО использования
        yield_display = 0.0
        
        # Если в Excel указано 112,89%, то так и показываем
        if annual_yield_percent > 0:
            # Если значение больше 1, значит уже в процентах
            if annual_yield_percent > 1:
                yield_display = annual_yield_percent
            else:
                # Если меньше 1, умножаем на 100
                yield_display = annual_yield_percent * 100
            message += f"• *Доходность:* {yield_display:.2f}%\n"
        else:
            yield_display = 0.0
            message += f"• *Доходность:* 0.0%\n"
        
        # ИСПРАВЛЕНО: Капитализация напрямую из Excel
        capitalization_rub = getattr(lot, 'capitalization_rub', 0)
        capitalization_percent = getattr(lot, 'capitalization_percent', 0)
        
        # Форматируем капитализацию в процентах
        if capitalization_percent > 1:
            cap_percent_display = capitalization_percent
        else:
            cap_percent_display = capitalization_percent * 100
        
        message += f"• *Капитализация:* {capitalization_rub:,.0f} ₽ ({cap_percent_display:.2f}%)\n"
        
        # ИСПРАВЛЕНО: Отклонение от рынка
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
        
        # ИСПРАВЛЕНО: Рекомендации на основе правильных данных
        plus_count = getattr(lot, 'plus_count', 0)
        plus_rental = getattr(lot, 'plus_rental', 0)
        plus_sale = getattr(lot, 'plus_sale', 0)
        
        if plus_count == 2:
            recommendation_emoji = "🔥"
            recommendation_text = "идеальный лот!"
            recommendation_reason = (
                f"Отличные показатели: доходность {yield_display:.1f}%, "
                f"капитализация {cap_percent_display:.1f}%. "
                f"Объект значительно выгоднее рынка."
            )
        elif plus_count == 1:
            recommendation_emoji = "✅"
            if plus_rental:
                recommendation_text = "хороший лот"
                recommendation_reason = (
                    f"Высокая доходность аренды {yield_display:.1f}%. "
                    f"Стоит рассмотреть для инвестиций."
                )
            else:
                recommendation_text = "хороший лот"
                recommendation_reason = (
                    f"Достойные показатели. "
                    f"Подходит для стабильных инвестиций."
                )
        else:
            recommendation_emoji = "❌"
            recommendation_text = "НЕ рекомендовано"
            
            # Детальные причины отказа
            reasons = []
            if yield_display < 8:
                reasons.append(f"низкая доходность {yield_display:.1f}%")
            if capitalization_rub == 0:
                reasons.append("нулевая капитализация")
            
            if not reasons:
                reasons.append("показатели ниже пороговых значений")
            
            recommendation_reason = f"Проблемы: {', '.join(reasons)}. Высокие риски для инвестора."
        
        message += f"🧠 *Мнение ИИ:* {recommendation_emoji} {recommendation_text}\n"
        message += f"💡 *Обоснование:* {recommendation_reason}\n"
        
        # ДОБАВЛЕНО: Показываем плюсики для понимания
        if plus_count > 0:
            message += f"⭐ *Плюсы:* {plus_count}/2 (аренда: {'✅' if plus_rental else '❌'}, продажа: {'✅' if plus_sale else '❌'})\n"
        
        message += "\n"
        
        # Ссылка на торги (будет добавлена как кнопка)
        message += f"🔗 [Лот на torgi.gov.ru]({lot.auction_url})"
        
        return message
    @staticmethod
    def format_analogs_list(offers: List[Offer]) -> str:
        """Форматирует список аналогов"""
        if not offers:
            return "❌ Аналоги не найдены"
        
        # Разделяем по типу предложений
        sale_offers = [o for o in offers if getattr(o, 'type', 'sale') == 'sale']
        rent_offers = [o for o in offers if getattr(o, 'type', 'rent') == 'rent']
        
        message = ""
        
        # Продажа
        if sale_offers:
            message += "🔷 *Продажа:*\n"
            for i, offer in enumerate(sale_offers[:3], 1):  # Максимум 3 объявления
                price_per_sqm = offer.price / offer.area if offer.area > 0 else 0
                
                message += f"{i}. 📍 {offer.address}\n"
                message += f"   • {offer.area:,.0f} м²\n"
                message += f"   • {price_per_sqm:,.0f} ₽/м²\n"
                message += f"   • *Цена:* {offer.price:,.0f} ₽\n"
                
                # Расстояние если есть
                if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                    message += f"   • *Расстояние:* {offer.distance_to_lot:.1f} км\n"
                
                # Ссылка если есть
                if hasattr(offer, 'url') and offer.url:
                    message += f"   🔗 [Ссылка]({offer.url})\n"
                
                message += "\n"
        
        # Аренда
        if rent_offers:
            message += "🔷 *Аренда:*\n"
            for i, offer in enumerate(rent_offers[:3], 1):  # Максимум 3 объявления
                price_per_sqm = offer.price / offer.area if offer.area > 0 else 0
                
                message += f"{i}. 📍 {offer.address}\n"
                message += f"   • {offer.area:,.0f} м²\n"
                message += f"   • {price_per_sqm:,.0f} ₽/м²/мес\n"
                message += f"   • *Общая аренда:* {offer.price:,.0f} ₽/мес\n"
                
                # Расстояние если есть
                if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                    message += f"   • *Расстояние:* {offer.distance_to_lot:.1f} км\n"
                
                # Ссылка если есть
                if hasattr(offer, 'url') and offer.url:
                    message += f"   🔗 [Ссылка]({offer.url})\n"
                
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
