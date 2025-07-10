"""
Сервис поиска аналогов недвижимости
"""
import logging
from typing import List, Optional
from core.models import Lot, Offer
from datetime.datetime import datetime
from pathlib import Path

logger = logging.getLogger(__name__)

class AnalogSearchService:
    @staticmethod
    @staticmethod
    async def find_analogs_for_address(address: str, radius_km: float = 3.0) -> List[Offer]:
        """
        Поиск аналогов для адреса (fallback для команды /analogs)
        """
        logger.info(f"Searching analogs for address: {address}")
        
        try:
            # Сначала пробуем найти в базе
            from parser.google_sheets import find_analogs_by_address_in_sheets
            
            analogs = find_analogs_by_address_in_sheets(address, radius_km)
            
            if analogs:
                logger.info(f"Found {len(analogs)} analogs in database for {address}")
                return AnalogSearchService._sort_offers_by_relevance(analogs)
            
            # Fallback: поиск онлайн (только если в базе ничего нет)
            logger.warning(f"No analogs in database for {address}, falling back to online search")
            
            from parser.cian_minimal import fetch_nearby_offers, unformatted_address_to_cian_search_filter
            
            search_filter = unformatted_address_to_cian_search_filter(address)
            sale_offers, rent_offers = fetch_nearby_offers(search_filter, "temp_uuid")
            
            offers = sale_offers + rent_offers
            sorted_offers = AnalogSearchService._sort_offers_by_relevance(offers)
            
            logger.info(f"Found {len(sorted_offers)} analogs online for {address}")
            return sorted_offers
            
        except Exception as e:
            logger.error(f"Error searching analogs for {address}: {e}")
            return []
    
    @staticmethod
    async def find_analogs_for_lot(lot: Lot, radius_km: float = 3.0) -> List[Offer]:
        """
        Поиск аналогов для конкретного лота
        
        Args:
            lot: Лот для которого ищем аналоги
            radius_km: Радиус поиска в километрах
            
        Returns:
            Список найденных аналогов
        """
        return await AnalogSearchService.find_analogs_for_address(lot.address, radius_km)
    
    @staticmethod
    async def find_analogs_for_lot_uuid(lot_uuid: str, radius_km: float = 3.0) -> List[Offer]:
        """
        ИСПРАВЛЕНО: Быстрый поиск аналогов с подробной отладкой
        """
        logger.info(f"🚀 Быстрый поиск аналогов для лота UUID: {lot_uuid}")
        
        try:
            # ИСПРАВЛЕНО: Импортируем правильную функцию
            from parser.google_sheets import find_analogs_in_sheets_optimized
            
            # Проверяем что UUID не пустой
            if not lot_uuid or lot_uuid.strip() == "":
                logger.error("UUID лота пустой или None")
                return []
            
            logger.info(f"Ищем аналоги для UUID: '{lot_uuid}'")
            analogs = find_analogs_in_sheets_optimized(lot_uuid, radius_km)
            
            if analogs:
                # ДОБАВЛЕНО: Отладочная информация о ценах
                logger.info(f"✅ Найдено {len(analogs)} аналогов в базе для лота {lot_uuid}")
                
                # Проверяем первые несколько аналогов
                for i, analog in enumerate(analogs[:3]):
                    price_per_sqm = analog.price / analog.area if analog.area > 0 else 0
                    logger.info(f"   Аналог {i+1}: {analog.address[:50]}, "
                            f"{analog.area} м², {analog.price:,.0f} ₽, "
                            f"{price_per_sqm:,.0f} ₽/м², тип: {getattr(analog, 'type', 'unknown')}")
                
                return AnalogSearchService._sort_offers_by_relevance(analogs)
            else:
                logger.warning(f"❌ Аналоги в базе не найдены для лота {lot_uuid}")
                
                # ДОБАВЛЕНО: Fallback поиск через старую функцию
                logger.info("Пробуем альтернативный поиск...")
                from parser.google_sheets import find_analogs_in_sheets
                fallback_analogs = find_analogs_in_sheets(lot_uuid, radius_km)
                
                if fallback_analogs:
                    logger.info(f"✅ Найдено {len(fallback_analogs)} аналогов через fallback поиск")
                    return AnalogSearchService._sort_offers_by_relevance(fallback_analogs)
                else:
                    logger.warning("❌ Fallback поиск тоже не дал результатов")
                    return []
            
        except Exception as e:
            logger.error(f"❌ Ошибка поиска аналогов для лота UUID {lot_uuid}: {e}")
            import traceback
            logger.error(f"Трейсбек: {traceback.format_exc()}")
            return []

    @staticmethod
    def _sort_offers_by_relevance(offers: List[Offer]) -> List[Offer]:
        """Сортировка предложений по релевантности"""
        def relevance_score(offer: Offer) -> float:
            score = 0.0
            
            # Бонус за близость
            if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                distance_score = max(0, 50 - (offer.distance_to_lot * 10))
                score += distance_score
            
            # Бонус за тип предложения
            if hasattr(offer, 'type'):
                if offer.type == 'sale':
                    score += 30
                elif offer.type == 'rent':
                    score += 20
            
            # Бонус за разумную площадь
            if offer.area:
                if 50 <= offer.area <= 1000:
                    score += 20
                elif 20 <= offer.area <= 2000:
                    score += 10
            
            return score
        
        return sorted(offers, key=relevance_score, reverse=True)
    
    @staticmethod
    def filter_offers_by_criteria(offers: List[Offer], 
                                 min_area: Optional[float] = None,
                                 max_area: Optional[float] = None,
                                 offer_type: Optional[str] = None) -> List[Offer]:
        """
        Фильтрация предложений по дополнительным критериям
        
        Args:
            offers: Список предложений
            min_area: Минимальная площадь
            max_area: Максимальная площадь  
            offer_type: Тип предложения ('sale' или 'rent')
            
        Returns:
            Отфильтрованный список предложений
        """
        filtered = offers.copy()
        
        if min_area is not None:
            filtered = [o for o in filtered if o.area >= min_area]
        
        if max_area is not None:
            filtered = [o for o in filtered if o.area <= max_area]
        
        if offer_type is not None:
            filtered = [o for o in filtered if getattr(o, 'type', 'sale') == offer_type]
        
        return filtered
