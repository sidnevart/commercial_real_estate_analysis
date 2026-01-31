"""
Анализатор рынка недвижимости (Сценарий 1)

Предоставляет анализ рыночных показателей для заданного адреса:
- Медианная цена/ставка за м²
- Диапазон значений
- ГАП
- Количество аналогов
"""

import logging
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any
from statistics import median, mean
from enum import Enum

from core.models import Offer
from core.config import CONFIG

logger = logging.getLogger(__name__)


class Segment(Enum):
    """Сегменты недвижимости"""
    OFFICE = "Офис"
    RETAIL = "Стрит-ритейл"
    BUILDING = "ОСЗ / здание"
    WAREHOUSE = "Склад"
    INDUSTRIAL = "Производство"
    LAND = "Земля"
    OTHER = "Другое"
    
    @classmethod
    def from_string(cls, value: str) -> "Segment":
        """Получить сегмент по строковому значению"""
        value_lower = value.lower().strip()
        mapping = {
            'офис': cls.OFFICE,
            'office': cls.OFFICE,
            'стрит-ритейл': cls.RETAIL,
            'ритейл': cls.RETAIL,
            'retail': cls.RETAIL,
            'торговля': cls.RETAIL,
            'осз': cls.BUILDING,
            'здание': cls.BUILDING,
            'building': cls.BUILDING,
            'склад': cls.WAREHOUSE,
            'warehouse': cls.WAREHOUSE,
            'производство': cls.INDUSTRIAL,
            'industrial': cls.INDUSTRIAL,
            'земля': cls.LAND,
            'land': cls.LAND,
            'другое': cls.OTHER,
            'other': cls.OTHER,
        }
        return mapping.get(value_lower, cls.OTHER)


class DealType(Enum):
    """Тип сделки"""
    RENT = "Аренда"
    SALE = "Покупка"
    
    @classmethod
    def from_string(cls, value: str) -> "DealType":
        value_lower = value.lower().strip()
        if value_lower in ('аренда', 'rent', 'арендовать'):
            return cls.RENT
        return cls.SALE


@dataclass
class MarketAnalysisInput:
    """Входные данные для анализа рынка"""
    address: str
    normalized_address: str
    latitude: float
    longitude: float
    segment: Segment
    area: float  # м²
    deal_type: DealType
    district: str = ""
    radius_km: float = 5.0  # Радиус поиска аналогов


@dataclass
class MarketAnalysisResult:
    """Результат анализа рынка"""
    success: bool
    
    # Входные данные
    address: str = ""
    segment: str = ""
    area: float = 0.0
    deal_type: str = ""
    
    # Рыночные показатели
    median_price_per_sqm: float = 0.0  # Медианная цена/ставка за м²
    min_price_per_sqm: float = 0.0     # Минимальная цена за м²
    max_price_per_sqm: float = 0.0     # Максимальная цена за м²
    avg_price_per_sqm: float = 0.0     # Средняя цена за м²
    
    # Оценка объекта
    estimated_value: float = 0.0       # Оценочная стоимость/ставка для объекта
    gap_yearly: float = 0.0            # ГАП годовой (только для аренды)
    gap_monthly: float = 0.0           # ГАП месячный
    
    # Аналоги
    analogs_count: int = 0
    analogs: List[Offer] = field(default_factory=list)
    all_analogs: List[Offer] = field(default_factory=list)  # Все аналоги (sale + rent) для расчёта доходности
    
    # Ошибка
    error_message: str = ""
    
    # Комментарий
    market_comment: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'success': self.success,
            'address': self.address,
            'segment': self.segment,
            'area': self.area,
            'deal_type': self.deal_type,
            'median_price_per_sqm': self.median_price_per_sqm,
            'min_price_per_sqm': self.min_price_per_sqm,
            'max_price_per_sqm': self.max_price_per_sqm,
            'estimated_value': self.estimated_value,
            'gap_yearly': self.gap_yearly,
            'gap_monthly': self.gap_monthly,
            'analogs_count': self.analogs_count,
        }


class MarketAnalyzer:
    """Анализатор рынка недвижимости"""
    
    def __init__(self):
        self.default_radius_km = CONFIG.get('area_search_radius', 5)
    
    async def analyze(self, input_data: MarketAnalysisInput) -> MarketAnalysisResult:
        """
        Провести анализ рынка
        
        Args:
            input_data: Входные данные с адресом, сегментом, площадью и типом сделки
            
        Returns:
            MarketAnalysisResult с рыночными показателями
        """
        logger.info(f"🔍 Анализ рынка: {input_data.normalized_address}, "
                   f"{input_data.segment.value}, {input_data.area} м², "
                   f"{input_data.deal_type.value}")
        
        try:
            # 1. Поиск аналогов
            analogs = await self._find_analogs(input_data)
            
            if not analogs:
                return MarketAnalysisResult(
                    success=False,
                    address=input_data.normalized_address,
                    segment=input_data.segment.value,
                    area=input_data.area,
                    deal_type=input_data.deal_type.value,
                    error_message="Не найдено аналогов в заданной зоне"
                )
            
            # 2. Фильтрация по типу сделки
            if input_data.deal_type == DealType.RENT:
                filtered_analogs = [a for a in analogs if getattr(a, 'type', 'sale') == 'rent']
            else:
                filtered_analogs = [a for a in analogs if getattr(a, 'type', 'sale') == 'sale']
            
            if not filtered_analogs:
                # Используем все аналоги если по типу ничего нет
                filtered_analogs = analogs
                logger.warning(f"Нет аналогов типа {input_data.deal_type.value}, используем все")
            
            # 3. Расчёт показателей
            result = self._calculate_metrics(input_data, filtered_analogs)
            
            # Сохраняем ВСЕ аналоги (для расчёта доходности нужны и sale, и rent)
            result.all_analogs = analogs
            
            # 4. Генерация комментария
            result.market_comment = self._generate_comment(input_data, result)
            
            logger.info(f"✅ Анализ завершён: {result.analogs_count} аналогов, "
                       f"медиана {result.median_price_per_sqm:,.0f} ₽/м²")
            
            return result
            
        except Exception as e:
            logger.error(f"❌ Ошибка анализа рынка: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return MarketAnalysisResult(
                success=False,
                address=input_data.normalized_address,
                error_message=f"Ошибка анализа: {str(e)}"
            )
    
    async def _find_analogs(self, input_data: MarketAnalysisInput) -> List[Offer]:
        """Поиск аналогов для заданных параметров"""
        try:
            # Используем существующий сервис поиска аналогов
            from bot.analog_search import AnalogSearchService
            
            # Поиск по адресу
            analogs = await AnalogSearchService.find_analogs_for_address(
                input_data.normalized_address,
                radius_km=input_data.radius_km
            )
            
            # Дополнительная фильтрация по площади (±50%)
            min_area = input_data.area * 0.5
            max_area = input_data.area * 1.5
            
            filtered = [
                a for a in analogs 
                if min_area <= a.area <= max_area
            ]
            
            # Если после фильтрации мало аналогов, возвращаем все
            if len(filtered) < 3 and len(analogs) >= 3:
                logger.info(f"Мало аналогов после фильтрации по площади ({len(filtered)}), "
                           f"используем все {len(analogs)}")
                return analogs
            
            return filtered if filtered else analogs
            
        except Exception as e:
            logger.error(f"Ошибка поиска аналогов: {e}")
            return []
    
    def _calculate_metrics(
        self, 
        input_data: MarketAnalysisInput, 
        analogs: List[Offer]
    ) -> MarketAnalysisResult:
        """Расчёт рыночных метрик"""
        
        # Цены за м²
        prices_per_sqm = []
        for analog in analogs:
            if analog.area > 0:
                # Для аренды - годовая ставка за м²
                if input_data.deal_type == DealType.RENT:
                    # Предполагаем что цена в Offer - месячная
                    yearly_price = analog.price * 12 if analog.price < 100000 else analog.price
                    price_per_sqm = yearly_price / analog.area
                else:
                    price_per_sqm = analog.price / analog.area
                
                if price_per_sqm > 0:
                    prices_per_sqm.append(price_per_sqm)
        
        if not prices_per_sqm:
            return MarketAnalysisResult(
                success=False,
                address=input_data.normalized_address,
                segment=input_data.segment.value,
                area=input_data.area,
                deal_type=input_data.deal_type.value,
                error_message="Недостаточно данных для расчёта"
            )
        
        # Статистика
        median_price = median(prices_per_sqm)
        avg_price = mean(prices_per_sqm)
        min_price = min(prices_per_sqm)
        max_price = max(prices_per_sqm)
        
        # Оценка объекта
        estimated_value = median_price * input_data.area
        
        # ГАП (для аренды)
        gap_yearly = 0.0
        gap_monthly = 0.0
        if input_data.deal_type == DealType.RENT:
            gap_yearly = estimated_value
            gap_monthly = gap_yearly / 12
        
        return MarketAnalysisResult(
            success=True,
            address=input_data.normalized_address,
            segment=input_data.segment.value,
            area=input_data.area,
            deal_type=input_data.deal_type.value,
            median_price_per_sqm=median_price,
            avg_price_per_sqm=avg_price,
            min_price_per_sqm=min_price,
            max_price_per_sqm=max_price,
            estimated_value=estimated_value,
            gap_yearly=gap_yearly,
            gap_monthly=gap_monthly,
            analogs_count=len(analogs),
            analogs=analogs[:10],  # Топ-10 аналогов
        )
    
    def _generate_comment(
        self, 
        input_data: MarketAnalysisInput, 
        result: MarketAnalysisResult
    ) -> str:
        """Генерация текстового комментария о рынке"""
        
        segment_name = input_data.segment.value.lower()
        deal_name = "аренды" if input_data.deal_type == DealType.RENT else "продажи"
        
        # Анализ разброса цен
        if result.max_price_per_sqm > 0 and result.min_price_per_sqm > 0:
            spread = (result.max_price_per_sqm - result.min_price_per_sqm) / result.median_price_per_sqm * 100
        else:
            spread = 0
        
        if spread > 50:
            spread_comment = "Рынок неоднородный, большой разброс цен."
        elif spread > 25:
            spread_comment = "Умеренный разброс цен на рынке."
        else:
            spread_comment = "Цены на рынке относительно стабильные."
        
        # Количество аналогов
        if result.analogs_count >= 10:
            analogs_comment = "Достаточно данных для точной оценки."
        elif result.analogs_count >= 5:
            analogs_comment = "Средняя выборка, оценка приблизительная."
        else:
            analogs_comment = "Мало аналогов, оценка ориентировочная."
        
        return f"{spread_comment} {analogs_comment}"


# Глобальный экземпляр
market_analyzer = MarketAnalyzer()


async def analyze_market(input_data: MarketAnalysisInput) -> MarketAnalysisResult:
    """Shortcut для анализа рынка"""
    return await market_analyzer.analyze(input_data)
