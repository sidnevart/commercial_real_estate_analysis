"""
Анализатор рынка недвижимости (Сценарий 1)

Предоставляет анализ рыночных показателей для заданного адреса:
- Медианная цена/ставка за м²
- Диапазон значений
- ГАП
- Количество аналогов
"""

import logging
import math
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any, Tuple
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

    @property
    def key(self) -> str:
        mapping = {
            Segment.OFFICE: "office",
            Segment.RETAIL: "retail",
            Segment.BUILDING: "building",
            Segment.WAREHOUSE: "warehouse",
            Segment.INDUSTRIAL: "industrial",
            Segment.LAND: "land",
            Segment.OTHER: "other",
        }
        return mapping[self]

    @classmethod
    def from_key(cls, value: str) -> "Segment":
        mapping = {
            "office": cls.OFFICE,
            "retail": cls.RETAIL,
            "building": cls.BUILDING,
            "warehouse": cls.WAREHOUSE,
            "industrial": cls.INDUSTRIAL,
            "land": cls.LAND,
            "other": cls.OTHER,
        }
        return mapping.get((value or "").strip().lower(), cls.OTHER)
    
    @classmethod
    def from_string(cls, value: str) -> "Segment":
        """Получить сегмент по строковому значению"""
        value_lower = value.lower().strip()
        mapping = {
            'office': cls.OFFICE,
            'офис': cls.OFFICE,
            'стрит-ритейл': cls.RETAIL,
            'ритейл': cls.RETAIL,
            'retail': cls.RETAIL,
            'торговля': cls.RETAIL,
            'street retail': cls.RETAIL,
            'осз': cls.BUILDING,
            'осз / здание': cls.BUILDING,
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
    city: str = ""          # Город из геокодера (moscow, москва, etc.)
    radius_km: float = 5.0  # Радиус поиска аналогов
    required_offer_types: Tuple[str, ...] = ("sale", "rent")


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
    raw_analogs_count: int = 0
    outliers_filtered_count: int = 0
    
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

    def _analog_price_per_sqm(
        self,
        input_data: MarketAnalysisInput,
        analog: Offer,
    ) -> float:
        area = float(getattr(analog, "area", 0.0) or 0.0)
        price = float(getattr(analog, "price", 0.0) or 0.0)
        if area <= 0 or price <= 0:
            return 0.0

        if input_data.deal_type == DealType.RENT:
            return (price * 12.0) / area
        return price / area

    @staticmethod
    def _percentile(sorted_values: List[float], percentile_value: float) -> float:
        if not sorted_values:
            return 0.0
        if len(sorted_values) == 1:
            return sorted_values[0]

        position = (len(sorted_values) - 1) * percentile_value
        lower_index = math.floor(position)
        upper_index = math.ceil(position)

        if lower_index == upper_index:
            return sorted_values[lower_index]

        lower_value = sorted_values[lower_index]
        upper_value = sorted_values[upper_index]
        fraction = position - lower_index
        return lower_value + (upper_value - lower_value) * fraction

    def _filter_price_outliers(
        self,
        input_data: MarketAnalysisInput,
        analogs: List[Offer],
    ) -> tuple[List[Offer], int]:
        if not CONFIG.get("market_outlier_filter_enabled", True):
            return analogs, 0

        priced_analogs: List[tuple[Offer, float]] = []
        for analog in analogs:
            price_per_sqm = self._analog_price_per_sqm(input_data, analog)
            if price_per_sqm > 0:
                priced_analogs.append((analog, price_per_sqm))

        min_analogs = int(CONFIG.get("market_outlier_min_analogs", 5) or 5)
        if len(priced_analogs) < min_analogs:
            return analogs, 0

        values = sorted(price_per_sqm for _, price_per_sqm in priced_analogs)
        median_value = median(values)
        q1 = self._percentile(values, 0.25)
        q3 = self._percentile(values, 0.75)
        iqr = max(q3 - q1, 0.0)

        iqr_multiplier = float(CONFIG.get("market_outlier_iqr_multiplier", 1.5) or 1.5)
        low_ratio = float(CONFIG.get("market_outlier_low_ratio", 0.35) or 0.35)
        high_ratio = float(CONFIG.get("market_outlier_high_ratio", 2.5) or 2.5)
        min_keep = int(CONFIG.get("market_outlier_min_keep", 3) or 3)

        lower_iqr = q1 - iqr_multiplier * iqr
        upper_iqr = q3 + iqr_multiplier * iqr
        lower_ratio_bound = median_value * low_ratio
        upper_ratio_bound = median_value * high_ratio

        lower_bound = max(lower_iqr, lower_ratio_bound)
        upper_bound = min(upper_iqr, upper_ratio_bound)
        if lower_bound >= upper_bound:
            lower_bound = lower_ratio_bound
            upper_bound = upper_ratio_bound

        filtered_analogs = [
            analog for analog, price_per_sqm in priced_analogs
            if lower_bound <= price_per_sqm <= upper_bound
        ]

        filtered_out = len(priced_analogs) - len(filtered_analogs)
        if filtered_out <= 0:
            return analogs, 0

        if len(filtered_analogs) < min_keep:
            logger.info(
                "⚠️ Outlier filter discarded %s analogs, but only %s remain; using original set",
                filtered_out,
                len(filtered_analogs),
            )
            return analogs, 0

        logger.info(
            "🧹 Market outlier filter: kept=%s/%s, bounds=%.0f..%.0f ₽/м²",
            len(filtered_analogs),
            len(priced_analogs),
            lower_bound,
            upper_bound,
        )
        return filtered_analogs, filtered_out
    
    async def analyze(self, input_data: MarketAnalysisInput, search_trace=None) -> MarketAnalysisResult:
        """
        Провести анализ рынка
        
        Args:
            input_data: Входные данные с адресом, сегментом, площадью и типом сделки
            
        Returns:
            MarketAnalysisResult с рыночными показателями
        """
        # Сбрасываем счётчик геокодирований на новый запрос
        try:
            from parser.google_sheets import reset_geocode_counter
            reset_geocode_counter()
        except Exception:
            pass
        
        logger.info(f"🔍 Анализ рынка: {input_data.normalized_address}, "
                   f"{input_data.segment.value}, {input_data.area} м², "
                   f"{input_data.deal_type.value}")
        
        try:
            # 1. Поиск аналогов
            analogs = await self._find_analogs(input_data, search_trace=search_trace)
            
            if not analogs:
                if input_data.segment.key in {"other"}:
                    error_message = (
                        f"Для сегмента «{input_data.segment.value}» аналоговый поиск "
                        "ещё не настроен."
                    )
                else:
                    error_message = (
                        "Не найдено аналогов: поиск идёт по району/улице, "
                        "в пределах радиуса и с фильтром по площади."
                    )
                return MarketAnalysisResult(
                    success=False,
                    address=input_data.normalized_address,
                    segment=input_data.segment.value,
                    area=input_data.area,
                    deal_type=input_data.deal_type.value,
                    error_message=error_message,
                )
            
            # 2. Фильтрация по типу сделки
            if input_data.deal_type == DealType.RENT:
                filtered_analogs = [a for a in analogs if getattr(a, 'type', 'sale') == 'rent']
            else:
                filtered_analogs = [a for a in analogs if getattr(a, 'type', 'sale') == 'sale']
            
            if not filtered_analogs:
                logger.warning(
                    "Нет аналогов типа сделки %s после фильтрации, mixed-fallback отключён",
                    input_data.deal_type.value,
                )
                return MarketAnalysisResult(
                    success=False,
                    address=input_data.normalized_address,
                    segment=input_data.segment.value,
                    area=input_data.area,
                    deal_type=input_data.deal_type.value,
                    error_message=(
                        f"Не найдено аналогов типа сделки «{input_data.deal_type.value}». "
                        "Смешивать продажу и аренду в расчёте нельзя."
                    ),
                )
            
            # 3. Расчёт показателей
            _before_iqr = len(filtered_analogs)
            result = self._calculate_metrics(input_data, filtered_analogs)
            _after_iqr = result.analogs_count if result.success else len(filtered_analogs)
            if search_trace is not None and _before_iqr > 0:
                search_trace.add("iqr", "🧹", "IQR-фильтр цен",
                                 count_in=_before_iqr, count_out=_after_iqr)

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
    
    async def _find_analogs(self, input_data: MarketAnalysisInput, search_trace=None) -> List[Offer]:
        """Поиск аналогов: Tier-1 CSV → Tier-2 Live CIAN (если включён)"""
        try:
            from bot.analog_search import AnalogSearchService
            district, street, city = AnalogSearchService._resolve_search_location(
                input_data.address,
                district=input_data.district or "",
                street="",
                city=input_data.city or "",
            )

            lot_coords = (
                (input_data.longitude, input_data.latitude)
                if input_data.latitude and input_data.longitude
                else None
            )

            # Для CSV-поиска (Tier-1) используем оригинальный адрес и извлечённые район/улицу.
            # Для Live CIAN (Tier-2) нужен normalized_address — он содержит город, район, улицу
            # в формате Яндекса, из которого парсер CianParserV2 умеет извлекать район.
            search_address = input_data.normalized_address or input_data.address
            logger.info(f"🔍 Поиск аналогов: район='{district}', город='{city}', улица='{street}', адрес='{search_address[:60]}'")

            analogs = await AnalogSearchService.find_analogs_for_address(
                address=search_address,
                radius_km=input_data.radius_km,
                district=district,
                street=street,
                city=city,
                segment_key=input_data.segment.key,
                area=input_data.area,
                lot_coords=lot_coords,
                required_offer_types=input_data.required_offer_types,
                search_trace=search_trace,
            )

            min_ratio = float(CONFIG.get("analogs_area_min_ratio", 0.5))
            max_ratio = float(CONFIG.get("analogs_area_max_ratio", 1.5))
            hard_max_ratio = float(CONFIG.get("analogs_area_hard_max_ratio", 2.0))

            min_area = input_data.area * min_ratio
            max_area = input_data.area * max_ratio
            hard_min_area = input_data.area / hard_max_ratio if hard_max_ratio > 0 else 0
            hard_max_area = input_data.area * hard_max_ratio

            filtered = [a for a in analogs if min_area <= a.area <= max_area]
            if filtered:
                return filtered

            # Если строгий диапазон пуст, берём ближайшие по площади в "жёстком" коридоре.
            fallback = [a for a in analogs if hard_min_area <= a.area <= hard_max_area]
            if fallback:
                fallback.sort(key=lambda a: abs(a.area - input_data.area))
                limited = fallback[:3]
                lower_ratio = (1 / hard_max_ratio) if hard_max_ratio > 0 else 0.0
                logger.info(
                    "⚠️ Строгий фильтр площади пуст, используем %s ближайших аналогов "
                    "в коридоре %.2fx..%.2fx",
                    len(limited), lower_ratio, hard_max_ratio,
                )
                return limited

            logger.warning("⛔ После фильтрации по площади аналоги отсутствуют")
            return []

        except Exception as e:
            logger.error(f"Ошибка поиска аналогов: {e}")
            return []
    
    def _calculate_metrics(
        self, 
        input_data: MarketAnalysisInput, 
        analogs: List[Offer]
    ) -> MarketAnalysisResult:
        """Расчёт рыночных метрик"""
        raw_analogs_count = len(analogs)
        analogs, outliers_filtered_count = self._filter_price_outliers(input_data, analogs)

        # Цены за м²
        prices_per_sqm = []
        for analog in analogs:
            price_per_sqm = self._analog_price_per_sqm(input_data, analog)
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
            analogs=analogs,  # Все аналоги
            raw_analogs_count=raw_analogs_count,
            outliers_filtered_count=outliers_filtered_count,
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

        outlier_comment = ""
        if result.outliers_filtered_count > 0:
            outlier_comment = (
                f" Из расчёта исключено {result.outliers_filtered_count} "
                "ценовых выбросов."
            )

        return f"{spread_comment} {analogs_comment}{outlier_comment}"


# Глобальный экземпляр
market_analyzer = MarketAnalyzer()


async def analyze_market(input_data: MarketAnalysisInput, search_trace=None) -> MarketAnalysisResult:
    """Shortcut для анализа рынка"""
    return await market_analyzer.analyze(input_data, search_trace=search_trace)
