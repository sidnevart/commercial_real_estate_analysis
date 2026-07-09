"""
Оценщик лотов (Сценарий 2)

Оценивает конкретный лот по KPI и выдаёт вердикт "выгодно / невыгодно".
"""

import logging
from dataclasses import dataclass, field
from typing import List, Optional, Dict, Any
from statistics import median, mean
from enum import Enum

from core.models import Offer
from core.config import CONFIG
from core.market_analyzer import Segment, DealType, MarketAnalyzer, MarketAnalysisInput

logger = logging.getLogger(__name__)


@dataclass
class KPIThresholds:
    """Пороговые значения KPI"""
    min_yield_percent: float = 10.0        # Минимальная доходность (%)
    min_capitalization_percent: float = 10.0  # Минимальная капитализация (%)
    max_payback_years: float = 15.0        # Максимальный срок окупаемости (лет)
    max_market_deviation_percent: float = 0.0  # Макс. отклонение от рынка (%)
    
    @classmethod
    def from_config(cls) -> "KPIThresholds":
        """Загрузка порогов из конфигурации"""
        return cls(
            min_yield_percent=CONFIG.get('market_yield_threshold', 10.0),
            min_capitalization_percent=CONFIG.get('min_capitalization_percent', 10.0),
            max_payback_years=CONFIG.get('max_payback_years', 15.0),
            max_market_deviation_percent=CONFIG.get('advantage_price_threshold', -30.0),
        )
    
    def to_dict(self) -> Dict[str, float]:
        return {
            'min_yield_percent': self.min_yield_percent,
            'min_capitalization_percent': self.min_capitalization_percent,
            'max_payback_years': self.max_payback_years,
            'max_market_deviation_percent': self.max_market_deviation_percent,
        }


@dataclass
class LotEvaluationInput:
    """Входные данные для оценки лота"""
    address: str
    normalized_address: str
    latitude: float
    longitude: float
    segment: Segment
    area: float           # м²
    price: float          # Цена объекта (₽)
    deal_type: DealType
    district: str = ""
    city: str = ""           # Город из геокодера (для live-поиска аналогов)
    radius_km: float = 5.0
    
    # Кастомные параметры сравнения (опционально)
    custom_min_area: Optional[float] = None
    custom_max_area: Optional[float] = None
    custom_radius_km: Optional[float] = None
    
    # Пользовательские KPI (опционально)
    kpi_thresholds: Optional[KPIThresholds] = None

    # Режим поиска аналогов: "both" | "list_only" | "map_only" | "" (использует config)
    search_mode: str = ""
    
    @property
    def price_per_sqm(self) -> float:
        return self.price / self.area if self.area > 0 else 0

    @property
    def comparison_price_per_sqm(self) -> float:
        """
        Нормализованная ставка для сравнения с рыночными аналогами.

        Для покупки это обычная цена в ₽/м².
        Для аренды пользователь вводит ₽/мес за весь объект, а рынок в
        MarketAnalyzer считается в ₽/м²/год, поэтому переводим в годовую ставку.
        """
        if self.area <= 0:
            return 0.0
        if self.deal_type == DealType.RENT:
            return (self.price * 12.0) / self.area
        return self.price / self.area


class Verdict(Enum):
    """Вердикт оценки"""
    PROFITABLE = "ВЫГОДНО"
    NOT_PROFITABLE = "НЕ ВЫГОДНО"
    NEEDS_REVIEW = "ТРЕБУЕТ АНАЛИЗА"


@dataclass
class LotEvaluationResult:
    """Результат оценки лота"""
    success: bool
    verdict: Verdict = Verdict.NEEDS_REVIEW
    
    # Входные данные
    address: str = ""
    segment: str = ""
    area: float = 0.0
    price: float = 0.0
    deal_type: str = ""
    price_per_sqm: float = 0.0
    
    # Рыночные показатели
    market_price_per_sqm: float = 0.0
    market_deviation_percent: float = 0.0  # Отклонение от рынка
    
    # Инвестиционные показатели
    gap_yearly: float = 0.0          # ГАП годовой
    annual_yield_percent: float = 0.0  # Доходность
    payback_years: float = 0.0       # Срок окупаемости
    capitalization_rub: float = 0.0  # Капитализация (₽)
    capitalization_percent: float = 0.0  # Капитализация (%)
    
    # Цена отсечения
    cutoff_price: float = 0.0  # Макс. цена при которой лот проходит по KPI
    savings_potential: float = 0.0  # Потенциальная экономия
    
    # Детали проверки KPI
    kpi_checks: List[Dict[str, Any]] = field(default_factory=list)
    
    # Аналоги
    analogs_count: int = 0
    analogs: List[Offer] = field(default_factory=list)
    # Полный пул аналогов sale+rent (как в MarketAnalysisResult.all_analogs).
    # Нужен для записи on-demand результатов в Google Sheets (см. bot/sheets_persist.py),
    # т.к. analogs — это только отфильтрованный по deal_type набор.
    all_analogs: List[Offer] = field(default_factory=list)
    valid_rent_analogs_count: int = 0
    has_valid_rent_support: bool = False
    
    # Комментарий
    explanation: str = ""
    ai_opinion: str = ""
    
    # Ошибка
    error_message: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'success': self.success,
            'verdict': self.verdict.value,
            'address': self.address,
            'segment': self.segment,
            'area': self.area,
            'price': self.price,
            'deal_type': self.deal_type,
            'price_per_sqm': self.price_per_sqm,
            'market_price_per_sqm': self.market_price_per_sqm,
            'market_deviation_percent': self.market_deviation_percent,
            'gap_yearly': self.gap_yearly,
            'annual_yield_percent': self.annual_yield_percent,
            'payback_years': self.payback_years,
            'capitalization_rub': self.capitalization_rub,
            'capitalization_percent': self.capitalization_percent,
            'cutoff_price': self.cutoff_price,
            'analogs_count': self.analogs_count,
            'valid_rent_analogs_count': self.valid_rent_analogs_count,
            'has_valid_rent_support': self.has_valid_rent_support,
        }
    
    def generate_calculation_breakdown(self, kpi: 'KPIThresholds' = None) -> str:
        """
        Генерирует детальную разбивку расчётов с формулами.
        Показывает пользователю откуда взялись все числа.
        """
        import html
        
        if kpi is None:
            kpi = KPIThresholds.from_config()
        
        # Экранируем адрес для HTML
        safe_address = html.escape(self.address)
        
        total_price_label = "Аренда в месяц" if self.deal_type == "Аренда" else "Цена объекта"
        total_price_unit = "₽/мес" if self.deal_type == "Аренда" else "₽"
        price_per_sqm_unit = "₽/м²/мес" if self.deal_type == "Аренда" else "₽/м²"

        lines = [
            "📊 <b>ДЕТАЛЬНЫЙ РАСЧЁТ</b>",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "",
            "1️⃣ <b>ВХОДНЫЕ ДАННЫЕ</b>",
            f"• {total_price_label}: {self.price:,.0f} {total_price_unit}",
            f"• Площадь: {self.area:,.0f} м²",
            f"• Адрес: {safe_address}",
            f"• Сегмент: {self.segment}",
            f"• Тип сделки: {self.deal_type}",
            "",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "",
            "2️⃣ <b>РАСЧЁТ ЦЕНЫ ЗА М²</b>",
            f"  Цена ÷ Площадь = {self.price:,.0f} ÷ {self.area:,.0f}",
            f"  <b>= {self.price_per_sqm:,.0f} {price_per_sqm_unit}</b>",
            "",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "",
            "3️⃣ <b>СРАВНЕНИЕ С РЫНКОМ</b>",
            f"• Найдено аналогов: {self.analogs_count}",
            f"• Средняя цена аналогов: {self.market_price_per_sqm:,.0f} {price_per_sqm_unit}",
            f"• Ваша цена: {self.price_per_sqm:,.0f} {price_per_sqm_unit}",
            "",
            "  Отклонение = (Ваша − Рынок) ÷ Рынок × 100%",
            f"  = ({self.price_per_sqm:,.0f} − {self.market_price_per_sqm:,.0f}) ÷ {self.market_price_per_sqm:,.0f} × 100%",
            f"  <b>= {self.market_deviation_percent:+.1f}%</b>",
        ]
        
        # Интерпретация отклонения
        if self.market_deviation_percent < -10:
            lines.append(f"✅ Ниже рынка более чем на 10% — хорошо!")
        elif self.market_deviation_percent < 0:
            lines.append(f"⚠️ Немного ниже рынка")
        else:
            lines.append(f"❌ Выше рынка — дорого")

        if self.deal_type == "Аренда" and self.gap_yearly > 0:
            lines.extend([
                "",
                "━━━━━━━━━━━━━━━━━━━━━━",
                "",
                "4️⃣ <b>РЫНОЧНАЯ АРЕНДА ЗА ОБЪЕКТ</b>",
                f"• Рыночная ставка за объект: {(self.gap_yearly / 12.0):,.0f} ₽/мес",
                f"• Рыночная ставка в год: {self.gap_yearly:,.0f} ₽/год",
            ])

        # Раздел доходности (для покупки)
        if self.deal_type == "Покупка":
            # Расчёт рыночной аренды за м²
            rent_per_sqm = (self.gap_yearly / 12 / self.area) if self.area > 0 and self.gap_yearly > 0 else 0
            monthly_rent = self.gap_yearly / 12 if self.gap_yearly > 0 else 0
            
            lines.extend([
                "",
                "━━━━━━━━━━━━━━━━━━━━━━",
                "",
                "4️⃣ <b>РАСЧЁТ ДОХОДНОСТИ</b>",
                f"• Рыночная аренда в сегменте: ~{rent_per_sqm:,.0f} ₽/м²/мес",
                "",
                "  Годовой доход = Аренда × Площадь × 12",
                f"  = {rent_per_sqm:,.0f} × {self.area:,.0f} × 12",
                f"  <b>= {self.gap_yearly:,.0f} ₽/год</b>",
                "",
                "  Доходность = Годовой доход ÷ Цена × 100%",
                f"  = {self.gap_yearly:,.0f} ÷ {self.price:,.0f} × 100%",
                f"  <b>= {self.annual_yield_percent:.1f}%</b>",
            ])
            
            # Интерпретация доходности
            if self.annual_yield_percent >= kpi.min_yield_percent:
                lines.append(f"✅ Выше порога {kpi.min_yield_percent}% — хорошо!")
            else:
                lines.append(f"❌ Ниже порога {kpi.min_yield_percent}%")
            
            # Срок окупаемости
            if self.payback_years > 0:
                lines.extend([
                    "",
                    "━━━━━━━━━━━━━━━━━━━━━━",
                    "",
                    "5️⃣ <b>СРОК ОКУПАЕМОСТИ</b>",
                    "",
                    "  Окупаемость = Цена ÷ Годовой доход",
                    f"  = {self.price:,.0f} ÷ {self.gap_yearly:,.0f}",
                    f"  <b>= {self.payback_years:.1f} лет</b>",
                ])
                
                if self.payback_years <= 10:
                    lines.append(f"✅ Отличный срок окупаемости!")
                elif self.payback_years <= 15:
                    lines.append(f"⚠️ Приемлемый срок")
                else:
                    lines.append(f"❌ Слишком долгая окупаемость")
            
            # Капитализация
            lines.extend([
                "",
                "━━━━━━━━━━━━━━━━━━━━━━",
                "",
                "6️⃣ <b>КАПИТАЛИЗАЦИЯ</b>",
                "",
                "  Капитализация = (Рынок − Ваша) × Площадь",
                f"  = ({self.market_price_per_sqm:,.0f} − {self.price_per_sqm:,.0f}) × {self.area:,.0f}",
                f"  <b>= {self.capitalization_rub:,.0f} ₽</b>",
                "",
                "  Капитализация % = Капитализация ÷ Цена × 100%",
                f"  = {self.capitalization_rub:,.0f} ÷ {self.price:,.0f} × 100%",
                f"  <b>= {self.capitalization_percent:.1f}%</b>",
            ])
            
            if self.capitalization_rub > 0:
                lines.append(f"✅ Положительная капитализация!")
            else:
                lines.append(f"❌ Отрицательная капитализация")
        
        # Пороговые значения
        lines.extend([
            "",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "",
            "7️⃣ <b>ПОРОГОВЫЕ ЗНАЧЕНИЯ KPI</b>",
            "",
            f"• Мин. доходность: {kpi.min_yield_percent}%",
            f"• Мин. капитализация: {kpi.min_capitalization_percent}%",
            "",
        ])
        
        # Итоговая проверка
        checks = []
        
        # Проверка 1: отклонение от рынка
        if self.market_deviation_percent < 0:
            checks.append(f"✅ Отклонение {self.market_deviation_percent:+.1f}% → НИЖЕ РЫНКА")
        else:
            checks.append(f"❌ Отклонение {self.market_deviation_percent:+.1f}% → ВЫШЕ РЫНКА")
        
        if self.deal_type == "Покупка":
            # Проверка 2: доходность
            if self.annual_yield_percent >= kpi.min_yield_percent:
                checks.append(f"✅ Доходность {self.annual_yield_percent:.1f}% (порог {kpi.min_yield_percent}%)")
            else:
                checks.append(f"❌ Доходность {self.annual_yield_percent:.1f}% ниже порога {kpi.min_yield_percent}%")
            
            # Проверка 3: капитализация
            if self.capitalization_percent >= kpi.min_capitalization_percent:
                checks.append(f"✅ Капитализация {self.capitalization_percent:.1f}% (порог {kpi.min_capitalization_percent}%)")
            else:
                checks.append(f"❌ Капитализация {self.capitalization_percent:.1f}% ниже порога {kpi.min_capitalization_percent}%")
        
        lines.append("<b>Проверка KPI:</b>")
        lines.extend(checks)
        
        # Вердикт
        verdict_text = {
            Verdict.PROFITABLE: "✅ ВЫГОДНО",
            Verdict.NEEDS_REVIEW: "⚠️ ТРЕБУЕТ АНАЛИЗА",
            Verdict.NOT_PROFITABLE: "❌ НЕ ВЫГОДНО"
        }
        
        lines.extend([
            "",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "",
            f"📌 <b>ИТОГ: {verdict_text.get(self.verdict, '❓')}</b>",
        ])
        
        return "\n".join(lines)


class LotEvaluator:
    """Оценщик лотов по KPI"""
    
    def __init__(self):
        self.market_analyzer = MarketAnalyzer()
        self.default_kpi = KPIThresholds.from_config()

    @staticmethod
    def _is_valid_rent_offer(offer: Offer) -> bool:
        area = float(getattr(offer, "area", 0.0) or 0.0)
        price = float(getattr(offer, "price", 0.0) or 0.0)
        if area <= 0:
            return False
        if price >= 1_000:
            return True

        price_per_sqm = float(getattr(offer, "price_per_sqm", 0.0) or 0.0)
        if price_per_sqm > 15_000:
            price_per_sqm /= 12.0
        return price_per_sqm >= 50.0

    @staticmethod
    def _yearly_rent_per_sqm(offer: Offer) -> float:
        area = float(getattr(offer, "area", 0.0) or 0.0)
        if area <= 0:
            return 0.0

        price = float(getattr(offer, "price", 0.0) or 0.0)
        if price >= 1_000:
            return price * 12.0 / area

        price_per_sqm = float(getattr(offer, "price_per_sqm", 0.0) or 0.0)
        if price_per_sqm > 15_000:
            return price_per_sqm
        return price_per_sqm * 12.0
    
    async def evaluate(self, input_data: LotEvaluationInput, search_trace=None) -> LotEvaluationResult:
        """
        Оценить лот по KPI
        
        Args:
            input_data: Данные лота для оценки
            
        Returns:
            LotEvaluationResult с вердиктом и показателями
        """
        # Сбрасываем счётчик геокодирований на новый запрос
        try:
            from parser.google_sheets import reset_geocode_counter
            reset_geocode_counter()
        except Exception:
            pass
        
        logger.info(f"🎯 Оценка лота: {input_data.normalized_address}, "
                   f"{input_data.segment.value}, {input_data.area} м², "
                   f"{input_data.price:,.0f} ₽")
        
        try:
            # 1. Получаем рыночные данные
            market_input = MarketAnalysisInput(
                address=input_data.address,
                normalized_address=input_data.normalized_address,
                latitude=input_data.latitude,
                longitude=input_data.longitude,
                segment=input_data.segment,
                area=input_data.area,
                deal_type=input_data.deal_type,
                district=input_data.district,
                city=input_data.city,
                radius_km=input_data.custom_radius_km or input_data.radius_km,
                # Всегда собираем оба типа — rent нужен для расчёта yield даже при sale.
                required_offer_types=("sale", "rent"),
                search_mode=input_data.search_mode or "",
            )
            
            market_result = await self.market_analyzer.analyze(market_input, search_trace=search_trace)
            
            if not market_result.success:
                return LotEvaluationResult(
                    success=False,
                    address=input_data.normalized_address,
                    segment=input_data.segment.value,
                    area=input_data.area,
                    price=input_data.price,
                    deal_type=input_data.deal_type.value,
                    error_message=market_result.error_message or "Не удалось получить рыночные данные"
                )
            
            # 2. Расчёт показателей лота
            result = self._calculate_lot_metrics(input_data, market_result)
            
            # 3. Проверка KPI и вынесение вердикта
            kpi = input_data.kpi_thresholds or self.default_kpi
            result = self._evaluate_kpi(result, kpi)
            
            # 4. Расчёт цены отсечения
            result = self._calculate_cutoff_price(result, kpi)
            
            # 5. Генерация объяснения
            result.explanation = self._generate_explanation(result, kpi)
            
            # 6. Мнение ИИ (опционально)
            result.ai_opinion = await self._generate_ai_opinion(input_data, result)
            
            logger.info(f"✅ Оценка завершена: {result.verdict.value}, "
                       f"доходность {result.annual_yield_percent:.1f}%")
            
            return result
            
        except Exception as e:
            logger.error(f"❌ Ошибка оценки лота: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return LotEvaluationResult(
                success=False,
                address=input_data.normalized_address,
                error_message=f"Ошибка оценки: {str(e)}"
            )
    
    def _calculate_lot_metrics(
        self, 
        input_data: LotEvaluationInput,
        market_result
    ) -> LotEvaluationResult:
        """Расчёт показателей лота"""
        
        if input_data.deal_type == DealType.RENT:
            # Пользователь для аренды вводит общую ставку в месяц за весь объект.
            # Для UI и результата держим месячную ставку за м², а рынок из
            # MarketAnalyzer переводим из ₽/м²/год в ₽/м²/мес.
            price_per_sqm = input_data.price_per_sqm
            market_price = (market_result.median_price_per_sqm / 12.0) if market_result.median_price_per_sqm > 0 else 0.0
            market_value = market_price * input_data.area
            capitalization_rub = 0.0
            capitalization_percent = 0.0
        else:
            price_per_sqm = input_data.price_per_sqm
            market_price = market_result.median_price_per_sqm
            market_value = market_price * input_data.area
            capitalization_rub = market_value - input_data.price
            capitalization_percent = (capitalization_rub / input_data.price * 100) if input_data.price > 0 else 0

        # Отклонение от рынка
        if market_price > 0:
            market_deviation = ((price_per_sqm - market_price) / market_price) * 100
        else:
            market_deviation = 0
        
        # ГАП и доходность
        gap_yearly = 0.0
        annual_yield = 0.0
        payback_years = 0.0
        
        if input_data.deal_type == DealType.SALE:
            # Для покупки нужны данные по аренде для расчёта доходности
            # Используем all_analogs который содержит и sale, и rent
            all_analogs = getattr(market_result, 'all_analogs', market_result.analogs)
            rent_analogs = [a for a in all_analogs if getattr(a, 'type', '') == 'rent']
            valid_rent_analogs = [
                a for a in rent_analogs
                if self._is_valid_rent_offer(a)
            ]
            
            logger.info(f"📊 Расчёт доходности: всего {len(all_analogs)} аналогов, "
                       f"из них rent: {len(rent_analogs)}, валидных rent: {len(valid_rent_analogs)}")
            
            if valid_rent_analogs:
                rent_prices = [
                    self._yearly_rent_per_sqm(a)
                    for a in valid_rent_analogs
                    if a.area > 0
                ]
                rent_prices = [value for value in rent_prices if value > 0]
                if rent_prices:
                    median_rent_per_sqm = median(rent_prices)
                    gap_yearly = median_rent_per_sqm * input_data.area
            
            if gap_yearly == 0 and market_result.gap_yearly > 0:
                # Fallback на рыночный ГАП
                gap_yearly = market_result.gap_yearly
            
            if gap_yearly > 0 and input_data.price > 0:
                annual_yield = (gap_yearly / input_data.price) * 100
                payback_years = input_data.price / gap_yearly
        else:
            # Для аренды используем рыночную ставку за объект как справочный
            # ориентир: estimated_value уже в ₽/год.
            gap_yearly = market_result.estimated_value
        
        return LotEvaluationResult(
            success=True,
            address=input_data.normalized_address,
            segment=input_data.segment.value,
            area=input_data.area,
            price=input_data.price,
            deal_type=input_data.deal_type.value,
            price_per_sqm=price_per_sqm,
            market_price_per_sqm=market_price,
            market_deviation_percent=market_deviation,
            gap_yearly=gap_yearly,
            annual_yield_percent=annual_yield,
            payback_years=payback_years,
            capitalization_rub=capitalization_rub,
            capitalization_percent=capitalization_percent,
            analogs_count=market_result.analogs_count,
            analogs=market_result.analogs,
            all_analogs=getattr(market_result, "all_analogs", market_result.analogs),
            valid_rent_analogs_count=len(valid_rent_analogs) if input_data.deal_type == DealType.SALE else 0,
            has_valid_rent_support=bool(valid_rent_analogs) if input_data.deal_type == DealType.SALE else False,
        )
    
    def _evaluate_kpi(
        self, 
        result: LotEvaluationResult, 
        kpi: KPIThresholds
    ) -> LotEvaluationResult:
        """Проверка KPI и вынесение вердикта"""
        
        checks = []
        passed_count = 0
        total_checks = 0
        
        # 1. Проверка доходности (только для покупки)
        if result.deal_type == "Покупка":
            total_checks += 1
            rent_support_passed = result.has_valid_rent_support and result.gap_yearly > 0
            checks.append({
                'name': 'Арендная база',
                'value': result.valid_rent_analogs_count,
                'threshold': 1,
                'passed': rent_support_passed,
                'icon': '✅' if rent_support_passed else '❌',
                'description': (
                    f"{result.valid_rent_analogs_count} валидных rent-аналогов"
                    if rent_support_passed
                    else "нет валидных rent-аналогов или ГАП не рассчитан"
                )
            })
            if rent_support_passed:
                passed_count += 1

            total_checks += 1
            passed = result.annual_yield_percent >= kpi.min_yield_percent
            checks.append({
                'name': 'Доходность',
                'value': result.annual_yield_percent,
                'threshold': kpi.min_yield_percent,
                'passed': passed,
                'icon': '✅' if passed else '❌',
                'description': f"{result.annual_yield_percent:.1f}% {'≥' if passed else '˂'} {kpi.min_yield_percent}%"
            })
            if passed:
                passed_count += 1
        
        if result.deal_type == "Покупка":
            # 2. Проверка капитализации
            total_checks += 1
            passed = result.capitalization_percent >= kpi.min_capitalization_percent
            checks.append({
                'name': 'Капитализация',
                'value': result.capitalization_percent,
                'threshold': kpi.min_capitalization_percent,
                'passed': passed,
                'icon': '✅' if passed else '❌',
                'description': f"{result.capitalization_percent:.1f}% {'≥' if passed else '˂'} {kpi.min_capitalization_percent}%"
            })
            if passed:
                passed_count += 1

        # 3. Проверка отклонения от рынка.
        # Для аренды считаем сделку выгодной, если ставка не выше рынка.
        market_threshold = kpi.max_market_deviation_percent if result.deal_type == "Покупка" else 0.0
        total_checks += 1
        passed = result.market_deviation_percent <= market_threshold
        checks.append({
            'name': 'Цена vs рынок' if result.deal_type == "Покупка" else 'Ставка vs рынок',
            'value': result.market_deviation_percent,
            'threshold': market_threshold,
            'passed': passed,
            'icon': '✅' if passed else '❌',
            'description': f"{result.market_deviation_percent:+.1f}% {'≤' if passed else '˃'} {market_threshold}%"
        })
        if passed:
            passed_count += 1
        
        # 4. Проверка срока окупаемости (только для покупки)
        if result.deal_type == "Покупка" and result.payback_years > 0:
            total_checks += 1
            passed = result.payback_years <= kpi.max_payback_years
            checks.append({
                'name': 'Срок окупаемости',
                'value': result.payback_years,
                'threshold': kpi.max_payback_years,
                'passed': passed,
                'icon': '✅' if passed else '❌',
                'description': f"{result.payback_years:.1f} лет {'≤' if passed else '˃'} {kpi.max_payback_years} лет"
            })
            if passed:
                passed_count += 1
        
        result.kpi_checks = checks

        if result.deal_type == "Покупка":
            rent_support_ok = result.has_valid_rent_support and result.gap_yearly > 0
            yield_ok = result.annual_yield_percent >= kpi.min_yield_percent
            market_ok = result.market_deviation_percent <= kpi.max_market_deviation_percent
            payback_ok = (
                result.payback_years > 0
                and result.payback_years <= kpi.max_payback_years
            )

            if not rent_support_ok:
                result.verdict = (
                    Verdict.NEEDS_REVIEW if passed_count > 0 else Verdict.NOT_PROFITABLE
                )
                return result

            if not market_ok or not yield_ok or not payback_ok:
                result.verdict = Verdict.NOT_PROFITABLE
                return result
        else:
            result.verdict = Verdict.PROFITABLE if passed_count > 0 else Verdict.NOT_PROFITABLE
            return result

        # Вердикт: выгодно если прошло больше половины проверок
        if passed_count >= (total_checks + 1) // 2:  # Округление вверх
            result.verdict = Verdict.PROFITABLE
        elif passed_count > 0:
            result.verdict = Verdict.NEEDS_REVIEW
        else:
            result.verdict = Verdict.NOT_PROFITABLE

        return result
    
    def _calculate_cutoff_price(
        self, 
        result: LotEvaluationResult, 
        kpi: KPIThresholds
    ) -> LotEvaluationResult:
        """Расчёт цены отсечения - максимальной цены при которой лот проходит по KPI"""
        
        if result.deal_type != "Покупка" or result.gap_yearly <= 0:
            return result
        
        # Цена отсечения по доходности: price = gap_yearly / (yield / 100)
        if kpi.min_yield_percent > 0:
            cutoff_by_yield = result.gap_yearly / (kpi.min_yield_percent / 100)
        else:
            cutoff_by_yield = float('inf')
        
        # Цена отсечения по капитализации: market_value / (1 + cap% / 100)
        if kpi.min_capitalization_percent > 0:
            market_value = result.market_price_per_sqm * result.area
            cutoff_by_cap = market_value / (1 + kpi.min_capitalization_percent / 100)
        else:
            cutoff_by_cap = float('inf')
        
        # Берём минимум (самое строгое ограничение)
        result.cutoff_price = min(cutoff_by_yield, cutoff_by_cap)
        
        # Потенциальная экономия
        if result.cutoff_price > result.price:
            result.savings_potential = result.cutoff_price - result.price
        else:
            result.savings_potential = 0
        
        return result
    
    def _generate_explanation(
        self, 
        result: LotEvaluationResult, 
        kpi: KPIThresholds
    ) -> str:
        """Генерация текстового объяснения"""
        
        lines = []
        
        for check in result.kpi_checks:
            lines.append(f"{check['icon']} {check['name']}: {check['description']}")

        if result.verdict == Verdict.PROFITABLE:
            lines.append("\n💰 Объект проходит по основным KPI и рекомендован к покупке/аренде.")
        elif result.verdict == Verdict.NEEDS_REVIEW:
            if result.deal_type == "Покупка" and not result.has_valid_rent_support:
                lines.append("\n⚠️ Доходность не подтверждена валидными rent-аналогами. Требуется ручная проверка аренды.")
            else:
                lines.append("\n⚠️ Объект частично соответствует KPI. Требуется дополнительный анализ.")
        else:
            lines.append("\n❌ Объект не соответствует KPI. Не рекомендован.")
        
        return "\n".join(lines)
    
    async def _generate_ai_opinion(
        self, 
        input_data: LotEvaluationInput, 
        result: LotEvaluationResult
    ) -> str:
        """Генерация мнения ИИ через GPT"""
        
        from core.feature_flags import feature_flags
        
        logger.info(f"🤖 GPT: gpt_enabled={feature_flags.gpt_enabled}, test_mode={feature_flags.test_mode}")
        
        if not feature_flags.gpt_enabled:
            logger.info("GPT отключён через feature flag")
            return ""
        
        # В тестовом режиме возвращаем мок-ответ
        if feature_flags.test_mode:
            logger.info("🧪 Тестовый режим: используем мок GPT")
            return self._generate_mock_ai_opinion(result)
        
        try:
            from core.gpt_tunnel_client import chat
            
            if result.deal_type == "Аренда":
                prompt = f"""
Оцени адекватность аренды объекта коммерческой недвижимости:

Адрес: {result.address}
Сегмент: {result.segment}
Площадь: {result.area} м²
Ставка за объект: {result.price:,.0f} ₽/мес
Ставка за м²: {result.price_per_sqm:,.0f} ₽/м²/мес

Рыночные данные:
- Рыночная ставка за м²: {result.market_price_per_sqm:,.0f} ₽/м²/мес
- Отклонение от рынка: {result.market_deviation_percent:+.1f}%

Вердикт системы: {result.verdict.value}

Дай краткий (2-3 предложения) комментарий, насколько ставка аренды адекватна относительно рынка.
"""
            else:
                prompt = f"""
Оцени инвестиционную привлекательность объекта коммерческой недвижимости:

Адрес: {result.address}
Сегмент: {result.segment}
Площадь: {result.area} м²
Цена: {result.price:,.0f} ₽
Цена за м²: {result.price_per_sqm:,.0f} ₽

Рыночные данные:
- Рыночная цена за м²: {result.market_price_per_sqm:,.0f} ₽
- Отклонение от рынка: {result.market_deviation_percent:+.1f}%
- Доходность: {result.annual_yield_percent:.1f}%
- Капитализация: {result.capitalization_percent:.1f}%

Вердикт системы: {result.verdict.value}

Дай краткий (2-3 предложения) субъективный комментарий о привлекательности объекта.
Учитывай локацию, сегмент и рыночные показатели.
"""
            
            response = await chat(
                model="gpt-4o-mini",
                messages=[
                    {"role": "system", "content": "Ты эксперт по коммерческой недвижимости в России."},
                    {"role": "user", "content": prompt}
                ],
                max_tokens=200
            )
            
            return response.strip()
            
        except Exception as e:
            logger.warning(f"GPT opinion error: {e}")
            # При ошибке GPT используем мок
            return self._generate_mock_ai_opinion(result)
    
    def _generate_mock_ai_opinion(self, result: LotEvaluationResult) -> str:
        """Генерация мок-ответа ИИ для тестирования"""
        if result.verdict == Verdict.PROFITABLE:
            return (
                f"Объект на {result.address} выглядит привлекательно. "
                f"Цена ниже рынка на {abs(result.market_deviation_percent):.0f}%, "
                f"что создаёт потенциал для капитализации. "
                f"Рекомендую к рассмотрению."
            )
        elif result.verdict == Verdict.NEEDS_REVIEW:
            return (
                f"Объект требует дополнительного анализа. "
                f"Текущая цена близка к рыночной (отклонение {result.market_deviation_percent:+.1f}%). "
                f"Рекомендую проверить состояние объекта и юридическую чистоту."
            )
        else:
            return (
                f"Объект на {result.address} не выглядит привлекательным. "
                f"Цена выше рынка на {result.market_deviation_percent:.0f}%, "
                f"доходность {result.annual_yield_percent:.1f}% ниже целевой. "
                f"Рекомендую рассмотреть альтернативы."
            )


# Глобальный экземпляр
lot_evaluator = LotEvaluator()


async def evaluate_lot(input_data: LotEvaluationInput, search_trace=None) -> LotEvaluationResult:
    """Shortcut для оценки лота"""
    return await lot_evaluator.evaluate(input_data, search_trace=search_trace)
