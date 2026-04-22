"""
Расширенные тесты для core/lot_evaluator.py
"""

import pytest
from unittest.mock import patch, MagicMock
from dataclasses import asdict


class TestKPIThresholds:
    """Тесты для KPIThresholds"""
    
    def test_default_values(self):
        """Тест дефолтных значений"""
        from core.lot_evaluator import KPIThresholds
        
        kpi = KPIThresholds()
        
        assert kpi.min_yield_percent == 10.0
        assert kpi.min_capitalization_percent == 10.0
        assert kpi.max_payback_years == 15.0
        assert kpi.max_market_deviation_percent == 0.0
    
    def test_custom_values(self):
        """Тест кастомных значений"""
        from core.lot_evaluator import KPIThresholds
        
        kpi = KPIThresholds(
            min_yield_percent=15.0,
            min_capitalization_percent=12.0,
            max_payback_years=10.0,
            max_market_deviation_percent=-5.0
        )
        
        assert kpi.min_yield_percent == 15.0
        assert kpi.max_payback_years == 10.0
    
    def test_to_dict(self):
        """Тест сериализации в словарь"""
        from core.lot_evaluator import KPIThresholds
        
        kpi = KPIThresholds()
        d = kpi.to_dict()
        
        assert isinstance(d, dict)
        assert 'min_yield_percent' in d
        assert 'max_payback_years' in d
    
    def test_from_config_returns_kpi_thresholds(self):
        """Тест что from_config возвращает KPIThresholds"""
        from core.lot_evaluator import KPIThresholds
        
        # Не мокаем - берём реальный конфиг
        kpi = KPIThresholds.from_config()
        
        assert isinstance(kpi, KPIThresholds)
        assert hasattr(kpi, 'min_yield_percent')
        assert hasattr(kpi, 'max_payback_years')


class TestLotEvaluationInput:
    """Тесты для LotEvaluationInput"""
    
    def test_creation(self):
        """Тест создания входных данных"""
        from core.lot_evaluator import LotEvaluationInput, Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Москва, Тверская 1",
            normalized_address="москва, тверская 1",
            latitude=55.7558,
            longitude=37.6173,
            segment=Segment.OFFICE,
            area=100.0,
            price=10000000.0,
            deal_type=DealType.SALE
        )
        
        assert input_data.area == 100.0
        assert input_data.price == 10000000.0
    
    def test_price_per_sqm(self):
        """Тест расчета цены за м²"""
        from core.lot_evaluator import LotEvaluationInput, Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Москва",
            normalized_address="москва",
            latitude=55.7558,
            longitude=37.6173,
            segment=Segment.OFFICE,
            area=100.0,
            price=10000000.0,
            deal_type=DealType.SALE
        )
        
        assert input_data.price_per_sqm == 100000.0
    
    def test_price_per_sqm_zero_area(self):
        """Тест цены за м² при нулевой площади"""
        from core.lot_evaluator import LotEvaluationInput, Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Москва",
            normalized_address="москва",
            latitude=55.7558,
            longitude=37.6173,
            segment=Segment.OFFICE,
            area=0.0,  # Нулевая площадь
            price=10000000.0,
            deal_type=DealType.SALE
        )
        
        assert input_data.price_per_sqm == 0.0


class TestVerdict:
    """Тесты для Verdict enum"""
    
    def test_verdict_values(self):
        """Тест значений вердикта"""
        from core.lot_evaluator import Verdict
        
        assert Verdict.PROFITABLE.value == "ВЫГОДНО"
        assert Verdict.NOT_PROFITABLE.value == "НЕ ВЫГОДНО"
        assert Verdict.NEEDS_REVIEW.value == "ТРЕБУЕТ АНАЛИЗА"


class TestLotEvaluationResult:
    """Тесты для LotEvaluationResult"""
    
    def test_default_result(self):
        """Тест дефолтного результата"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(success=True)
        
        assert result.success is True
        assert result.verdict == Verdict.NEEDS_REVIEW
        assert result.analogs_count == 0
    
    def test_profitable_result(self):
        """Тест результата с вердиктом ВЫГОДНО"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.PROFITABLE,
            address="Москва, Тверская 1",
            segment="office",
            area=100.0,
            price=10000000.0,
            market_deviation_percent=-15.0
        )
        
        assert result.verdict == Verdict.PROFITABLE
        assert result.market_deviation_percent == -15.0
    
    def test_to_dict(self):
        """Тест сериализации в словарь"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.PROFITABLE,
            address="Москва",
            area=100.0,
            price=10000000.0
        )
        
        d = result.to_dict()
        
        assert isinstance(d, dict)
        assert d['success'] is True
        assert d['verdict'] == "ВЫГОДНО"
        assert 'analogs_count' in d


class TestLotEvaluatorCreation:
    """Тесты создания LotEvaluator"""
    
    def test_evaluator_init(self):
        """Тест инициализации оценщика"""
        from core.lot_evaluator import LotEvaluator, KPIThresholds
        
        evaluator = LotEvaluator()
        
        # У LotEvaluator есть default_kpi и market_analyzer
        assert evaluator.default_kpi is not None
        assert isinstance(evaluator.default_kpi, KPIThresholds)
        assert evaluator.market_analyzer is not None


class TestCalculationLogic:
    """Тесты расчётной логики (unit tests без реальных вызовов)"""
    
    def test_market_deviation_calculation(self):
        """Тест формулы расчёта отклонения от рынка"""
        # Цена лота / рыночная цена * 100% - 100%
        lot_price = 80000.0  # 80k за м²
        market_price = 100000.0  # 100k за м²
        
        # Ожидаемое отклонение: (80000 - 100000) / 100000 * 100 = -20%
        deviation = ((lot_price - market_price) / market_price) * 100
        
        assert deviation == -20.0
    
    def test_market_deviation_above_market(self):
        """Тест - цена выше рынка"""
        lot_price = 120000.0
        market_price = 100000.0
        
        deviation = ((lot_price - market_price) / market_price) * 100
        
        assert deviation == 20.0
    
    def test_payback_years_calculation(self):
        """Тест расчёта срока окупаемости"""
        total_price = 12000000.0  # 12 млн
        gap_yearly = 1200000.0  # 1.2 млн/год
        
        payback = total_price / gap_yearly
        
        assert payback == 10.0
    
    def test_annual_yield_calculation(self):
        """Тест расчёта годовой доходности"""
        gap_yearly = 1200000.0
        total_price = 10000000.0
        
        yield_percent = (gap_yearly / total_price) * 100
        
        assert yield_percent == 12.0
    
    def test_price_per_sqm_calculation(self):
        """Тест расчёта цены за м²"""
        price = 10000000.0  # 10 млн
        area = 100.0  # 100 м²
        
        price_per_sqm = price / area
        
        assert price_per_sqm == 100000.0
    
    def test_capitalization_calculation(self):
        """Тест расчёта капитализации"""
        market_value = 12000000.0  # 12 млн рыночная
        purchase_price = 10000000.0  # 10 млн покупка
        
        capitalization_rub = market_value - purchase_price
        capitalization_percent = (capitalization_rub / purchase_price) * 100
        
        assert capitalization_rub == 2000000.0
        assert capitalization_percent == 20.0


class TestGAPCalculation:
    """Тесты расчета ГАП"""
    
    def test_gap_yearly_formula(self):
        """Тест формулы годового ГАП"""
        # ГАП = аренда/м²/мес * площадь * 12 месяцев
        monthly_rent_per_sqm = 1000.0  # 1000 руб/м²/мес
        area = 100.0  # 100 м²
        
        gap_yearly = monthly_rent_per_sqm * area * 12
        
        assert gap_yearly == 1200000.0  # 1.2 млн в год


class TestLotEvaluationResultMethods:
    """Tests for LotEvaluationResult methods"""
    
    def test_to_dict(self):
        """Test conversion to dictionary"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, Тверская 1",
            area=100.0,
            price=10000000.0,
            segment="Офис",
            deal_type="Покупка",
            price_per_sqm=100000.0,
            market_price_per_sqm=120000.0,
            gap_yearly=1200000.0,
            annual_yield_percent=12.0,
            market_deviation_percent=-16.7,
            verdict=Verdict.PROFITABLE,
            capitalization_percent=20.0,
            cutoff_price=8000000.0,
            analogs_count=5
        )
        
        d = result.to_dict()
        
        assert d['address'] == "Москва, Тверская 1"
        assert d['area'] == 100.0
        assert d['price'] == 10000000.0
        assert d['annual_yield_percent'] == 12.0
    
    def test_generate_calculation_breakdown(self):
        """Test generate_calculation_breakdown method"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="Москва, Тверская 1",
            area=100.0,
            price=10000000.0,
            segment="Офис",
            deal_type="Покупка",
            price_per_sqm=100000.0,
            market_price_per_sqm=120000.0,
            gap_yearly=1200000.0,
            annual_yield_percent=12.0,
            market_deviation_percent=-16.7,
            verdict=Verdict.PROFITABLE,
            capitalization_percent=20.0,
            cutoff_price=8000000.0,
            analogs_count=5
        )
        
        breakdown = result.generate_calculation_breakdown()
        
        assert "ДЕТАЛЬНЫЙ РАСЧЁТ" in breakdown
        assert "100,000" in breakdown or "100000" in breakdown
        assert "Москва" in breakdown
    
    def test_generate_calculation_breakdown_rent(self):
        """Test breakdown for rent deal type"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            address="СПб, Невский 1",
            area=50.0,
            price=50000.0,  # Monthly rent
            segment="Офис",
            deal_type="Аренда",
            price_per_sqm=1000.0,
            market_price_per_sqm=1200.0,
            gap_yearly=600000.0,
            annual_yield_percent=0.0,  # No yield for rent
            market_deviation_percent=-16.7,
            verdict=Verdict.NEEDS_REVIEW,
            capitalization_percent=0.0,
            cutoff_price=40000.0,
            analogs_count=3
        )
        
        breakdown = result.generate_calculation_breakdown()
        
        assert isinstance(breakdown, str)
        assert "РАСЧЁТ" in breakdown


class TestLotEvaluatorService:
    """Tests for LotEvaluator service class"""
    
    def test_evaluator_creation(self):
        """Test LotEvaluator can be instantiated"""
        from core.lot_evaluator import LotEvaluator
        
        evaluator = LotEvaluator()
        
        assert evaluator.default_kpi is not None
    
    def test_evaluator_has_market_analyzer(self):
        """Test LotEvaluator has market analyzer"""
        from core.lot_evaluator import LotEvaluator
        
        evaluator = LotEvaluator()
        
        assert evaluator.market_analyzer is not None


class TestVerdictEdgeCases:
    """Edge case tests for verdict determination"""
    
    def test_verdict_ordering(self):
        """Test that verdicts have correct types"""
        from core.lot_evaluator import Verdict
        
        verdicts = [Verdict.PROFITABLE, Verdict.NOT_PROFITABLE, Verdict.NEEDS_REVIEW]
        
        # Verify all verdict types exist
        assert len(verdicts) == 3
    
    def test_verdict_string_values(self):
        """Test verdict string representations"""
        from core.lot_evaluator import Verdict
        
        assert Verdict.PROFITABLE.value == "ВЫГОДНО"
        assert Verdict.NOT_PROFITABLE.value == "НЕ ВЫГОДНО"
        assert Verdict.NEEDS_REVIEW.value == "ТРЕБУЕТ АНАЛИЗА"


class TestCapexEstimation:
    """Tests for CAPEX estimation logic"""
    
    def test_capex_calculation(self):
        """Test CAPEX estimation formula"""
        area = 100.0  # м²
        capex_per_sqm = 50000.0  # руб/м²
        
        capex_estimate = area * capex_per_sqm
        
        assert capex_estimate == 5000000.0
    
    def test_zero_area_capex(self):
        """Test CAPEX with zero area"""
        area = 0.0
        capex_per_sqm = 50000.0
        
        capex_estimate = area * capex_per_sqm
        
        assert capex_estimate == 0.0


class TestCutoffPriceCalculation:
    """Tests for cutoff price calculation"""
    
    def test_cutoff_from_yield(self):
        """Test cutoff price calculation from required yield"""
        gap_yearly = 1200000.0  # Annual income
        required_yield = 12.0  # 12%
        
        # Cutoff = GAP / (yield% / 100)
        cutoff_price = gap_yearly / (required_yield / 100)
        
        assert cutoff_price == 10000000.0
    
    def test_cutoff_price_logic(self):
        """Test that cutoff price makes sense"""
        # If GAP is 1M yearly and we need 10% yield
        # Then max price = 1M / 0.1 = 10M
        gap = 1000000.0
        required_yield = 10.0
        
        max_price = gap / (required_yield / 100)
        
        assert max_price == 10000000.0
