"""
Тесты для core/lot_evaluator.py
"""

import pytest
from unittest.mock import patch, AsyncMock, MagicMock
from dataclasses import dataclass


class TestKPIThresholds:
    """Тесты для KPIThresholds"""
    
    def test_default_thresholds(self):
        """Тест значений по умолчанию"""
        from core.lot_evaluator import KPIThresholds
        
        thresholds = KPIThresholds()
        
        assert thresholds.min_yield_percent == 10.0
        assert thresholds.max_payback_years == 15.0
        assert thresholds.max_market_deviation_percent == 0.0
        assert thresholds.min_capitalization_percent == 10.0
    
    def test_custom_thresholds(self):
        """Тест кастомных значений"""
        from core.lot_evaluator import KPIThresholds
        
        thresholds = KPIThresholds(
            min_yield_percent=12.0,
            max_payback_years=8.0,
            max_market_deviation_percent=-10.0,
            min_capitalization_percent=15.0
        )
        
        assert thresholds.min_yield_percent == 12.0
        assert thresholds.max_payback_years == 8.0
        assert thresholds.max_market_deviation_percent == -10.0
        assert thresholds.min_capitalization_percent == 15.0
    
    def test_from_config(self):
        """Тест загрузки из конфига"""
        from core.lot_evaluator import KPIThresholds
        
        with patch('core.lot_evaluator.CONFIG', {
            'market_yield_threshold': 12.0,
            'min_capitalization_percent': 15.0,
            'max_payback_years': 10.0,
            'advantage_price_threshold': -25.0,
        }):
            thresholds = KPIThresholds.from_config()
            
            assert thresholds.min_yield_percent == 12.0
            assert thresholds.min_capitalization_percent == 15.0
            assert thresholds.max_payback_years == 10.0
    
    def test_to_dict(self):
        """Тест конвертации в словарь"""
        from core.lot_evaluator import KPIThresholds
        
        thresholds = KPIThresholds(
            min_yield_percent=10.0,
            min_capitalization_percent=8.0,
            max_payback_years=15.0,
            max_market_deviation_percent=0.0
        )
        
        d = thresholds.to_dict()
        
        assert isinstance(d, dict)
        assert d['min_yield_percent'] == 10.0
        assert d['min_capitalization_percent'] == 8.0


class TestVerdictEnum:
    """Тесты для Verdict enum"""
    
    def test_verdict_values(self):
        """Тест значений вердиктов"""
        from core.lot_evaluator import Verdict
        
        assert Verdict.PROFITABLE.value == "ВЫГОДНО"
        assert Verdict.NOT_PROFITABLE.value == "НЕ ВЫГОДНО"
        assert Verdict.NEEDS_REVIEW.value == "ТРЕБУЕТ АНАЛИЗА"
    
    def test_verdict_comparison(self):
        """Тест сравнения вердиктов"""
        from core.lot_evaluator import Verdict
        
        assert Verdict.PROFITABLE != Verdict.NOT_PROFITABLE
        assert Verdict.PROFITABLE == Verdict.PROFITABLE


class TestLotEvaluationInput:
    """Тесты для LotEvaluationInput"""
    
    def test_input_creation(self):
        """Тест создания входных данных"""
        from core.lot_evaluator import LotEvaluationInput, KPIThresholds
        from core.market_analyzer import Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Москва, Тверская 1",
            normalized_address="Тверская улица, 1, Москва",
            latitude=55.76,
            longitude=37.61,
            segment=Segment.OFFICE,
            area=500.0,
            price=50000000.0,
            deal_type=DealType.SALE,
            kpi_thresholds=KPIThresholds()
        )
        
        assert input_data.area == 500.0
        assert input_data.price == 50000000.0
    
    def test_price_per_sqm_property(self):
        """Тест свойства price_per_sqm"""
        from core.lot_evaluator import LotEvaluationInput
        from core.market_analyzer import Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            price=50000000.0,
            deal_type=DealType.SALE
        )
        
        assert input_data.price_per_sqm == 100000.0
    
    def test_price_per_sqm_zero_area(self):
        """Тест price_per_sqm при нулевой площади"""
        from core.lot_evaluator import LotEvaluationInput
        from core.market_analyzer import Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=0.0,  # Нулевая площадь
            price=50000000.0,
            deal_type=DealType.SALE
        )
        
        assert input_data.price_per_sqm == 0  # Не должно быть деления на 0


class TestLotEvaluationResult:
    """Тесты для LotEvaluationResult"""
    
    def test_result_creation(self):
        """Тест создания результата"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.PROFITABLE,
            address="Test Address",
            annual_yield_percent=12.5,
            payback_years=8.0,
            market_deviation_percent=-5.0,
            capitalization_percent=10.0,
            cutoff_price=48000000.0
        )
        
        assert result.success == True
        assert result.verdict == Verdict.PROFITABLE
        assert result.annual_yield_percent == 12.5
    
    def test_result_default_verdict(self):
        """Тест дефолтного вердикта"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(success=True)
        
        assert result.verdict == Verdict.NEEDS_REVIEW
    
    def test_to_dict(self):
        """Тест конвертации в словарь"""
        from core.lot_evaluator import LotEvaluationResult, Verdict
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.PROFITABLE,
            address="Test",
            area=500.0,
            price=50000000.0
        )
        
        d = result.to_dict()
        
        assert isinstance(d, dict)
        assert d['success'] == True
        assert d['verdict'] == "ВЫГОДНО"
        assert d['area'] == 500.0


class TestLotEvaluator:
    """Тесты для LotEvaluator"""
    
    def test_evaluator_creation(self):
        """Тест создания оценщика"""
        from core.lot_evaluator import LotEvaluator
        
        evaluator = LotEvaluator()
        assert evaluator is not None
        assert evaluator.market_analyzer is not None
        assert evaluator.default_kpi is not None
    
    @pytest.mark.asyncio
    async def test_evaluate_with_mock_market(self):
        """Тест оценки с мок-данными рынка"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput, Verdict
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult
        
        evaluator = LotEvaluator()
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test Address",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            price=40000000.0,  # 80k/м²
            deal_type=DealType.SALE
        )
        
        # Мокаем market_analyzer.analyze
        mock_market_result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=100000.0,  # Рынок 100k/м² (лот дешевле)
            analogs_count=10,
            analogs=[],
            gap_yearly=5000000.0
        )
        
        with patch.object(evaluator.market_analyzer, 'analyze', new_callable=AsyncMock) as mock:
            mock.return_value = mock_market_result
            
            result = await evaluator.evaluate(input_data)
            
            assert result.success == True
            assert result.market_price_per_sqm == 100000.0
            # Цена лота ниже рынка -> отклонение отрицательное
            assert result.market_deviation_percent < 0
    
    @pytest.mark.asyncio
    async def test_evaluate_market_failure(self):
        """Тест оценки когда рыночный анализ не удался"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult
        
        evaluator = LotEvaluator()
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            price=50000000.0,
            deal_type=DealType.SALE
        )
        
        mock_market_result = MarketAnalysisResult(
            success=False,
            error_message="Нет аналогов"
        )
        
        with patch.object(evaluator.market_analyzer, 'analyze', new_callable=AsyncMock) as mock:
            mock.return_value = mock_market_result
            
            result = await evaluator.evaluate(input_data)
            
            assert result.success == False

    @pytest.mark.asyncio
    async def test_evaluate_sale_requests_sale_and_rent_support(self):
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult

        evaluator = LotEvaluator()

        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.WAREHOUSE,
            area=1000.0,
            price=100_000_000.0,
            deal_type=DealType.SALE,
        )

        mock_market_result = MarketAnalysisResult(
            success=False,
            error_message="Нет аналогов"
        )

        with patch.object(evaluator.market_analyzer, "analyze", new_callable=AsyncMock) as mock:
            mock.return_value = mock_market_result
            await evaluator.evaluate(input_data)

        market_input = mock.await_args.args[0]
        assert market_input.required_offer_types == ("sale", "rent")


class TestEvaluateKPI:
    """Тесты для метода _evaluate_kpi"""
    
    def test_evaluate_kpi_all_pass(self):
        """Тест когда все KPI проходят"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            deal_type="Покупка",
            annual_yield_percent=15.0,  # > 10%
            capitalization_percent=20.0,  # > 10%
            market_deviation_percent=-10.0,  # < 0%
            payback_years=7.0,  # < 15
            gap_yearly=1500000.0,
            valid_rent_analogs_count=3,
            has_valid_rent_support=True,
        )
        
        kpi = KPIThresholds(
            min_yield_percent=10.0,
            min_capitalization_percent=10.0,
            max_market_deviation_percent=0.0,
            max_payback_years=15.0
        )
        
        result = evaluator._evaluate_kpi(result, kpi)
        
        assert result.verdict == Verdict.PROFITABLE
        assert len(result.kpi_checks) > 0
    
    def test_evaluate_kpi_all_fail(self):
        """Тест когда все KPI не проходят"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            deal_type="Покупка",
            annual_yield_percent=5.0,   # < 10%
            capitalization_percent=5.0,  # < 10%
            market_deviation_percent=50.0,  # > 0%
            payback_years=20.0,  # > 15
            gap_yearly=0.0,
            valid_rent_analogs_count=0,
            has_valid_rent_support=False,
        )
        
        kpi = KPIThresholds(
            min_yield_percent=10.0,
            min_capitalization_percent=10.0,
            max_market_deviation_percent=0.0,
            max_payback_years=15.0
        )
        
        result = evaluator._evaluate_kpi(result, kpi)
        
        assert result.verdict == Verdict.NOT_PROFITABLE
    
    def test_evaluate_kpi_partial(self):
        """Тест когда часть KPI проходит"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            deal_type="Покупка",
            annual_yield_percent=15.0,  # PASS
            capitalization_percent=5.0,  # FAIL
            market_deviation_percent=-5.0,  # PASS
            payback_years=20.0,  # FAIL
            gap_yearly=1500000.0,
            valid_rent_analogs_count=2,
            has_valid_rent_support=True,
        )
        
        kpi = KPIThresholds(
            min_yield_percent=10.0,
            min_capitalization_percent=10.0,
            max_market_deviation_percent=0.0,
            max_payback_years=15.0
        )
        
        result = evaluator._evaluate_kpi(result, kpi)
        
        assert result.verdict == Verdict.NOT_PROFITABLE

    def test_evaluate_kpi_without_valid_rent_support_never_profitable(self):
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict

        evaluator = LotEvaluator()
        result = LotEvaluationResult(
            success=True,
            deal_type="Покупка",
            annual_yield_percent=0.0,
            capitalization_percent=20.0,
            market_deviation_percent=-30.0,
            payback_years=5894.4,
            gap_yearly=2036.0,
            valid_rent_analogs_count=0,
            has_valid_rent_support=False,
        )
        kpi = KPIThresholds()

        result = evaluator._evaluate_kpi(result, kpi)

        assert result.verdict != Verdict.PROFITABLE
        assert result.verdict == Verdict.NEEDS_REVIEW

    def test_evaluate_kpi_rent_ignores_purchase_only_metrics(self):
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict

        evaluator = LotEvaluator()
        result = LotEvaluationResult(
            success=True,
            deal_type="Аренда",
            price=300_000.0,
            price_per_sqm=3_000.0,
            market_price_per_sqm=3_500.0,
            market_deviation_percent=-14.3,
            capitalization_percent=-999.0,
            annual_yield_percent=0.0,
            payback_years=0.0,
        )

        result = evaluator._evaluate_kpi(result, KPIThresholds())

        assert result.verdict == Verdict.PROFITABLE
        assert any(check["name"] == "Ставка vs рынок" for check in result.kpi_checks)
        assert all(check["name"] != "Капитализация" for check in result.kpi_checks)


class TestCalculateCutoffPrice:
    """Тесты для _calculate_cutoff_price"""
    
    def test_cutoff_price_calculation(self):
        """Тест расчёта цены отсечки"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            deal_type="Покупка",
            area=500.0,
            price=40000000.0,
            gap_yearly=5000000.0,  # 5M годовой доход
            market_price_per_sqm=100000.0
        )
        
        kpi = KPIThresholds(
            min_yield_percent=10.0,  # cutoff = 5M / 0.1 = 50M
            min_capitalization_percent=10.0
        )
        
        result = evaluator._calculate_cutoff_price(result, kpi)
        
        assert result.cutoff_price > 0
    
    def test_cutoff_price_rent(self):
        """Тест что для аренды cutoff не считается"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            deal_type="Аренда",  # Аренда
            area=500.0,
            price=40000000.0,
            gap_yearly=5000000.0
        )
        
        kpi = KPIThresholds()
        
        result = evaluator._calculate_cutoff_price(result, kpi)
        
        # Для аренды cutoff не должен считаться
        assert result.cutoff_price == 0


class TestGenerateExplanation:
    """Тесты для _generate_explanation"""
    
    def test_explanation_profitable(self):
        """Тест объяснения для выгодного лота"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.PROFITABLE,
            kpi_checks=[
                {'name': 'Доходность', 'icon': '✅', 'description': '15% ≥ 10%'},
                {'name': 'Капитализация', 'icon': '✅', 'description': '20% ≥ 10%'},
            ]
        )
        
        kpi = KPIThresholds()
        
        explanation = evaluator._generate_explanation(result, kpi)
        
        assert isinstance(explanation, str)
        assert "✅" in explanation
        assert "рекомендован" in explanation.lower()
    
    def test_explanation_not_profitable(self):
        """Тест объяснения для невыгодного лота"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationResult, KPIThresholds, Verdict
        
        evaluator = LotEvaluator()
        
        result = LotEvaluationResult(
            success=True,
            verdict=Verdict.NOT_PROFITABLE,
            kpi_checks=[
                {'name': 'Доходность', 'icon': '❌', 'description': '5% < 10%'},
            ]
        )
        
        kpi = KPIThresholds()
        
        explanation = evaluator._generate_explanation(result, kpi)
        
        assert "❌" in explanation
        assert "не рекомендован" in explanation.lower() or "не соответствует" in explanation.lower()


class TestCalculateLotMetrics:
    """Тесты для _calculate_lot_metrics"""
    
    def test_calculate_metrics_sale(self):
        """Тест расчёта метрик для покупки"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult
        
        evaluator = LotEvaluator()
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            price=40000000.0,  # 80k/м²
            deal_type=DealType.SALE
        )
        
        market_result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=100000.0,  # 100k/м²
            analogs_count=5,
            analogs=[],
            gap_yearly=5000000.0
        )
        
        result = evaluator._calculate_lot_metrics(input_data, market_result)
        
        assert result.success == True
        assert result.price_per_sqm == 80000.0
        assert result.market_price_per_sqm == 100000.0
        # Отклонение: (80k - 100k) / 100k = -20%
        assert result.market_deviation_percent == -20.0
        # Капитализация > 0 (лот дешевле рынка)
        assert result.capitalization_percent > 0

    def test_calculate_metrics_sale_ignores_invalid_rent_analogs(self):
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult
        from core.models import Offer

        evaluator = LotEvaluator()

        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=62.0,
            price=12_000_000.0,
            deal_type=DealType.SALE,
        )

        market_result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=298_507.0,
            analogs_count=4,
            analogs=[],
            all_analogs=[
                Offer(
                    id="rent-bad",
                    title="Bad rent",
                    address="Люберцы",
                    area=60.3,
                    price=165.0,
                    price_per_sqm=3.0,
                    url="https://cian.ru/rent/bad",
                    type="rent",
                    lot_uuid="uuid",
                ),
                Offer(
                    id="rent-good",
                    title="Good rent",
                    address="Люберцы",
                    area=60.3,
                    price=165_000.0,
                    price_per_sqm=2_736.0,
                    url="https://cian.ru/rent/good",
                    type="rent",
                    lot_uuid="uuid",
                ),
            ],
        )

        result = evaluator._calculate_lot_metrics(input_data, market_result)

        assert result.has_valid_rent_support is True
        assert result.valid_rent_analogs_count == 1
        assert result.gap_yearly == pytest.approx(165_000.0 * 12 / 60.3 * 62.0, rel=1e-3)

    def test_calculate_metrics_rent_uses_monthly_total_price(self):
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput
        from core.market_analyzer import Segment, DealType, MarketAnalysisResult

        evaluator = LotEvaluator()

        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.WAREHOUSE,
            area=100.0,
            price=300_000.0,  # ₽/мес за весь объект
            deal_type=DealType.RENT,
        )

        market_result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=36_000.0,  # ₽/м²/год => 3 000 ₽/м²/мес
            estimated_value=3_600_000.0,    # ₽/год за объект
            analogs_count=4,
            analogs=[],
        )

        result = evaluator._calculate_lot_metrics(input_data, market_result)

        assert result.price_per_sqm == pytest.approx(3_000.0)
        assert result.market_price_per_sqm == pytest.approx(3_000.0)
        assert result.market_deviation_percent == pytest.approx(0.0)
        assert result.capitalization_percent == 0.0
        assert result.gap_yearly == pytest.approx(3_600_000.0)


class TestEvaluateLotShortcut:
    """Тесты для shortcut функции"""
    
    @pytest.mark.asyncio
    async def test_evaluate_lot_shortcut(self):
        """Тест функции evaluate_lot"""
        from core.lot_evaluator import evaluate_lot, LotEvaluationInput, Verdict
        from core.market_analyzer import Segment, DealType
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=100.0,
            price=10000000.0,
            deal_type=DealType.SALE
        )
        
        with patch('core.lot_evaluator.lot_evaluator.evaluate', new_callable=AsyncMock) as mock:
            mock.return_value = MagicMock(success=True, verdict=Verdict.PROFITABLE)
            
            result = await evaluate_lot(input_data)
            
            mock.assert_called_once_with(input_data, search_trace=None)


class TestAIOpinion:
    """Тесты для генерации мнения ИИ"""
    
    @pytest.mark.asyncio
    async def test_ai_opinion_disabled(self):
        """Тест что AI opinion не генерируется при выключенном GPT"""
        from core.lot_evaluator import LotEvaluator, LotEvaluationInput, LotEvaluationResult
        from core.market_analyzer import Segment, DealType
        
        evaluator = LotEvaluator()
        
        input_data = LotEvaluationInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=100.0,
            price=10000000.0,
            deal_type=DealType.SALE
        )
        
        result = LotEvaluationResult(success=True)
        
        # Патчим feature_flags внутри модуля core.feature_flags
        with patch('core.feature_flags.feature_flags') as mock_flags:
            mock_flags.gpt_enabled = False
            
            opinion = await evaluator._generate_ai_opinion(input_data, result)
            
            assert opinion == ""
