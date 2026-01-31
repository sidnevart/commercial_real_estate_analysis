"""
Тесты для core/market_analyzer.py
"""

import pytest
from unittest.mock import patch, AsyncMock, MagicMock
from dataclasses import dataclass


class TestSegmentEnum:
    """Тесты для Segment enum"""
    
    def test_segment_values(self):
        """Тест значений сегментов"""
        from core.market_analyzer import Segment
        
        assert Segment.OFFICE.value == "Офис"
        assert Segment.RETAIL.value == "Стрит-ритейл"
        assert Segment.WAREHOUSE.value == "Склад"
        assert Segment.LAND.value == "Земля"
    
    def test_segment_from_string(self):
        """Тест парсинга сегмента из строки"""
        from core.market_analyzer import Segment
        
        assert Segment.from_string("офис") == Segment.OFFICE
        assert Segment.from_string("Офис") == Segment.OFFICE
        assert Segment.from_string("OFFICE") == Segment.OFFICE
        
        assert Segment.from_string("склад") == Segment.WAREHOUSE
        assert Segment.from_string("warehouse") == Segment.WAREHOUSE
        
        assert Segment.from_string("unknown") == Segment.OTHER
        assert Segment.from_string("") == Segment.OTHER


class TestDealTypeEnum:
    """Тесты для DealType enum"""
    
    def test_deal_type_values(self):
        """Тест значений типов сделок"""
        from core.market_analyzer import DealType
        
        assert DealType.RENT.value == "Аренда"
        assert DealType.SALE.value == "Покупка"
    
    def test_deal_type_from_string(self):
        """Тест парсинга типа сделки из строки"""
        from core.market_analyzer import DealType
        
        assert DealType.from_string("аренда") == DealType.RENT
        assert DealType.from_string("Аренда") == DealType.RENT
        assert DealType.from_string("rent") == DealType.RENT
        
        assert DealType.from_string("покупка") == DealType.SALE
        assert DealType.from_string("sale") == DealType.SALE
        assert DealType.from_string("unknown") == DealType.SALE  # дефолт


class TestMarketAnalysisInput:
    """Тесты для MarketAnalysisInput"""
    
    def test_input_creation(self):
        """Тест создания входных данных"""
        from core.market_analyzer import MarketAnalysisInput, Segment, DealType
        
        input_data = MarketAnalysisInput(
            address="Москва, Тверская 1",
            normalized_address="Тверская улица, 1, Москва",
            latitude=55.76,
            longitude=37.61,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT,
            district="Тверской"
        )
        
        assert input_data.area == 500.0
        assert input_data.segment == Segment.OFFICE
        assert input_data.deal_type == DealType.RENT


class TestMarketAnalysisResult:
    """Тесты для MarketAnalysisResult"""
    
    def test_result_creation(self):
        """Тест создания результата"""
        from core.market_analyzer import MarketAnalysisResult
        
        result = MarketAnalysisResult(
            success=True,
            address="Test Address",
            segment="Офис",
            area=500.0,
            deal_type="Аренда",
            median_price_per_sqm=25000.0,
            min_price_per_sqm=18000.0,
            max_price_per_sqm=35000.0,
            estimated_value=12500000.0,
            gap_yearly=12500000.0,
            gap_monthly=1041666.67,
            analogs_count=10
        )
        
        assert result.success == True
        assert result.median_price_per_sqm == 25000.0
        assert result.analogs_count == 10
    
    def test_to_dict(self):
        """Тест конвертации в словарь"""
        from core.market_analyzer import MarketAnalysisResult
        
        result = MarketAnalysisResult(success=True, address="Test")
        d = result.to_dict()
        
        assert isinstance(d, dict)
        assert d['success'] == True
        assert 'median_price_per_sqm' in d


class TestMarketAnalyzer:
    """Тесты для MarketAnalyzer"""
    
    def test_analyzer_creation(self):
        """Тест создания анализатора"""
        from core.market_analyzer import MarketAnalyzer
        
        analyzer = MarketAnalyzer()
        assert analyzer.default_radius_km > 0
    
    @pytest.mark.asyncio
    async def test_analyze_no_analogs(self):
        """Тест анализа без аналогов"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test Address",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        with patch.object(analyzer, '_find_analogs', return_value=[]):
            result = await analyzer.analyze(input_data)
            
            assert result.success == False
            assert "аналогов" in result.error_message.lower()
    
    def test_generate_comment(self):
        """Тест генерации комментария"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, MarketAnalysisResult, 
            Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=25000.0,
            min_price_per_sqm=20000.0,
            max_price_per_sqm=30000.0,
            analogs_count=10
        )
        
        comment = analyzer._generate_comment(input_data, result)
        
        assert isinstance(comment, str)
        assert len(comment) > 0


class TestCalculateMetrics:
    """Тесты для _calculate_metrics"""
    
    def test_calculate_metrics_rent(self):
        """Тест расчёта метрик для аренды"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, Segment, DealType
        )
        from core.models import Offer
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test Address",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        # Создаём mock-аналоги
        analogs = [
            MagicMock(area=100.0, price=2000.0, type='rent'),  # 2000*12/100 = 240 ₽/м²/год
            MagicMock(area=200.0, price=3000.0, type='rent'),  # 3000*12/200 = 180 ₽/м²/год
            MagicMock(area=150.0, price=2500.0, type='rent'),  # 2500*12/150 = 200 ₽/м²/год
        ]
        
        result = analyzer._calculate_metrics(input_data, analogs)
        
        assert result.success == True
        assert result.analogs_count == 3
        assert result.median_price_per_sqm > 0
        assert result.gap_yearly > 0  # Для аренды GAP должен быть
    
    def test_calculate_metrics_sale(self):
        """Тест расчёта метрик для продажи"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test Address",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.SALE
        )
        
        analogs = [
            MagicMock(area=100.0, price=10000000.0, type='sale'),  # 100k/м²
            MagicMock(area=200.0, price=16000000.0, type='sale'),  # 80k/м²
            MagicMock(area=150.0, price=13500000.0, type='sale'),  # 90k/м²
        ]
        
        result = analyzer._calculate_metrics(input_data, analogs)
        
        assert result.success == True
        assert result.median_price_per_sqm > 0
        assert result.gap_yearly == 0  # Для продажи GAP = 0
    
    def test_calculate_metrics_empty_prices(self):
        """Тест с аналогами без валидных цен"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        # Аналоги с нулевой площадью
        analogs = [
            MagicMock(area=0.0, price=2000.0),
            MagicMock(area=0.0, price=3000.0),
        ]
        
        result = analyzer._calculate_metrics(input_data, analogs)
        
        assert result.success == False
        assert "данных" in result.error_message.lower()


class TestGenerateCommentVariants:
    """Тесты вариантов генерации комментария"""
    
    def test_high_spread_comment(self):
        """Тест комментария при большом разбросе цен"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, MarketAnalysisResult, 
            Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        # Разброс > 50%
        result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=100.0,
            min_price_per_sqm=50.0,
            max_price_per_sqm=180.0,  # spread = 130%
            analogs_count=5
        )
        
        comment = analyzer._generate_comment(input_data, result)
        
        assert "неоднородный" in comment.lower() or "разброс" in comment.lower()
    
    def test_few_analogs_comment(self):
        """Тест комментария при малом количестве аналогов"""
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, MarketAnalysisResult, 
            Segment, DealType
        )
        
        analyzer = MarketAnalyzer()
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        result = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=100.0,
            min_price_per_sqm=90.0,
            max_price_per_sqm=110.0,
            analogs_count=3  # Мало аналогов
        )
        
        comment = analyzer._generate_comment(input_data, result)
        
        assert "ориентировочн" in comment.lower() or "мало" in comment.lower()


class TestAnalyzeMarketShortcut:
    """Тесты для shortcut функции"""
    
    @pytest.mark.asyncio
    async def test_analyze_market_shortcut(self):
        """Тест функции analyze_market"""
        from core.market_analyzer import (
            analyze_market, MarketAnalysisInput, Segment, DealType
        )
        
        input_data = MarketAnalysisInput(
            address="Test",
            normalized_address="Test",
            latitude=55.0,
            longitude=37.0,
            segment=Segment.OFFICE,
            area=500.0,
            deal_type=DealType.RENT
        )
        
        with patch('core.market_analyzer.market_analyzer.analyze', new_callable=AsyncMock) as mock:
            mock.return_value = MagicMock(success=True)
            
            result = await analyze_market(input_data)
            
            mock.assert_called_once_with(input_data)
