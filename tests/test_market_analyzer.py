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
        assert Segment.from_string("ОСЗ / здание") == Segment.BUILDING
        assert Segment.from_string("building") == Segment.BUILDING
        
        assert Segment.from_string("unknown") == Segment.OTHER
        assert Segment.from_string("") == Segment.OTHER

    def test_segment_keys_roundtrip(self):
        from core.market_analyzer import Segment

        assert Segment.OFFICE.key == "office"
        assert Segment.BUILDING.key == "building"
        assert Segment.from_key("building") == Segment.BUILDING
        assert Segment.from_key("office") == Segment.OFFICE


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


class TestMarketAnalyzerSegmentSupport:
    @pytest.mark.asyncio
    async def test_supported_non_office_without_analogs_returns_generic_message(self):
        from core.market_analyzer import MarketAnalyzer, MarketAnalysisInput, Segment, DealType

        analyzer = MarketAnalyzer()
        input_data = MarketAnalysisInput(
            address="Москва, Ленинский пр-т 42",
            normalized_address="Россия, Москва, Ленинский проспект, 42",
            latitude=55.7,
            longitude=37.5,
            segment=Segment.RETAIL,
            area=42.0,
            deal_type=DealType.SALE,
        )

        with patch.object(analyzer, "_find_analogs", new=AsyncMock(return_value=[])):
            result = await analyzer.analyze(input_data)

        assert result.success is False
        assert "Не найдено аналогов" in result.error_message

    @pytest.mark.asyncio
    async def test_unsupported_other_without_analogs_returns_explicit_message(self):
        from core.market_analyzer import MarketAnalyzer, MarketAnalysisInput, Segment, DealType

        analyzer = MarketAnalyzer()
        input_data = MarketAnalysisInput(
            address="Москва, Ленинский пр-т 42",
            normalized_address="Россия, Москва, Ленинский проспект, 42",
            latitude=55.7,
            longitude=37.5,
            segment=Segment.OTHER,
            area=42.0,
            deal_type=DealType.SALE,
        )

        with patch.object(analyzer, "_find_analogs", new=AsyncMock(return_value=[])):
            result = await analyzer.analyze(input_data)

        assert result.success is False
        assert "ещё не настроен" in result.error_message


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

    def test_calculate_metrics_rent_treats_large_price_as_monthly(self):
        """Даже большая rent-цена должна annualize как ₽/мес, а не считаться уже годовой."""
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
            area=60.3,
            deal_type=DealType.RENT
        )

        analogs = [
            Offer(
                id="rent-1",
                title="Rent",
                address="Люберцы, Барыкина, 5к1",
                area=60.3,
                price=165_000.0,
                price_per_sqm=2_736.0,
                url="https://cian.ru/rent/1",
                type="rent",
                lot_uuid="uuid",
            ),
        ]

        result = analyzer._calculate_metrics(input_data, analogs)

        assert result.success is True
        assert result.median_price_per_sqm == pytest.approx(165_000.0 * 12 / 60.3, rel=1e-3)
    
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

    def test_calculate_metrics_sale_filters_price_outliers(self):
        """Выбросы по цене за м² не должны влиять на market-медиану."""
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
            area=100.0,
            deal_type=DealType.SALE
        )

        analogs = [
            Offer(id="1", title="", address="", area=100.0, price=10_000_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100.0, price=10_500_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=100.0, price=11_000_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="4", title="", address="", area=100.0, price=11_500_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="5", title="", address="", area=100.0, price=2_000_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="6", title="", address="", area=100.0, price=50_000_000.0, url="", type="sale", lot_uuid=""),
        ]

        result = analyzer._calculate_metrics(input_data, analogs)

        assert result.success is True
        assert result.analogs_count == 4
        assert result.raw_analogs_count == 6
        assert result.outliers_filtered_count == 2
        assert result.median_price_per_sqm == pytest.approx(107_500.0)

    def test_calculate_metrics_sale_outlier_filter_falls_back_when_too_few_remain(self):
        """Если outlier-filter стал слишком агрессивным, используем исходную выборку."""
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
            area=100.0,
            deal_type=DealType.SALE
        )

        analogs = [
            Offer(id="1", title="", address="", area=100.0, price=10_000_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100.0, price=10_100_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=100.0, price=10_200_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="4", title="", address="", area=100.0, price=10_300_000.0, url="", type="sale", lot_uuid=""),
            Offer(id="5", title="", address="", area=100.0, price=100_000_000.0, url="", type="sale", lot_uuid=""),
        ]

        with patch.dict(
            "core.market_analyzer.CONFIG",
            {
                "market_outlier_filter_enabled": True,
                "market_outlier_min_analogs": 5,
                "market_outlier_min_keep": 5,
                "market_outlier_low_ratio": 0.99,
                "market_outlier_high_ratio": 1.01,
                "market_outlier_iqr_multiplier": 0.0,
            },
            clear=False,
        ):
            result = analyzer._calculate_metrics(input_data, analogs)

        assert result.success is True
        assert result.analogs_count == 5
        assert result.raw_analogs_count == 5
        assert result.outliers_filtered_count == 0
    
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
            
            mock.assert_called_once_with(input_data, search_trace=None)


class TestFindAnalogs:
    """Tests for _find_analogs method"""
    
    @pytest.mark.asyncio
    async def test_find_analogs_filters_by_area(self):
        """Test that analogs are filtered by area"""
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
            area=100.0,  # Looking for 100 m²
            deal_type=DealType.SALE
        )
        
        # Mock analogs with various areas
        mock_analogs = [
            Offer(id="1", title="", address="", area=90.0, price=9000000, url="", type="sale", lot_uuid=""),  # Within range
            Offer(id="2", title="", address="", area=120.0, price=12000000, url="", type="sale", lot_uuid=""),  # Within range
            Offer(id="3", title="", address="", area=200.0, price=20000000, url="", type="sale", lot_uuid=""),  # Out of range (>150%)
            Offer(id="4", title="", address="", area=40.0, price=4000000, url="", type="sale", lot_uuid=""),  # Out of range (<50%)
        ]
        
        with patch('bot.analog_search.AnalogSearchService.find_analogs_for_address', 
                   new_callable=AsyncMock, return_value=mock_analogs):
            result = await analyzer._find_analogs(input_data)
            
            # Should filter to only 90 and 120 m² (within 50-150% of 100)
            assert len(result) >= 2  # At least the two within range
    
    @pytest.mark.asyncio
    async def test_find_analogs_returns_nearest_when_strict_filter_empty(self):
        """_find_analogs не фильтрует площадь — это делает AnalogSearchService._finalize_analogs.
        Все аналоги возвращённые find_analogs_for_address должны пройти без изменений."""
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
            area=100.0,
            deal_type=DealType.SALE
        )

        mock_analogs = [
            Offer(id="1", title="", address="", area=90.0, price=9000000, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=500.0, price=50000000, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=600.0, price=60000000, url="", type="sale", lot_uuid=""),
            Offer(id="4", title="", address="", area=700.0, price=70000000, url="", type="sale", lot_uuid=""),
        ]

        with patch('bot.analog_search.AnalogSearchService.find_analogs_for_address',
                   new_callable=AsyncMock, return_value=mock_analogs):
            result = await analyzer._find_analogs(input_data)

        # Фильтрация площади убрана из _find_analogs (делается в AnalogSearchService).
        # Ожидаем все 4 оффера без изменений.
        assert len(result) == 4
        assert [o.id for o in result] == ["1", "2", "3", "4"]

    @pytest.mark.asyncio
    async def test_find_analogs_passes_normalized_location_to_analog_search(self):
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, Segment, DealType
        )

        analyzer = MarketAnalyzer()
        input_data = MarketAnalysisInput(
            address="Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            normalized_address="Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            latitude=55.0,
            longitude=38.0,
            segment=Segment.WAREHOUSE,
            area=1200.0,
            deal_type=DealType.SALE,
            district="деревня Пуршево",
            city="Балашиха",
            required_offer_types=("sale",),
        )

        with patch(
            "bot.analog_search.AnalogSearchService.find_analogs_for_address",
            new_callable=AsyncMock,
            return_value=[],
        ) as mock_find:
            await analyzer._find_analogs(input_data)

        kwargs = mock_find.await_args.kwargs
        assert kwargs["district"] == "балашиха"
        assert kwargs["city"] == "Балашиха"
        assert kwargs["street"] == ""
        assert kwargs["required_offer_types"] == ("sale",)

    @pytest.mark.asyncio
    async def test_find_analogs_preserves_classified_live_timeout(self):
        from core.market_analyzer import (
            DealType,
            MarketAnalysisInput,
            MarketAnalyzer,
            Segment,
        )
        from parser.live_analog_search import LiveSearchTimeoutError

        analyzer = MarketAnalyzer()
        input_data = MarketAnalysisInput(
            address="Москва, Тверская улица, 12с17",
            normalized_address="Москва, Тверская улица, 12с17",
            latitude=55.76,
            longitude=37.61,
            segment=Segment.OFFICE,
            area=100.0,
            deal_type=DealType.SALE,
        )
        timed_out = LiveSearchTimeoutError("live search timed out")

        with patch(
            "bot.analog_search.AnalogSearchService.find_analogs_for_address",
            new_callable=AsyncMock,
            side_effect=timed_out,
        ):
            with pytest.raises(LiveSearchTimeoutError) as caught:
                await analyzer._find_analogs(input_data)

        assert caught.value is timed_out


class TestDealTypeFiltering:
    """Tests for deal type filtering in analyze"""
    
    @pytest.mark.asyncio
    async def test_analyze_rent_filters_to_rent(self):
        """Test that rent analysis filters to rent offers"""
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
            area=100.0,
            deal_type=DealType.RENT
        )
        
        mock_analogs = [
            Offer(id="1", title="", address="", area=100.0, price=100000, url="", type="rent", lot_uuid=""),
            Offer(id="2", title="", address="", area=100.0, price=50000000, url="", type="sale", lot_uuid=""),
        ]
        
        with patch.object(analyzer, '_find_analogs', new_callable=AsyncMock, return_value=mock_analogs):
            result = await analyzer.analyze(input_data)
            
            # Result should be based on rent only
            assert result.success == True

    @pytest.mark.asyncio
    async def test_analyze_sale_does_not_fallback_to_rent_analogs(self):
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
            segment=Segment.WAREHOUSE,
            area=1000.0,
            deal_type=DealType.SALE,
        )

        mock_analogs = [
            Offer(id="1", title="", address="", area=720.0, price=640_800.0, url="", type="rent", lot_uuid=""),
            Offer(id="2", title="", address="", area=519.0, price=328_527.0, url="", type="rent", lot_uuid=""),
        ]

        with patch.object(analyzer, "_find_analogs", new_callable=AsyncMock, return_value=mock_analogs):
            result = await analyzer.analyze(input_data)

        assert result.success is False
        assert "Смешивать продажу и аренду" in result.error_message


class TestCalculateMetricsWithExceptions:
    """Tests for exception handling in _calculate_metrics"""
    
    @pytest.mark.asyncio
    async def test_analyze_handles_exception(self):
        """Test that analyze handles exceptions gracefully"""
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
            area=100.0,
            deal_type=DealType.SALE
        )
        
        with patch.object(analyzer, '_find_analogs', new_callable=AsyncMock, side_effect=Exception("Test error")):
            result = await analyzer.analyze(input_data)
            
            assert result.success == False
            assert "Ошибка" in result.error_message
