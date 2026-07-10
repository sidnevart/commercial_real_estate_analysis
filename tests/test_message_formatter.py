"""
Тесты для bot/message_formatter.py
"""

import pytest
from datetime import datetime
from unittest.mock import MagicMock


class TestMessageFormatterSafeFloat:
    """Тесты для _safe_float"""
    
    def test_safe_float_none(self):
        """Тест с None"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float(None)
        assert result == 0.0
    
    def test_safe_float_none_with_default(self):
        """Тест с None и кастомным дефолтом"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float(None, default=100.0)
        assert result == 100.0
    
    def test_safe_float_int(self):
        """Тест с int"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float(42)
        assert result == 42.0
    
    def test_safe_float_float(self):
        """Тест с float"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float(3.14)
        assert result == 3.14
    
    def test_safe_float_string(self):
        """Тест со строкой"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float("123.45")
        assert result == 123.45
    
    def test_safe_float_string_with_spaces(self):
        """Тест со строкой с пробелами"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float("1 000 000")
        assert result == 1000000.0
    
    def test_safe_float_string_with_commas(self):
        """Тест со строкой с запятыми"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float("1,000,000")
        assert result == 1000000.0
    
    def test_safe_float_invalid_string(self):
        """Тест с невалидной строкой"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float("not a number")
        assert result == 0.0
    
    def test_safe_float_invalid_string_with_default(self):
        """Тест с невалидной строкой и дефолтом"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter._safe_float("abc", default=999.0)
        assert result == 999.0


class TestFormatLotAnalysis:
    """Тесты для format_lot_analysis"""
    
    @pytest.fixture
    def sample_lot(self):
        """Простой тестовый лот"""
        from core.models import Lot
        
        return Lot(
            id="lot-1",
            name="Тестовый офис",
            address="Москва, Тверская 1",
            coords=(55.7558, 37.6173),
            area=100.0,
            price=10000000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="77:01:0001:123",
            property_category="office",
            ownership_type="full",
            auction_step=100000.0,
            deposit=1000000.0,
            recipient="ООО Тест",
            recipient_inn="1234567890",
            recipient_kpp="123456789",
            bank_name="Сбербанк",
            bank_bic="044525225",
            bank_account="40702810000000000001",
            correspondent_account="30101810400000000225",
            auction_url="https://torgi.gov.ru/lot/1"
        )
    
    def test_format_lot_returns_string(self, sample_lot):
        """Тест что возвращается строка"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_lot_analysis(sample_lot)
        
        assert isinstance(result, str)
        assert len(result) > 0
    
    def test_format_lot_contains_name(self, sample_lot):
        """Тест что содержит название лота"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_lot_analysis(sample_lot)
        
        assert "Тестовый офис" in result
    
    def test_format_lot_contains_address(self, sample_lot):
        """Тест что содержит адрес"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_lot_analysis(sample_lot)
        
        assert "Москва" in result or "Тверская" in result
    
    def test_format_lot_contains_price(self, sample_lot):
        """Тест что содержит цену"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_lot_analysis(sample_lot)
        
        # Цена форматируется с разделителями: 10,000,000 или 10 000 000
        assert "10" in result


class TestFormatMarketAnalysis:
    """Тесты для методов форматирования рынка"""
    
    def test_format_error_message(self):
        """Тест форматирования сообщения об ошибке"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_error_message("Тестовая ошибка")
        
        assert isinstance(result, str)
        assert "Тестовая ошибка" in result or "ошибк" in result.lower()


class TestFormatAnalogsList:
    """Тесты для format_analogs_list"""
    
    def test_format_empty_list(self):
        """Тест с пустым списком"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_analogs_list([])
        
        assert isinstance(result, str)
    
    def test_format_analogs_list(self):
        """Тест со списком аналогов"""
        from bot.message_formatter import MessageFormatter
        from core.models import Offer
        
        offers = [
            Offer(
                id="offer-1",
                title="Офис 1",
                address="Москва, Арбат 1",
                area=50.0,
                price=5000000.0,
                url="https://cian.ru/1",
                type="sale",
                lot_uuid="uuid1"
            ),
            Offer(
                id="offer-2",
                title="Офис 2",
                address="Москва, Арбат 2",
                area=75.0,
                price=7500000.0,
                url="https://cian.ru/2",
                type="sale",
                lot_uuid="uuid2"
            )
        ]
        
        result = MessageFormatter.format_analogs_list(offers)
        
        assert isinstance(result, str)

    def test_format_historical_analogs_warns_and_omits_listing_link(self):
        from bot.message_formatter import MessageFormatter
        from core.models import Offer

        historical = Offer(
            id="700",
            title="Исторический аналог",
            address="Москва, Тверская улица, 12с17",
            area=100.0,
            price=20_000_000,
            url="https://www.cian.ru/sale/commercial/700/",
            type="sale",
            lot_uuid="archive-lot",
            source="historical_csv",
            source_snapshot_date="2025-07-15",
        )

        result = MessageFormatter.format_analogs_list([historical])

        assert "ИСТОРИЧЕСКИЙ ОРИЕНТИР" in result
        assert "15.07.2025" in result
        assert "https://www.cian.ru/sale/commercial/700/" not in result


class TestFormatSubscriptionStats:
    """Тесты для format_subscription_stats"""
    
    def test_format_subscription_stats(self):
        """Тест форматирования статистики подписки"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_subscription_stats(
            total_lots=10,
            recommended_lots=3
        )
        
        assert isinstance(result, str)
        assert "10" in result or "3" in result


class TestFormatShortLotSummary:
    """Тесты для format_short_lot_summary"""
    
    def test_format_short_lot_summary(self):
        """Тест краткого описания лота"""
        from bot.message_formatter import MessageFormatter
        from unittest.mock import MagicMock
        
        lot = MagicMock()
        lot.name = "Тестовый лот"
        lot.address = "Москва"
        lot.price = 10000000.0
        lot.area = 100.0
        
        result = MessageFormatter.format_short_lot_summary(lot)
        
        assert isinstance(result, str)


class TestFormatNumber:
    """Тесты форматирования чисел"""
    
    def test_format_large_numbers(self):
        """Тест форматирования больших чисел"""
        from bot.message_formatter import MessageFormatter
        
        # Создаём лот с большой ценой
        from core.models import Lot
        
        lot = Lot(
            id="lot-1",
            name="Дорогой лот",
            address="Москва",
            coords=None,
            area=1000.0,
            price=100000000.0,  # 100 млн
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="",
            property_category="office",
            ownership_type="full",
            auction_step=1000000.0,
            deposit=10000000.0,
            recipient="Тест",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url=""
        )
        
        result = MessageFormatter.format_lot_analysis(lot)
        
        # Должны быть понятные числа в сообщении
        assert "100" in result  # Хотя бы часть цены видна


class TestFormatAnalogsWithLotInfo:
    """Тесты для format_analogs_with_lot_info"""
    
    def test_format_analogs_with_lot_info(self):
        """Тест форматирования аналогов с информацией о лоте"""
        from bot.message_formatter import MessageFormatter
        from core.models import Lot, Offer
        from datetime import datetime
        
        lot = Lot(
            id="lot-1",
            name="Тестовый лот",
            address="Москва, Центр",
            coords=None,
            area=100.0,
            price=10000000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="",
            property_category="office",
            ownership_type="full",
            auction_step=100000.0,
            deposit=1000000.0,
            recipient="Тест",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url=""
        )
        
        offers = [
            Offer(
                id="offer-1",
                title="Аналог 1",
                address="Москва, Арбат 1",
                area=80.0,
                price=8000000.0,
                url="https://cian.ru/1",
                type="sale",
                lot_uuid="uuid1"
            )
        ]
        
        result = MessageFormatter.format_analogs_with_lot_info(lot, offers)
        
        assert isinstance(result, str)
        assert len(result) > 0


class TestFormatAnalogsWithRentOffers:
    """Tests for format_analogs_list with rent offers"""
    
    def test_format_rent_offers(self):
        """Test formatting rent offers"""
        from bot.message_formatter import MessageFormatter
        from core.models import Offer
        
        offers = [
            Offer(
                id="rent-1",
                title="Офис в аренду",
                address="Москва, Тверская 10",
                area=50.0,
                price=50000.0,  # Monthly rent
                url="https://cian.ru/rent/1",
                type="rent",
                lot_uuid="uuid1",
                distance_to_lot=0.5
            ),
            Offer(
                id="rent-2",
                title="Офис в аренду 2",
                address="Москва, Пушкина 5",
                area=100.0,
                price=100000.0,
                url="https://cian.ru/rent/2",
                type="rent",
                lot_uuid="uuid2"
            )
        ]
        
        result = MessageFormatter.format_analogs_list(offers)
        
        assert "Аренда" in result
        assert "₽" in result
        assert len(result) > 0
    
    def test_format_mixed_offers(self):
        """Test formatting both sale and rent offers"""
        from bot.message_formatter import MessageFormatter
        from core.models import Offer
        
        offers = [
            Offer(
                id="sale-1",
                title="Офис продажа",
                address="Москва, Арбат 1",
                area=100.0,
                price=10000000.0,
                url="https://cian.ru/sale/1",
                type="sale",
                lot_uuid="uuid1"
            ),
            Offer(
                id="rent-1",
                title="Офис аренда",
                address="Москва, Арбат 2",
                area=50.0,
                price=50000.0,
                url="https://cian.ru/rent/1",
                type="rent",
                lot_uuid="uuid2"
            )
        ]
        
        result = MessageFormatter.format_analogs_list(offers)
        
        # Should have both sections
        assert "Продажа" in result
        assert "Аренда" in result
    
    def test_format_rent_offers_with_zero_price(self):
        """Test formatting rent offers with zero price"""
        from bot.message_formatter import MessageFormatter
        from core.models import Offer
        
        offers = [
            Offer(
                id="rent-1",
                title="Офис",
                address="Москва",
                area=50.0,
                price=0.0,  # Zero price
                url="",
                type="rent",
                lot_uuid="uuid"
            )
        ]
        
        result = MessageFormatter.format_analogs_list(offers)
        
        # Should not crash, may show "Цена не указана" or similar
        assert isinstance(result, str)

    def test_format_rent_offer_uses_monthly_total_as_source_of_truth(self):
        from bot.message_formatter import MessageFormatter
        from core.models import Offer

        offers = [
            Offer(
                id="rent-lyubertsy",
                title="Офис в аренду",
                address="Люберцы, ул. Барыкина, 5к1",
                area=60.3,
                price=165000.0,
                price_per_sqm=32836.0,
                url="https://cian.ru/rent/324125887/",
                type="rent",
                lot_uuid="uuid",
            )
        ]

        result = MessageFormatter.format_analogs_list(offers)

        assert "165,000 ₽/мес" in result or "165000 ₽/мес" in result
        assert "2,736 ₽/м²/мес" in result or "2736 ₽/м²/мес" in result


class TestFormatErrorMessage:
    """Tests for format_error_message"""
    
    def test_format_error_message(self):
        """Test error message formatting"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_error_message("Тестовая ошибка")
        
        assert "Ошибка" in result
        assert "Тестовая ошибка" in result
        assert "Попробуйте позже" in result or "администратор" in result
    
    def test_format_error_message_empty(self):
        """Test error message with empty text"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_error_message("")
        
        assert "Ошибка" in result


class TestFormatSubscriptionStatsExtended:
    """Extended tests for format_subscription_stats"""
    
    def test_format_stats_no_lots(self):
        """Test formatting when no lots today"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_subscription_stats(0, 0)
        
        assert "0" in result or "не было" in result.lower()
    
    def test_format_stats_all_recommended(self):
        """Test when all lots are recommended"""
        from bot.message_formatter import MessageFormatter
        
        result = MessageFormatter.format_subscription_stats(10, 10)
        
        assert "10" in result
        assert "100" in result or "%" in result


class TestFormatShortLotSummaryExtended:
    """Extended tests for format_short_lot_summary"""
    
    def test_short_summary_with_yield(self):
        """Test short summary with yield data"""
        from bot.message_formatter import MessageFormatter
        from core.models import Lot
        from datetime import datetime
        
        lot = Lot(
            id="lot-1",
            name="Офисное помещение с высокой доходностью",
            address="Москва, Центр",
            coords=(55.75, 37.62),
            area=100.0,
            price=10000000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="77:01:001:002",
            property_category="office",
            ownership_type="full",
            auction_step=100000.0,
            deposit=1000000.0,
            recipient="Test",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url=""
        )
        lot.annual_yield_percent = 15.5
        
        result = MessageFormatter.format_short_lot_summary(lot)
        
        assert "Офис" in result
        assert "Москва" in result
        assert "15" in result or "доходность" in result
    
    def test_short_summary_error_handling(self):
        """Test short summary handles invalid data"""
        from bot.message_formatter import MessageFormatter
        
        # Create mock object with minimal data
        class FakeLot:
            id = "fake-1"
            name = "Test"
            address = "Test Address"
            area = 0  # This might cause issues
            price = 10000
        
        fake_lot = FakeLot()
        
        result = MessageFormatter.format_short_lot_summary(fake_lot)
        
        # Should not crash
        assert isinstance(result, str)
