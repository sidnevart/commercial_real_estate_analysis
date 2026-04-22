"""
Тесты для core/models.py

Покрытие:
- PropertyClassification
- Lot
- Offer
"""

import pytest
from datetime import datetime
from uuid import UUID


class TestPropertyClassification:
    """Тесты для PropertyClassification"""
    
    def test_default_values(self):
        """Тест значений по умолчанию"""
        from core.models import PropertyClassification
        
        pc = PropertyClassification()
        
        assert pc.category == ""
        assert pc.size_category == ""
        assert pc.has_basement == False
        assert pc.is_top_floor == False
    
    def test_custom_values(self):
        """Тест кастомных значений"""
        from core.models import PropertyClassification
        
        pc = PropertyClassification(
            category="office",
            size_category="large",
            has_basement=True,
            is_top_floor=True
        )
        
        assert pc.category == "office"
        assert pc.size_category == "large"
        assert pc.has_basement == True
        assert pc.is_top_floor == True


class TestLot:
    """Тесты для Lot"""
    
    @pytest.fixture
    def sample_lot(self):
        """Пример лота для тестов"""
        from core.models import Lot
        
        return Lot(
            id="lot-123",
            name="Офис в центре",
            address="Москва, Тверская 1",
            coords=(55.76, 37.61),
            area=500.0,
            price=50000000.0,
            notice_number="0001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime(2026, 1, 1),
            application_end=datetime(2026, 1, 15),
            auction_start=datetime(2026, 1, 20),
            cadastral_number="77:01:0001:001",
            property_category="office",
            ownership_type="full",
            auction_step=500000.0,
            deposit=5000000.0,
            recipient="ООО Тест",
            recipient_inn="1234567890",
            recipient_kpp="123456789",
            bank_name="Сбербанк",
            bank_bic="044525225",
            bank_account="40702810100001234567",
            correspondent_account="30101810400000000225",
            auction_url="https://torgi.gov.ru/lot/123"
        )
    
    def test_lot_creation(self, sample_lot):
        """Тест создания лота"""
        assert sample_lot.id == "lot-123"
        assert sample_lot.name == "Офис в центре"
        assert sample_lot.area == 500.0
        assert sample_lot.price == 50000000.0
    
    def test_lot_uuid_auto_generated(self, sample_lot):
        """Тест автогенерации UUID"""
        assert sample_lot.uuid is not None
        assert isinstance(sample_lot.uuid, UUID)
    
    def test_lot_coords(self, sample_lot):
        """Тест координат"""
        assert sample_lot.coords == (55.76, 37.61)
        assert sample_lot.coords[0] == 55.76  # latitude
        assert sample_lot.coords[1] == 37.61  # longitude
    
    def test_lot_default_classification(self, sample_lot):
        """Тест дефолтной классификации"""
        from core.models import PropertyClassification
        
        assert isinstance(sample_lot.classification, PropertyClassification)
    
    def test_lot_default_values(self, sample_lot):
        """Тест значений по умолчанию"""
        assert sample_lot.district == ""
        assert sample_lot.median_market_price == 0.0
        assert sample_lot.profitability == 0.0
        assert sample_lot.sale_offers_count == 0
        assert sample_lot.rent_offers_count == 0
    
    def test_lot_market_data(self):
        """Тест рыночных данных лота"""
        from core.models import Lot
        
        lot = Lot(
            id="lot-456",
            name="Test",
            address="Test",
            coords=None,
            area=100.0,
            price=10000000.0,
            notice_number="",
            lot_number=1,
            auction_type="",
            sale_type="",
            law_reference="",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="",
            property_category="",
            ownership_type="",
            auction_step=0,
            deposit=0,
            recipient="",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url="",
            market_price_per_sqm=120000.0,
            current_price_per_sqm=100000.0,
            capitalization_percent=20.0,
            annual_yield_percent=12.0
        )
        
        assert lot.market_price_per_sqm == 120000.0
        assert lot.current_price_per_sqm == 100000.0
        assert lot.capitalization_percent == 20.0
        assert lot.annual_yield_percent == 12.0
    
    def test_lot_with_none_coords(self):
        """Тест лота без координат"""
        from core.models import Lot
        
        lot = Lot(
            id="lot-789",
            name="Test",
            address="Test",
            coords=None,
            area=100.0,
            price=10000000.0,
            notice_number="",
            lot_number=1,
            auction_type="",
            sale_type="",
            law_reference="",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="",
            property_category="",
            ownership_type="",
            auction_step=0,
            deposit=0,
            recipient="",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url=""
        )
        
        assert lot.coords is None
    
    def test_lot_status_and_source(self):
        """Тест статуса и источника"""
        from core.models import Lot
        
        lot = Lot(
            id="lot-999",
            name="Test",
            address="Test",
            coords=None,
            area=100.0,
            price=10000000.0,
            notice_number="",
            lot_number=1,
            auction_type="",
            sale_type="",
            law_reference="",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="",
            property_category="",
            ownership_type="",
            auction_step=0,
            deposit=0,
            recipient="",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url="",
            status="active",
            source="torgi.gov.ru"
        )
        
        assert lot.status == "active"
        assert lot.source == "torgi.gov.ru"


class TestOffer:
    """Тесты для Offer"""
    
    def test_offer_creation(self):
        """Тест создания оффера"""
        from core.models import Offer
        
        offer = Offer(
            id="offer-123",
            title="Офис в аренду",
            address="Москва, Ленинский проспект 15",
            area=100.0,
            price=150000.0,
            url="https://cian.ru/sale/commercial/123",
            type="rent",
            lot_uuid="lot-uuid-123"
        )
        
        assert offer.id == "offer-123"
        assert offer.title == "Офис в аренду"
        assert offer.area == 100.0
        assert offer.price == 150000.0
        assert offer.type == "rent"
    
    def test_offer_default_values(self):
        """Тест значений по умолчанию"""
        from core.models import Offer
        
        offer = Offer(
            id="offer-456",
            title="Test",
            address="Test",
            area=100.0,
            price=10000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="uuid"
        )
        
        assert offer.district == ""
        assert offer.distance_to_lot == 0.0
        assert offer.price_per_sqm == 0.0
    
    def test_offer_with_distance(self):
        """Тест оффера с расстоянием"""
        from core.models import Offer
        
        offer = Offer(
            id="offer-789",
            title="Nearby Office",
            address="Test",
            area=100.0,
            price=10000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="uuid",
            district="Арбат",
            distance_to_lot=0.5,
            price_per_sqm=100000.0
        )
        
        assert offer.district == "Арбат"
        assert offer.distance_to_lot == 0.5
        assert offer.price_per_sqm == 100000.0
    
    def test_offer_sale_type(self):
        """Тест офферов на продажу"""
        from core.models import Offer
        
        offer = Offer(
            id="sale-1",
            title="Офис продажа",
            address="Test",
            area=200.0,
            price=20000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="uuid"
        )
        
        assert offer.type == "sale"
    
    def test_offer_rent_type(self):
        """Тест офферов на аренду"""
        from core.models import Offer
        
        offer = Offer(
            id="rent-1",
            title="Офис аренда",
            address="Test",
            area=200.0,
            price=300000.0,  # Месячная аренда
            url="https://example.com",
            type="rent",
            lot_uuid="uuid"
        )
        
        assert offer.type == "rent"
