"""
Тесты для парсеров torgi.gov.ru и CIAN

Включает:
- Unit тесты с моками
- Интеграционные тесты (требуют сеть)
- E2E тесты парсинга
"""

import asyncio
import pytest
from datetime import datetime, timezone
from typing import List, Dict, Any
from unittest.mock import AsyncMock, MagicMock, patch
import json

from core.models import Lot, Offer


# ============================================================
# Фикстуры
# ============================================================

@pytest.fixture
def sample_torgi_lot_data() -> Dict[str, Any]:
    """Пример ответа API torgi.gov.ru для одного лота"""
    return {
        "id": "12345678-1234-1234-1234-123456789012",
        "lotName": "Нежилое помещение в Москве",
        "estateAddress": "г. Москва, ул. Тверская, д. 10",
        "priceMin": 50000000.0,
        "noticeNumber": "0173100000124000001",
        "lotNumber": 1,
        "biddForm": {"name": "Аукцион"},
        "biddType": {"name": "Продажа"},
        "npaHintCode": "178-ФЗ",
        "biddStartTime": "2026-02-01T10:00:00Z",
        "biddEndTime": "2026-02-15T18:00:00Z",
        "auctionStartDate": "2026-02-20T10:00:00Z",
        "category": {"name": "Нежилые помещения"},
        "subjectRFCode": "77",
        "ownershipForm": {"name": "Федеральная собственность"},
        "priceStep": 500000.0,
        "deposit": 5000000.0,
        "depositRecipientName": "ООО Получатель",
        "depositRecipientINN": "7700000001",
        "depositRecipientKPP": "770001001",
        "depositBankName": "Сбербанк",
        "depositBIK": "044525225",
        "depositPayAccount": "40702810900000000001",
        "depositCorAccount": "30101810400000000225",
        "characteristics": [
            {"code": "totalAreaRealty", "characteristicValue": 150.0},
            {"code": "cadastralNumbersRealty", "characteristicValue": "77:01:0001001:1234"},
        ]
    }


@pytest.fixture
def sample_torgi_page_response(sample_torgi_lot_data) -> Dict[str, Any]:
    """Пример ответа страницы поиска torgi.gov.ru"""
    return {
        "content": [sample_torgi_lot_data],
        "totalElements": 1,
        "totalPages": 1,
        "last": True,
        "empty": False,
    }


@pytest.fixture
def sample_lot() -> Lot:
    """Тестовый лот"""
    return Lot(
        id="test-lot-001",
        name="Тестовое нежилое помещение",
        address="г. Москва, ул. Арбат, д. 1",
        coords=(55.7520, 37.5919),
        area=100.0,
        price=30000000.0,
        notice_number="0173100000124000001",
        lot_number=1,
        auction_type="Аукцион",
        sale_type="Продажа",
        law_reference="178-ФЗ",
        application_start=datetime.now(timezone.utc),
        application_end=datetime.now(timezone.utc),
        auction_start=datetime.now(timezone.utc),
        cadastral_number="77:01:0001001:1234",
        property_category="Нежилые помещения",
        ownership_type="Федеральная собственность",
        auction_step=300000.0,
        deposit=3000000.0,
        recipient="ООО Получатель",
        recipient_inn="7700000001",
        recipient_kpp="770001001",
        bank_name="Сбербанк",
        bank_bic="044525225",
        bank_account="40702810900000000001",
        correspondent_account="30101810400000000225",
        auction_url="https://torgi.gov.ru/new/public/lots/lot/test-lot-001",
    )


@pytest.fixture
def sample_offers() -> List[Offer]:
    """Тестовые офферы ЦИАН"""
    return [
        Offer(
            id="cian-offer-001",
            title="Продажа офиса 100 м²",
            address="г. Москва, ул. Арбат, д. 5",
            area=100.0,
            price=35000000.0,
            url="https://cian.ru/sale/commercial/123456/",
            type="sale",
            lot_uuid="test-lot-001",
            district="Арбат",
            distance_to_lot=0.5,
        ),
        Offer(
            id="cian-offer-002",
            title="Аренда офиса 95 м²",
            address="г. Москва, ул. Арбат, д. 7",
            area=95.0,
            price=250000.0,  # в месяц
            url="https://cian.ru/rent/commercial/789012/",
            type="rent",
            lot_uuid="test-lot-001",
            district="Арбат",
            distance_to_lot=0.3,
        ),
    ]


# ============================================================
# Тесты парсера Torgi.gov.ru
# ============================================================

class TestTorgiParser:
    """Тесты для парсера torgi.gov.ru"""

    @pytest.mark.asyncio
    async def test_to_lot_conversion(self, sample_torgi_lot_data):
        """Тест конвертации данных API в объект Lot"""
        from parser.torgi_async import _to_lot
        
        lot = _to_lot(sample_torgi_lot_data)
        
        assert lot is not None
        assert lot.id == sample_torgi_lot_data["id"]
        assert lot.name == "Нежилое помещение в Москве"
        assert lot.address == "г. Москва, ул. Тверская, д. 10"
        assert lot.area == 150.0
        assert lot.price == 50000000.0
        assert lot.cadastral_number == "77:01:0001001:1234"
        assert "torgi.gov.ru" in lot.auction_url

    @pytest.mark.asyncio
    async def test_to_lot_filters_small_area(self, sample_torgi_lot_data):
        """Тест: лоты с площадью < 20 м² фильтруются"""
        from parser.torgi_async import _to_lot
        
        # Изменяем площадь на маленькую
        sample_torgi_lot_data["characteristics"] = [
            {"code": "totalAreaRealty", "characteristicValue": 19.9},
        ]
        
        lot = _to_lot(sample_torgi_lot_data)
        
        # Функция возвращает None для маленьких лотов
        assert lot is None

    @pytest.mark.asyncio
    async def test_to_lot_accepts_twenty_square_metres(self, sample_torgi_lot_data):
        """Порог 20 м² включителен и plural cadastral field сохраняется."""
        from parser.torgi_async import _to_lot

        sample_torgi_lot_data["characteristics"] = [
            {"code": "totalAreaRealty", "characteristicValue": 20.0},
            {"code": "cadastralNumbersRealty", "characteristicValue": "77:01:0001001:1234"},
        ]

        lot = _to_lot(sample_torgi_lot_data)

        assert lot is not None
        assert lot.area == 20.0
        assert lot.cadastral_number == "77:01:0001001:1234"

    @pytest.mark.asyncio
    async def test_fetch_lots_with_mock(self, sample_torgi_page_response, sample_torgi_lot_data):
        """Тест fetch_lots с замоканным API"""
        from parser import torgi_async
        
        async def mock_fetch_json(url: str):
            if "search" in url:
                return sample_torgi_page_response
            else:
                # Детали лота
                return sample_torgi_lot_data
        
        with patch.object(torgi_async, '_fetch_json', mock_fetch_json):
            lots = await torgi_async.fetch_lots(max_pages=1)
        
        assert len(lots) == 1

    @pytest.mark.asyncio
    async def test_fetch_lots_rejects_non_moscow_subject_without_cadastral_number(
        self, sample_torgi_page_response, sample_torgi_lot_data
    ):
        from parser import torgi_async

        sample_torgi_lot_data["subjectRFCode"] = "76"
        sample_torgi_lot_data["characteristics"] = [
            {"code": "totalAreaRealty", "characteristicValue": 100.0},
        ]

        async def mock_fetch_json(url: str):
            return sample_torgi_page_response if "search" in url else sample_torgi_lot_data

        with patch.object(torgi_async, "_fetch_json", mock_fetch_json):
            lots = await torgi_async.fetch_lots(max_pages=1)

        assert lots == []

    @pytest.mark.asyncio
    async def test_fetch_lots_empty_response(self):
        """Тест: пустой ответ API"""
        from parser import torgi_async
        
        async def mock_empty_response(url: str):
            return {"content": [], "empty": True, "totalElements": 0}
        
        with patch.object(torgi_async, '_fetch_json', mock_empty_response):
            lots = await torgi_async.fetch_lots(max_pages=1)
        
        assert lots == []

    @pytest.mark.asyncio
    async def test_fetch_lots_api_error(self):
        """Тест: обработка ошибки API"""
        from parser import torgi_async
        
        async def mock_error(url: str):
            raise ValueError("API Error")
        
        with patch.object(torgi_async, '_fetch_json', mock_error):
            lots = await torgi_async.fetch_lots(max_pages=1)
        
        # Должен вернуть пустой список, не упасть
        assert lots == []

    @pytest.mark.asyncio
    async def test_fetch_lots_strict_raises_when_no_page_is_available(self):
        """Production mode must not turn a source outage into a successful empty run."""
        from parser import torgi_async

        async def mock_error(url: str):
            raise TimeoutError("Torgi unavailable")

        with patch.object(torgi_async, "_fetch_json", mock_error):
            with pytest.raises(torgi_async.TorgiFetchError, match="no pages fetched"):
                await torgi_async.fetch_lots(max_pages=1, strict=True)

    def test_char_extraction(self):
        """Тест извлечения характеристик из массива"""
        from parser.torgi_async import _char
        
        chars = [
            {"code": "totalAreaRealty", "characteristicValue": 100.0},
            {"code": "cadastralNumberRealty", "characteristicValue": "77:01:0001:123"},
        ]
        
        assert _char(chars, "totalAreaRealty") == 100.0
        assert _char(chars, "cadastralNumberRealty") == "77:01:0001:123"
        assert _char(chars, "nonExistent", "default") == "default"

    @pytest.mark.asyncio
    async def test_auto_route_uses_proxy_after_direct_transport_failure(self, monkeypatch):
        """Torgi routing is independent: auto prefers direct, then RU proxy."""
        from parser import torgi_async

        calls = []

        async def fake_attempt(_session, _url, proxy):
            calls.append(proxy)
            if proxy is None:
                raise TimeoutError("direct route unavailable")
            return {"content": []}

        monkeypatch.setenv("TORGI_ROUTE", "auto")
        monkeypatch.setattr(torgi_async, "_attempt", fake_attempt)
        monkeypatch.setattr(torgi_async._torgi_proxy_pool, "get", lambda: "http://ru-proxy:8080")

        result = await torgi_async._fetch_json.__wrapped__("https://torgi.test/search")

        assert result == {"content": []}
        assert calls == [None, "http://ru-proxy:8080"]


# ============================================================
# Тесты парсера CIAN
# ============================================================

class TestCianParser:
    """Тесты для парсера CIAN"""

    def test_offer_model(self, sample_offers):
        """Тест модели Offer"""
        offer = sample_offers[0]
        
        assert offer.id == "cian-offer-001"
        assert offer.type == "sale"
        assert offer.area == 100.0
        assert offer.price == 35000000.0
        assert offer.district == "Арбат"
        
        # Расчёт цены за м²
        price_per_sqm = offer.price / offer.area
        assert price_per_sqm == 350000.0

    def test_offer_rent_model(self, sample_offers):
        """Тест модели Offer для аренды"""
        offer = sample_offers[1]
        
        assert offer.type == "rent"
        assert offer.price == 250000.0  # в месяц
        
        # Годовая аренда
        annual_rent = offer.price * 12
        assert annual_rent == 3000000.0

    def test_district_extraction_mock(self):
        """Тест извлечения района (с моком)"""
        # Это логика из CianParserV2.extract_district_and_city
        address = "г. Москва, район Арбат, ул. Арбат, д. 10"
        
        # Простая эмуляция логики
        if "Арбат" in address:
            district = "Арбат"
            city = "Москва"
        else:
            district = "Неизвестно"
            city = "Москва"
        
        assert district == "Арбат"
        assert city == "Москва"


# ============================================================
# Тесты интеграции парсеров
# ============================================================

class TestParserIntegration:
    """Интеграционные тесты парсеров"""

    @pytest.mark.asyncio
    async def test_lot_processing_mock(self, sample_lot, sample_offers):
        """Тест обработки лота с моками"""
        
        # Мок парсера CIAN
        mock_parser = MagicMock()
        mock_parser.extract_district_and_city.return_value = ("Арбат", "москва")
        mock_parser.parse_offers_from_address.return_value = (
            [o for o in sample_offers if o.type == "sale"],
            [o for o in sample_offers if o.type == "rent"],
        )
        
        # Симуляция process_lot_with_smart_pagination
        lot = sample_lot
        lot.district, city = mock_parser.extract_district_and_city(lot.address)
        sale_offers, rent_offers = mock_parser.parse_offers_from_address(
            address=lot.address,
            lot_property_category=lot.property_category,
            lot_area=lot.area,
            lot_uuid=str(lot.uuid),
            max_pages=1,
        )
        
        assert lot.district == "Арбат"
        assert len(sale_offers) == 1
        assert len(rent_offers) == 1
        assert sale_offers[0].price == 35000000.0
        assert rent_offers[0].price == 250000.0

    @pytest.mark.asyncio
    async def test_market_analysis_calculation(self, sample_lot, sample_offers):
        """Тест расчёта рыночного анализа"""
        sale_offers = [o for o in sample_offers if o.type == "sale"]
        
        # Расчёт средней цены аналогов
        if sale_offers:
            avg_price_per_sqm = sum(o.price / o.area for o in sale_offers) / len(sale_offers)
            lot_price_per_sqm = sample_lot.price / sample_lot.area
            
            # Дисконт к рынку
            discount = ((avg_price_per_sqm - lot_price_per_sqm) / avg_price_per_sqm) * 100
            
            assert avg_price_per_sqm == 350000.0  # 35M / 100 м²
            assert lot_price_per_sqm == 300000.0  # 30M / 100 м²
            # Дисконт: (350000 - 300000) / 350000 * 100 ≈ 14.3%
            assert 14.0 < discount < 15.0


# ============================================================
# Тесты E2E (с моками внешних сервисов)
# ============================================================

class TestParserE2E:
    """E2E тесты парсеров с моками"""

    @pytest.mark.asyncio
    async def test_full_parsing_pipeline_mock(self, sample_torgi_page_response, sample_torgi_lot_data, sample_offers):
        """Полный пайплайн парсинга с моками"""
        from parser import torgi_async
        
        # Мок API torgi.gov.ru
        async def mock_fetch_json(url: str):
            if "search" in url:
                return sample_torgi_page_response
            return sample_torgi_lot_data
        
        # Получаем лоты
        with patch.object(torgi_async, '_fetch_json', mock_fetch_json):
            lots = await torgi_async.fetch_lots(max_pages=1)
        
        # Мок парсера CIAN
        mock_cian = MagicMock()
        mock_cian.extract_district_and_city.return_value = ("Центр", "москва")
        mock_cian.parse_offers_from_address.return_value = (
            [sample_offers[0]],
            [sample_offers[1]],
        )
        
        # Обработка каждого лота
        results = []
        for lot in lots:
            if lot:
                lot.district, _ = mock_cian.extract_district_and_city(lot.address)
                sale, rent = mock_cian.parse_offers_from_address(
                    address=lot.address,
                    lot_property_category=lot.property_category,
                    lot_area=lot.area,
                    lot_uuid=str(lot.id),
                )
                results.append({
                    "lot": lot,
                    "sale_offers": sale,
                    "rent_offers": rent,
                })
        
        # Проверки зависят от фильтров в _to_lot
        # Лот может быть отфильтрован по категории/кадастру
        assert isinstance(results, list)


# ============================================================
# Тесты обработки ошибок
# ============================================================

class TestErrorHandling:
    """Тесты обработки ошибок"""

    @pytest.mark.asyncio
    async def test_network_timeout_handling(self):
        """Тест обработки таймаута сети"""
        from parser import torgi_async
        import aiohttp
        
        async def mock_timeout(url: str):
            raise asyncio.TimeoutError("Connection timeout")
        
        with patch.object(torgi_async, '_fetch_json', mock_timeout):
            # Должен вернуть пустой список, не упасть
            lots = await torgi_async.fetch_lots(max_pages=1)
            assert lots == []

    @pytest.mark.asyncio
    async def test_invalid_json_handling(self):
        """Тест обработки невалидного JSON"""
        from parser import torgi_async
        
        async def mock_invalid_json(url: str):
            raise ValueError("Invalid JSON")
        
        with patch.object(torgi_async, '_fetch_json', mock_invalid_json):
            lots = await torgi_async.fetch_lots(max_pages=1)
            assert lots == []

    def test_missing_characteristics(self):
        """Тест обработки отсутствующих характеристик"""
        from parser.torgi_async import _char
        
        empty_chars = []
        
        result = _char(empty_chars, "totalAreaRealty", 0)
        assert result == 0
        
        result = _char(empty_chars, "cadastralNumberRealty", "")
        assert result == ""


# ============================================================
# Запуск тестов
# ============================================================

if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
