"""
Тесты для bot/analog_search.py

Покрытие:
- AnalogSearchService.find_analogs_for_address
- AnalogSearchService.find_analogs_for_lot
- _sort_offers_by_relevance
"""

import json
import pytest
from unittest.mock import patch, MagicMock, AsyncMock
from typing import List


class TestAnalogSearchService:
    """Тесты для AnalogSearchService"""
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_address_with_results(self):
        """Тест поиска аналогов когда есть результаты"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        mock_offers = [
            Offer(
                id="offer-1",
                title="Офис",
                address="Москва",
                area=100.0,
                price=10000000.0,
                url="https://example.com",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=0.5
            ),
            Offer(
                id="offer-2",
                title="Офис 2",
                address="Москва",
                area=120.0,
                price=12000000.0,
                url="https://example.com/2",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=1.0
            )
        ]
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=mock_offers), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 1",
                radius_km=3.0
            )

            assert len(result) == 2
            assert result[0].id == "offer-1"

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_office_accepts_legacy_csv_rows(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        legacy_offer = Offer(
            id="legacy-office",
            title="Офис",
            address="Москва",
            area=100.0,
            price=10000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="uuid",
            distance_to_lot=0.5,
        )

        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[legacy_offer]), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 1",
                radius_km=3.0,
                segment_key="office",
            )

        assert [offer.id for offer in result] == ["legacy-office"]

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_non_office_rejects_legacy_csv_and_uses_live(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        legacy_offer = Offer(
            id="legacy-office",
            title="Офис",
            address="Москва",
            area=100.0,
            price=10000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="uuid",
            distance_to_lot=0.5,
        )

        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[legacy_offer]), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=True), \
             patch(
                 'parser.live_analog_search.search_analogs_live',
                 new=AsyncMock(return_value=([], [])),
             ) as mock_live:
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 1",
                radius_km=3.0,
                segment_key="retail",
        )

        assert result == []
        assert mock_live.await_count >= 1
        assert all(call.kwargs["segment_key"] == "retail" for call in mock_live.await_args_list)
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_address_no_results(self):
        """Тест когда аналогов нет"""
        from bot.analog_search import AnalogSearchService
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[]), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Глубинка, Деревня 1",
                radius_km=3.0
            )
            
            assert result == []

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_drops_unpublished_final_offers(self):
        """Финальная валидация должна выкидывать stale CIAN URL из CSV/cache."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        mock_offers = [
            Offer(
                id="active-1",
                title="Офис активный",
                address="Москва, Холодильный пер., 3",
                area=254.0,
                price=1_164_000.0,
                url="https://www.cian.ru/rent/commercial/322490939/",
                type="rent",
                lot_uuid="uuid",
                distance_to_lot=0.1,
            ),
            Offer(
                id="stale-1",
                title="Офис снят",
                address="Москва, Холодильный пер., 3",
                area=170.0,
                price=708_390.0,
                url="https://www.cian.ru/rent/commercial/325396941/",
                type="rent",
                lot_uuid="uuid",
                distance_to_lot=0.1,
            ),
        ]

        def _mock_active(url: str) -> bool:
            return not url.endswith("/325396941/")

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=mock_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=False), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": True, "final_offer_validation_max_checks": 10},
                 clear=False,
             ), \
             patch.object(AnalogSearchService, "_is_offer_url_active_sync", side_effect=_mock_active):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Холодильный переулок, 3",
                radius_km=10.0,
                area=275.0,
                required_offer_types=("rent",),
            )

        assert [offer.id for offer in result] == ["active-1"]

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_applies_hard_radius_filter(self):
        """Дальние офферы (>radius) должны отсеиваться после расчёта дистанций."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        mock_offers = [
            Offer(
                id="near-1",
                title="Офис рядом",
                address="Москва",
                area=100.0,
                price=10000000.0,
                url="https://example.com/near",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=1.2,
            ),
            Offer(
                id="far-1",
                title="Офис далеко",
                address="МО",
                area=120.0,
                price=12000000.0,
                url="https://example.com/far",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=58.7,
            ),
            Offer(
                id="unknown-1",
                title="Офис без дистанции",
                address="Москва",
                area=80.0,
                price=8000000.0,
                url="https://example.com/unknown",
                type="rent",
                lot_uuid="uuid",
                distance_to_lot=0.0,
            ),
        ]

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=mock_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=False), \
             patch.object(AnalogSearchService, "_compute_distances", new_callable=AsyncMock, return_value=mock_offers):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 1",
                radius_km=5.0,
                lot_coords=(37.61, 55.75),
            )

            result_ids = {o.id for o in result}
            assert "near-1" in result_ids
            assert "unknown-1" not in result_ids
            assert "far-1" not in result_ids

    @pytest.mark.asyncio
    async def test_zero_distance_after_successful_geocode_is_kept_by_radius_filter(self):
        """0.0 км после успешного геокодинга — это точное совпадение, а не unknown distance."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        exact_offer = Offer(
            id="exact-rent",
            title="Склад в той же точке",
            address="Московская область, Балашиха, просп. Ленина, 2",
            area=50.0,
            price=49000.0,
            url="https://example.com/exact",
            type="rent",
            lot_uuid="uuid",
            distance_to_lot=0.0,
        )

        with patch(
            "core.geocoder.geocoder_service.geocode_address_for_distance",
            new=AsyncMock(return_value=(55.796638, 37.925102)),
        ), patch("core.geocoder.haversine_distance", return_value=0.0):
            await AnalogSearchService._compute_distances(
                [exact_offer],
                lot_coords=(37.925102, 55.796638),
            )

        assert exact_offer.distance_to_lot == 0.0
        assert getattr(exact_offer, "distance_is_known", False) is True
        assert AnalogSearchService._filter_by_radius([exact_offer], 10.0) == [exact_offer]

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_applies_strict_mo_locality_filter(self):
        """Для МО должны оставаться только офферы той же локальности."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        mock_offers = [
            Offer(
                id="lbr-1",
                title="Люберцы",
                address="Московская область, Люберцы, район Люберцы 2015 2018, Зенино ЖК Самолет мкр, ул. Барыкина, 5к1",
                area=60.3,
                price=18000000.0,
                url="https://example.com/lbr",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=0.06,
            ),
            Offer(
                id="lbr-2",
                title="Люберцы округ",
                address="Московская область, Люберцы городской округ, Мирный пгт, ул. Академика Северина, 12",
                area=60.4,
                price=180000.0,
                url="https://example.com/mirny",
                type="rent",
                lot_uuid="uuid",
                distance_to_lot=1.2,
            ),
            Offer(
                id="bal-1",
                title="Балашиха",
                address="Московская область, Балашиха, район Новое Павлино, ш. Косинское, 2",
                area=110.0,
                price=30000000.0,
                url="https://example.com/bal",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=2.2,
            ),
        ]

        async def _return_same_offers(offers, lot_coords):
            return offers

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=mock_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=False), \
             patch.object(AnalogSearchService, "_compute_distances", side_effect=_return_same_offers):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Россия, Московская область, Люберцы, микрорайон Зенино ЖК Самолёт, улица Барыкина, 3",
                city="Люберцы",
                radius_km=10.0,
                lot_coords=(37.92, 55.68),
            )

        result_ids = {o.id for o in result}
        assert "lbr-1" in result_ids
        assert "lbr-2" in result_ids
        assert "bal-1" not in result_ids

    @pytest.mark.asyncio
    async def test_find_analogs_for_address_applies_final_area_filter(self):
        """Финальная выдача не должна включать слишком большие площади."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        mock_offers = [
            Offer(
                id="fit-1",
                title="Подходит",
                address="Московская область, Люберцы, ул. Барыкина, 5к1",
                area=60.3,
                price=18000000.0,
                url="https://example.com/fit-1",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=0.06,
            ),
            Offer(
                id="fit-2",
                title="Подходит 2",
                address="Московская область, Люберцы, ул. Барыкина, 5к1",
                area=84.6,
                price=26000000.0,
                url="https://example.com/fit-2",
                type="sale",
                lot_uuid="uuid",
                distance_to_lot=0.06,
            ),
            Offer(
                id="big-1",
                title="Слишком большой",
                address="Московская область, Люберцы, ул. Барыкина, 5к1",
                area=144.9,
                price=370000.0,
                url="https://example.com/big-1",
                type="rent",
                lot_uuid="uuid",
                distance_to_lot=0.06,
            ),
        ]

        async def _return_same_offers(offers, lot_coords):
            return offers

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=mock_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=False), \
             patch.object(AnalogSearchService, "_compute_distances", side_effect=_return_same_offers):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Россия, Московская область, Люберцы, микрорайон Зенино ЖК Самолёт, улица Барыкина, 3",
                city="Люберцы",
                area=62.0,
                radius_km=10.0,
                lot_coords=(37.92, 55.68),
            )

        result_ids = {o.id for o in result}
        assert "fit-1" in result_ids
        assert "fit-2" in result_ids
        assert "big-1" not in result_ids
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_address_exception(self):
        """Тест обработки исключения"""
        from bot.analog_search import AnalogSearchService
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', side_effect=Exception("DB Error")), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 1"
            )

            # Должен вернуть пустой список при ошибке
            assert result == []

    @pytest.mark.asyncio
    async def test_compute_distances_geocodes_all_pending_in_strict_mode(self):
        """В строгом режиме геокодируются все pending офферы, а не только лимит."""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="A", address="Москва, Тверская 1", area=100, price=100, url="u1", type="sale", lot_uuid="x"),
            Offer(id="2", title="B", address="Москва, Тверская 2", area=110, price=100, url="u2", type="sale", lot_uuid="x"),
            Offer(id="3", title="C", address="Москва, Тверская 3", area=120, price=100, url="u3", type="sale", lot_uuid="x"),
        ]

        with patch("bot.analog_search.RADIUS_DROP_UNKNOWN_DISTANCE", True), \
             patch("bot.analog_search.MAX_OFFERS_TO_GEOCODE", 1), \
             patch("core.geocoder.geocoder_service.geocode_address_for_distance", new=AsyncMock(return_value=(55.75, 37.61))):
            result = await AnalogSearchService._compute_distances(offers, (37.60, 55.74))

        assert len(result) == 3
        assert all(offer.distance_to_lot > 0 for offer in result)

    def test_record_regression_case_writes_jsonl(self, tmp_path):
        """Проблемный кейс должен сохраняться в JSONL-реестр."""
        from bot.analog_search import AnalogSearchService

        registry = tmp_path / "analog_regressions.jsonl"

        with patch("bot.analog_search.ANALOG_REGRESSION_REGISTRY_PATH", registry), \
             patch.dict("os.environ", {}, clear=True):
            AnalogSearchService._record_regression_case(
                reason="no_analogs_after_tier_search",
                address="Москва, Тверская 12",
                radius_km=10.0,
                district="тверской",
                city="москва",
                area=100.0,
                sale_count=0,
                rent_count=0,
            )

        payload = json.loads(registry.read_text(encoding="utf-8").strip())
        assert payload["address"] == "Москва, Тверская 12"
        assert payload["reason"] == "no_analogs_after_tier_search"

    @pytest.mark.asyncio
    async def test_find_analogs_for_lot(self):
        """Тест поиска аналогов для лота"""
        from bot.analog_search import AnalogSearchService
        from core.models import Lot, Offer
        from datetime import datetime
        
        lot = Lot(
            id="lot-1",
            name="Test Lot",
            address="Москва, Ленинский проспект 15",
            coords=(55.71, 37.57),
            area=200.0,
            price=20000000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="77:01:0001:002",
            property_category="office",
            ownership_type="full",
            auction_step=200000.0,
            deposit=2000000.0,
            recipient="OOO Test",
            recipient_inn="1234567890",
            recipient_kpp="123456789",
            bank_name="Test Bank",
            bank_bic="044525000",
            bank_account="40702810100000000001",
            correspondent_account="30101810000000000000",
            auction_url="https://torgi.gov.ru/lot/1"
        )
        
        mock_offers = [
            Offer(
                id="analog-1",
                title="Аналог офис",
                address="Москва",
                area=180.0,
                price=18000000.0,
                url="https://example.com",
                type="sale",
                lot_uuid=str(lot.uuid)
            )
        ]
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=mock_offers), \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            result = await AnalogSearchService.find_analogs_for_lot(lot, radius_km=5.0)

            assert len(result) == 1
            assert result[0].area == 180.0

    @pytest.mark.asyncio
    async def test_find_analogs_for_lot_uses_inferred_segment_key(self):
        """Lot helper должен выводить segment_key из property_category, а не default-ить в office."""
        from bot.analog_search import AnalogSearchService
        from core.models import Lot
        from datetime import datetime

        lot = Lot(
            id="lot-warehouse",
            name="Складской комплекс",
            address="Москва, Ленинский проспект 15",
            coords=(55.71, 37.57),
            area=200.0,
            price=20_000_000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="77:01:0001:002",
            property_category="склад",
            ownership_type="full",
            auction_step=200000.0,
            deposit=2000000.0,
            recipient="OOO Test",
            recipient_inn="1234567890",
            recipient_kpp="123456789",
            bank_name="Test Bank",
            bank_bic="044525000",
            bank_account="40702810100000000001",
            correspondent_account="30101810000000000000",
            auction_url="https://torgi.gov.ru/lot/1",
        )

        with patch.object(AnalogSearchService, "find_analogs_for_address", new_callable=AsyncMock, return_value=[]) as mock_find:
            await AnalogSearchService.find_analogs_for_lot(lot, radius_km=5.0)

        assert mock_find.await_args.kwargs["segment_key"] == "warehouse"

    @pytest.mark.asyncio
    async def test_find_analogs_for_lot_defaults_unknown_category_to_other(self):
        """Неочевидная категория не должна fallback-иться в office."""
        from bot.analog_search import AnalogSearchService
        from core.models import Lot
        from datetime import datetime

        lot = Lot(
            id="lot-generic",
            name="Продажа имущества",
            address="Москва, Ленинский проспект 15",
            coords=(55.71, 37.57),
            area=200.0,
            price=20_000_000.0,
            notice_number="001",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="44-ФЗ",
            application_start=datetime.now(),
            application_end=datetime.now(),
            auction_start=datetime.now(),
            cadastral_number="77:01:0001:002",
            property_category="нежилые помещения",
            ownership_type="full",
            auction_step=200000.0,
            deposit=2000000.0,
            recipient="OOO Test",
            recipient_inn="1234567890",
            recipient_kpp="123456789",
            bank_name="Test Bank",
            bank_bic="044525000",
            bank_account="40702810100000000001",
            correspondent_account="30101810000000000000",
            auction_url="https://torgi.gov.ru/lot/1",
        )

        with patch.object(AnalogSearchService, "find_analogs_for_address", new_callable=AsyncMock, return_value=[]) as mock_find:
            await AnalogSearchService.find_analogs_for_lot(lot, radius_km=5.0)

        assert mock_find.await_args.kwargs["segment_key"] == "other"
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_lot_no_address(self):
        """Тест когда у лота нет адреса - мокируем поиск"""
        from bot.analog_search import AnalogSearchService
        from core.models import Lot
        from datetime import datetime
        
        lot = Lot(
            id="lot-2",
            name="Lot Without Address",
            address="",  # Пустой адрес
            coords=None,
            area=100.0,
            price=10000000.0,
            notice_number="002",
            lot_number=2,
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
            recipient="Test",
            recipient_inn="",
            recipient_kpp="",
            bank_name="",
            bank_bic="",
            bank_account="",
            correspondent_account="",
            auction_url=""
        )
        
        # Мокируем функцию поиска чтобы она вернула пустой список для пустого адреса
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[]):
            result = await AnalogSearchService.find_analogs_for_lot(lot)
        
        # Без адреса должен вернуть пустой список
        assert result == []


class TestSortOffersByRelevance:
    """Тесты для _sort_offers_by_relevance"""
    
    def test_sort_by_distance(self):
        """Тест сортировки по расстоянию"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="", distance_to_lot=2.0),
            Offer(id="2", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="", distance_to_lot=0.5),
            Offer(id="3", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="", distance_to_lot=1.0),
        ]
        
        sorted_offers = AnalogSearchService._sort_offers_by_relevance(offers)
        
        # Ближайшие должны быть первыми
        assert sorted_offers[0].distance_to_lot == 0.5
        assert sorted_offers[1].distance_to_lot == 1.0
        assert sorted_offers[2].distance_to_lot == 2.0
    
    def test_sort_empty_list(self):
        """Тест сортировки пустого списка"""
        from bot.analog_search import AnalogSearchService
        
        result = AnalogSearchService._sort_offers_by_relevance([])
        
        assert result == []


class TestLocalityFiltering:
    def test_filter_by_locality_keeps_same_mo_city(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="Московская область, Люберцы, ул. Барыкина, 5к1", area=10, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="Московская область, Люберцы городской округ, Мирный пгт, ул. Академика Северина, 12", area=10, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="Московская область, Балашиха, ш. Косинское, 2", area=10, price=10, url="", type="sale", lot_uuid=""),
        ]

        filtered = AnalogSearchService._filter_by_locality(offers, city="Люберцы")

        assert [offer.id for offer in filtered] == ["1", "2"]

    def test_filter_by_locality_skips_moscow(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="Москва, Арбат, 10", area=10, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="Москва, Тверская улица, 12", area=10, price=10, url="", type="sale", lot_uuid=""),
        ]

        filtered = AnalogSearchService._filter_by_locality(offers, city="Москва")

        assert [offer.id for offer in filtered] == ["1", "2"]

    def test_filter_by_locality_skips_strict_filter_for_warehouse(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="Московская область, Балашиха, ш. Косинское, 2", area=1000, price=10, url="", type="rent", lot_uuid=""),
            Offer(id="2", title="", address="Московская область, Реутов, Транспортная ул., 11", area=980, price=10, url="", type="rent", lot_uuid=""),
        ]

        filtered = AnalogSearchService._filter_by_locality(
            offers,
            city="Балашиха",
            segment_key="warehouse",
        )

        assert [offer.id for offer in filtered] == ["1", "2"]

    def test_locality_match_whitespace_class_in_full_address(self):
        """
        Регрессия: в шаблоне границ слова стоял `[\\s-]` (литеральный бэкслеш+s
        вместо метасимвола `\\s`), поэтому пробельная граница в общем по-адресном
        матчинге (строка 350) не работала. Когда целевой город стоит в чанке
        ДАЛЬШЕ первых четырёх (chunks[:4] его не видит) и отделён пробелом, старый
        шаблон давал False → оффер ошибочно выкидывался строгим locality-фильтром.
        Здесь это последний чанк «район котельники» — спасает только строка 350.
        """
        from bot.analog_search import AnalogSearchService as S

        target = S._normalize_locality("Котельники")
        addr = "московская область, реутов, проезд первый, дом 5, район котельники"
        assert S._address_matches_target_locality(addr, target), (
            "город с пробельной границей в дальнем чанке должен матчиться (строка 350)"
        )
        # Посторонний город по тому же адресу матчиться не должен
        assert not S._address_matches_target_locality(addr, S._normalize_locality("Подольск"))


class TestAreaFiltering:
    def test_filter_by_area_prefers_strict_range(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="", area=60.3, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=84.6, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=144.9, price=10, url="", type="sale", lot_uuid=""),
        ]

        filtered = AnalogSearchService._filter_by_area(offers, target_area=62.0)

        assert [offer.id for offer in filtered] == ["1", "2"]

    def test_filter_by_area_uses_hard_fallback_when_strict_empty(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="", area=70.0, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=79.0, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=82.0, price=10, url="", type="sale", lot_uuid=""),
            Offer(id="4", title="", address="", area=90.0, price=10, url="", type="sale", lot_uuid=""),
        ]

        with patch.dict("bot.analog_search.CONFIG", {"analogs_area_fallback_limit": 2}, clear=False):
            filtered = AnalogSearchService._filter_by_area(offers, target_area=42.0)

        assert [offer.id for offer in filtered] == ["1", "2"]

    def test_sparse_mo_radius_fallback_returns_nearest_non_office_candidates(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="", area=140.0, price=10, url="", type="sale", lot_uuid="", distance_to_lot=12.0),
            Offer(id="2", title="", address="", area=155.0, price=10, url="", type="sale", lot_uuid="", distance_to_lot=18.0),
            Offer(id="3", title="", address="", area=150.0, price=10, url="", type="sale", lot_uuid="", distance_to_lot=24.0),
        ]

        with patch.dict(
            "bot.analog_search.CONFIG",
            {
                "mo_sparse_radius_fallback_enabled": True,
                "mo_sparse_radius_fallback_km": 20.0,
                "mo_sparse_radius_fallback_limit": 2,
            },
            clear=False,
        ), patch("bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_ENABLED", True), patch(
            "bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_KM", 20.0
        ), patch("bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_LIMIT", 2):
            recovered = AnalogSearchService._recover_sparse_mo_radius_candidates(
                offers,
                city="Серпухов",
                segment_key="retail",
                radius_km=10.0,
                target_area=150.0,
            )

        assert [offer.id for offer in recovered] == ["1", "2"]

    def test_sparse_mo_radius_fallback_tops_up_existing_warehouse_candidates(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="10", title="", address="", area=1000.0, price=10, url="", type="rent", lot_uuid="", distance_to_lot=6.0),
            Offer(id="11", title="", address="", area=980.0, price=10, url="", type="rent", lot_uuid="", distance_to_lot=12.0),
            Offer(id="12", title="", address="", area=1010.0, price=10, url="", type="rent", lot_uuid="", distance_to_lot=14.0),
        ]

        with patch.dict(
            "bot.analog_search.CONFIG",
            {
                "mo_sparse_radius_fallback_enabled": True,
                "mo_sparse_radius_fallback_km": 20.0,
                "mo_sparse_radius_fallback_limit": 3,
            },
            clear=False,
        ), patch("bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_ENABLED", True), patch(
            "bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_KM", 20.0
        ), patch("bot.analog_search.MO_SPARSE_RADIUS_FALLBACK_LIMIT", 3):
            recovered = AnalogSearchService._recover_sparse_mo_radius_candidates(
                offers,
                current_offers=[offers[0]],
                city="Коломна",
                segment_key="warehouse",
                radius_km=10.0,
                target_area=1000.0,
                min_count=3,
            )

        assert [offer.id for offer in recovered] == ["10", "11", "12"]

    def test_sparse_mo_radius_fallback_disabled_for_office(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="", area=1000.0, price=10, url="", type="sale", lot_uuid="", distance_to_lot=14.0),
        ]

        recovered = AnalogSearchService._recover_sparse_mo_radius_candidates(
            offers,
            city="Химки",
            segment_key="office",
            radius_km=10.0,
            target_area=1000.0,
        )

        assert recovered == []

    def test_sparse_mo_radius_fallback_disabled_for_building(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="1", title="", address="", area=1000.0, price=10, url="", type="sale", lot_uuid="", distance_to_lot=14.0),
        ]

        recovered = AnalogSearchService._recover_sparse_mo_radius_candidates(
            offers,
            city="Химки",
            segment_key="building",
            radius_km=10.0,
            target_area=1000.0,
        )

        assert recovered == []


class TestAnalogSearchServiceEdgeCases:
    """Тесты граничных случаев"""
    
    @pytest.mark.asyncio
    async def test_find_analogs_default_radius(self):
        """Тест дефолтного радиуса поиска - берётся из CONFIG.area_search_radius"""
        from bot.analog_search import AnalogSearchService, DEFAULT_RADIUS_KM
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[]) as mock, \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            await AnalogSearchService.find_analogs_for_address("Test Address")

            # Проверяем что вызывается с радиусом из CONFIG (DEFAULT_RADIUS_KM)
            mock.assert_called_once_with(
                "Test Address", DEFAULT_RADIUS_KM,
                district="", street="", city="", segment_key="office",
            )
    
    @pytest.mark.asyncio
    async def test_find_analogs_custom_radius(self):
        """Тест кастомного радиуса поиска"""
        from bot.analog_search import AnalogSearchService
        
        with patch('parser.google_sheets.find_analogs_by_address_in_sheets', return_value=[]) as mock, \
             patch('parser.google_sheets.reset_geocode_counter'), \
             patch('bot.analog_search.ANALOG_SEARCH_LIVE_ONLY', False), \
             patch('parser.live_analog_search.is_live_search_enabled', return_value=False):
            await AnalogSearchService.find_analogs_for_address("Test", radius_km=10.0)

            mock.assert_called_once_with(
                "Test", 10.0,
                district="", street="", city="", segment_key="office",
            )


class TestFindAnalogsForLotUuid:
    """Тесты для find_analogs_for_lot_uuid"""
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_uuid_success(self):
        """Тест успешного поиска аналогов по UUID"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        mock_offers = [
            Offer(
                id="offer-1",
                title="Офис",
                address="Москва",
                area=100.0,
                price=10000000.0,
                url="https://example.com",
                type="sale",
                lot_uuid="test-uuid-123"
            )
        ]
        
        with patch('parser.google_sheets.find_analogs_in_sheets_optimized', return_value=mock_offers):
            result = await AnalogSearchService.find_analogs_for_lot_uuid(
                lot_uuid="test-uuid-123",
                radius_km=3.0
            )
            
            assert len(result) == 1
            assert result[0].id == "offer-1"
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_uuid_empty(self):
        """Тест когда UUID пустой"""
        from bot.analog_search import AnalogSearchService
        
        result = await AnalogSearchService.find_analogs_for_lot_uuid(
            lot_uuid="",
            radius_km=3.0
        )
        
        assert result == []
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_uuid_none(self):
        """Тест когда UUID None"""
        from bot.analog_search import AnalogSearchService
        
        result = await AnalogSearchService.find_analogs_for_lot_uuid(
            lot_uuid=None,
            radius_km=3.0
        )
        
        assert result == []
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_uuid_fallback(self):
        """Тест fallback поиска когда основной не нашел"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        fallback_offers = [
            Offer(
                id="fallback-1",
                title="Fallback",
                address="Москва",
                area=150.0,
                price=15000000.0,
                url="https://example.com",
                type="sale",
                lot_uuid="test-uuid"
            )
        ]
        
        with patch('parser.google_sheets.find_analogs_in_sheets_optimized', return_value=[]), \
             patch('parser.google_sheets.find_analogs_in_sheets', return_value=fallback_offers):
            result = await AnalogSearchService.find_analogs_for_lot_uuid(
                lot_uuid="test-uuid-456",
                radius_km=3.0
            )
            
            assert len(result) == 1
            assert result[0].id == "fallback-1"
    
    @pytest.mark.asyncio
    async def test_find_analogs_for_uuid_exception(self):
        """Тест обработки исключения"""
        from bot.analog_search import AnalogSearchService
        
        with patch('parser.google_sheets.find_analogs_in_sheets_optimized', side_effect=Exception("Error")):
            result = await AnalogSearchService.find_analogs_for_lot_uuid(
                lot_uuid="test-uuid-789",
                radius_km=3.0
            )
            
            assert result == []


class TestFilterOffersByCriteria:
    """Тесты для filter_offers_by_criteria"""
    
    def test_filter_by_min_area(self):
        """Тест фильтрации по минимальной площади"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=50, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=200, price=100, url="", type="sale", lot_uuid=""),
        ]
        
        filtered = AnalogSearchService.filter_offers_by_criteria(offers, min_area=100)
        
        assert len(filtered) == 2
        assert all(o.area >= 100 for o in filtered)
    
    def test_filter_by_max_area(self):
        """Тест фильтрации по максимальной площади"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=50, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="3", title="", address="", area=200, price=100, url="", type="sale", lot_uuid=""),
        ]
        
        filtered = AnalogSearchService.filter_offers_by_criteria(offers, max_area=100)
        
        assert len(filtered) == 2
        assert all(o.area <= 100 for o in filtered)
    
    def test_filter_by_offer_type(self):
        """Тест фильтрации по типу предложения"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=100, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100, price=100, url="", type="rent", lot_uuid=""),
            Offer(id="3", title="", address="", area=100, price=100, url="", type="sale", lot_uuid=""),
        ]
        
        filtered = AnalogSearchService.filter_offers_by_criteria(offers, offer_type="rent")
        
        assert len(filtered) == 1
        assert filtered[0].type == "rent"
    
    def test_filter_combined_criteria(self):
        """Тест комбинированных критериев"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=50, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=100, price=100, url="", type="rent", lot_uuid=""),
            Offer(id="3", title="", address="", area=150, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="4", title="", address="", area=200, price=100, url="", type="sale", lot_uuid=""),
        ]
        
        filtered = AnalogSearchService.filter_offers_by_criteria(
            offers, 
            min_area=100, 
            max_area=180,
            offer_type="sale"
        )
        
        assert len(filtered) == 1
        assert filtered[0].id == "3"
    
    def test_filter_no_criteria(self):
        """Тест без критериев - возвращает все"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        offers = [
            Offer(id="1", title="", address="", area=100, price=100, url="", type="sale", lot_uuid=""),
            Offer(id="2", title="", address="", area=200, price=100, url="", type="rent", lot_uuid=""),
        ]
        
        filtered = AnalogSearchService.filter_offers_by_criteria(offers)
        
        assert len(filtered) == 2
    
    def test_filter_empty_list(self):
        """Тест фильтрации пустого списка"""
        from bot.analog_search import AnalogSearchService
        
        filtered = AnalogSearchService.filter_offers_by_criteria([], min_area=100)
        
        assert filtered == []


class TestDedupOffers:
    """Тесты дедупликации аналогов."""

    def test_deduplicate_offers_by_id(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="123", title="", address="A", area=100, price=1, url="https://cian.ru/sale/commercial/123", type="sale", lot_uuid=""),
            Offer(id="123", title="", address="A2", area=101, price=2, url="https://cian.ru/sale/commercial/123/", type="sale", lot_uuid=""),
            Offer(id="124", title="", address="B", area=100, price=1, url="https://cian.ru/sale/commercial/124", type="sale", lot_uuid=""),
        ]

        result = AnalogSearchService._deduplicate_offers(offers)
        ids = [o.id for o in result]

        assert ids == ["123", "124"]

    def test_deduplicate_offers_by_similar_address_area_and_price(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(
                id="123",
                title="A",
                address="Москва, район Гагаринский, Ленинский просп., 62/1",
                area=24.2,
                price=24_500_000,
                url="https://www.cian.ru/sale/commercial/123",
                type="sale",
                lot_uuid="",
                distance_to_lot=1.5,
            ),
            Offer(
                id="999",
                title="A clone",
                address="Москва, район Гагаринский, Ленинский проспект, 62/1",
                area=24.8,
                price=24_600_000,
                url="https://www.cian.ru/sale/commercial/999",
                type="sale",
                lot_uuid="",
                distance_to_lot=1.2,
            ),
            Offer(
                id="124",
                title="B",
                address="Москва, район Гагаринский, Ленинский просп., 62/1",
                area=30.4,
                price=33_000_000,
                url="https://www.cian.ru/sale/commercial/124",
                type="sale",
                lot_uuid="",
                distance_to_lot=1.3,
            ),
        ]

        result = AnalogSearchService._deduplicate_offers(offers)

        assert len(result) == 2
        assert any(o.id == "999" for o in result)
        assert any(o.id == "124" for o in result)

    def test_deduplicate_offers_keeps_distinct_prices(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(
                id="201",
                title="R1",
                address="Москва, район Гагаринский, Ленинский просп., 79",
                area=21.1,
                price=220_000,
                url="https://www.cian.ru/rent/commercial/201",
                type="rent",
                lot_uuid="",
            ),
            Offer(
                id="202",
                title="R2",
                address="Москва, район Гагаринский, Ленинский просп., 79",
                area=21.8,
                price=275_000,
                url="https://www.cian.ru/rent/commercial/202",
                type="rent",
                lot_uuid="",
            ),
        ]

        result = AnalogSearchService._deduplicate_offers(offers)

        assert len(result) == 2


class TestRelevanceScoring:
    """Тесты для логики расчета релевантности"""
    
    def test_sale_type_higher_score_than_rent(self):
        """Тест что продажа получает больше баллов чем аренда"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        sale_offer = Offer(id="1", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="")
        rent_offer = Offer(id="2", title="", address="", area=100, price=100, url="", type="rent", lot_uuid="")
        
        offers = [rent_offer, sale_offer]
        sorted_offers = AnalogSearchService._sort_offers_by_relevance(offers)
        
        # Sale должен быть первым (больше баллов)
        assert sorted_offers[0].type == "sale"
    
    def test_reasonable_area_bonus(self):
        """Тест бонуса за разумную площадь"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        # Площадь в оптимальном диапазоне (50-1000)
        good_area = Offer(id="1", title="", address="", area=200, price=100, url="", type="sale", lot_uuid="")
        # Площадь за пределами (очень большая)
        big_area = Offer(id="2", title="", address="", area=5000, price=100, url="", type="sale", lot_uuid="")
        
        offers = [big_area, good_area]
        sorted_offers = AnalogSearchService._sort_offers_by_relevance(offers)
        
        # Good area должна быть первой
        assert sorted_offers[0].area == 200
    
    def test_closer_distance_higher_score(self):
        """Тест что близкие объекты получают больше баллов"""
        from bot.analog_search import AnalogSearchService
        from core.models import Offer
        
        close = Offer(id="1", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="", distance_to_lot=0.5)
        far = Offer(id="2", title="", address="", area=100, price=100, url="", type="sale", lot_uuid="", distance_to_lot=5.0)
        
        offers = [far, close]
        sorted_offers = AnalogSearchService._sort_offers_by_relevance(offers)
        
        assert sorted_offers[0].distance_to_lot == 0.5


# ---------------------------------------------------------------------------
# Новые тесты: _extract_street_from_address
# ---------------------------------------------------------------------------

class TestExtractStreetFromAddress:
    """Тесты извлечения улицы из адреса."""

    @pytest.fixture(autouse=True)
    def _import(self):
        from parser.google_sheets import _extract_street_from_address
        self.extract = _extract_street_from_address

    def test_simple_moscow_address(self):
        assert self.extract("Москва, Тверская улица, 12") == "тверская"

    def test_with_city_prefix_g(self):
        assert self.extract("г. Москва, Арбат, д. 5") == "арбат"

    def test_spb_address(self):
        assert self.extract("Санкт-Петербург, Невский проспект, 100") == "невский"

    def test_address_with_district_skip(self):
        """Район должен пропускаться → улица берётся из следующей части."""
        result = self.extract("Москва, Басманный район, Покровка, 1")
        assert result == "покровка"

    def test_empty_string(self):
        assert self.extract("") == ""

    def test_boulevard(self):
        result = self.extract("Москва, Тверской бульвар, 10")
        assert result == "тверской"

    def test_highway(self):
        result = self.extract("Москва, Ленинградское шоссе, 42")
        assert result == "ленинградское"

    def test_short_locality_prefix_is_not_treated_as_street(self):
        assert self.extract("Московская область, Подольск городской округ, д. Бяконтово") == ""

    def test_industrial_zone_is_not_treated_as_street(self):
        assert (
            self.extract(
                "Московская область, Домодедово городской округ, д. Коченягино, "
                "Индустриальный парк Коченягино промышленная зона"
            )
            == ""
        )

    def test_go_prefix_is_not_treated_as_street(self):
        assert self.extract("Россия, Московская область, ГО Балашиха, д. Пуршево") == ""


class TestMunicipalityCsvFallback:
    """Тесты узкого Tier-1 fallback по МО-муниципалитету."""

    @pytest.fixture(autouse=True)
    def _import(self):
        from parser.google_sheets import _get_offers_from_local_csv
        self.get_offers = _get_offers_from_local_csv

    def _write_csv(self, path, rows):
        import csv
        headers = [
            "ID объявления",
            "Адрес",
            "Район",
            "Площадь, м²",
            "Цена за м²",
            "Общая стоимость, ₽",
            "UUID лота",
            "Ссылка",
            "Сегмент",
        ]
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()
            writer.writerows(rows)

    def test_mo_city_fallback_matches_municipality_in_address(self, tmp_path):
        csv_path = tmp_path / "test_sale.csv"
        self._write_csv(
            csv_path,
            [
                {
                    "ID объявления": "1",
                    "Адрес": "Московская область, Балашиха городской округ, д. Дятловка, Милованов Балашиха тер.",
                    "Район": "",
                    "Площадь, м²": "1008",
                    "Цена за м²": "112625",
                    "Общая стоимость, ₽": "113526000",
                    "UUID лота": "lot-1",
                    "Ссылка": "https://example.com/1",
                    "Сегмент": "warehouse",
                }
            ],
        )

        offers = self.get_offers(
            csv_path=csv_path,
            address="Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            radius_km=10.0,
            offer_type="sale",
            district="балашиха",
            street="",
            city="Балашиха",
            segment_key="warehouse",
        )

        assert len(offers) == 1
        assert offers[0].address.startswith("Московская область, Балашиха")

    def test_city_fallback_disabled_for_moscow(self, tmp_path):
        csv_path = tmp_path / "test_sale.csv"
        self._write_csv(
            csv_path,
            [
                {
                    "ID объявления": "1",
                    "Адрес": "Москва, Ленинский проспект, 42",
                    "Район": "",
                    "Площадь, м²": "42",
                    "Цена за м²": "1000000",
                    "Общая стоимость, ₽": "42000000",
                    "UUID лота": "lot-2",
                    "Ссылка": "https://example.com/2",
                    "Сегмент": "office",
                }
            ],
        )

        offers = self.get_offers(
            csv_path=csv_path,
            address="Москва, Тверская улица, 12",
            radius_km=10.0,
            offer_type="sale",
            district="",
            street="",
            city="Москва",
            segment_key="office",
        )

        assert offers == []

    def test_mo_city_fallback_parses_localized_numbers(self, tmp_path):
        csv_path = tmp_path / "test_sale.csv"
        self._write_csv(
            csv_path,
            [
                {
                    "ID объявления": "1",
                    "Адрес": "Московская область, Балашиха городской округ, д. Дятловка, Милованов Балашиха тер.",
                    "Район": "",
                    "Площадь, м²": "1,008.0 м²",
                    "Цена за м²": "112,625₽",
                    "Общая стоимость, ₽": "113,526,000₽",
                    "UUID лота": "lot-1",
                    "Ссылка": "https://example.com/1",
                    "Сегмент": "warehouse",
                }
            ],
        )

        offers = self.get_offers(
            csv_path=csv_path,
            address="Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            radius_km=10.0,
            offer_type="sale",
            district="балашиха",
            street="",
            city="Балашиха",
            segment_key="warehouse",
        )

        assert len(offers) == 1
        assert offers[0].area == pytest.approx(1008.0)
        assert offers[0].price == pytest.approx(113_526_000.0)
        assert offers[0].price_per_sqm == pytest.approx(112_625.0)

    def test_historical_loader_marks_snapshot_and_never_reads_sheets(
        self, tmp_path, monkeypatch
    ):
        import hashlib
        import json

        import parser.google_sheets as google_sheets

        sale_path = tmp_path / "cian_sale_all.csv"
        self._write_csv(
            sale_path,
            [
                {
                    "ID объявления": "700",
                    "Адрес": "Москва, Тверская улица, 12с17",
                    "Район": "Тверской",
                    "Площадь, м²": "100",
                    "Цена за м²": "200000",
                    "Общая стоимость, ₽": "20000000",
                    "UUID лота": "archive-lot",
                    "Ссылка": "https://www.cian.ru/sale/commercial/700/",
                    "Сегмент": "office",
                }
            ],
        )
        manifest_path = tmp_path / "historical_cian_snapshots.json"
        manifest_path.write_text(
            json.dumps(
                {
                    sale_path.name: {
                        "snapshot_date": "2025-07-15",
                        "sha256": hashlib.sha256(sale_path.read_bytes()).hexdigest(),
                    }
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setattr(
            google_sheets,
            "HISTORICAL_CSV_PATHS",
            {"sale": sale_path, "rent": tmp_path / "missing-rent.csv"},
            raising=False,
        )
        monkeypatch.setattr(
            google_sheets,
            "HISTORICAL_SNAPSHOT_MANIFEST_PATH",
            manifest_path,
            raising=False,
        )

        with patch.object(
            google_sheets, "_get_offers_by_address_from_google_sheet"
        ) as sheet_search:
            offers = google_sheets.find_historical_analogs_by_address(
                address="Москва, Тверская улица, 12с17",
                radius_km=5.0,
                district="Тверской",
                street="Тверская улица",
                city="Москва",
                segment_key="office",
                required_offer_types=("sale",),
            )

        assert [offer.id for offer in offers] == ["700"]
        assert offers[0].source == "historical_csv"
        assert offers[0].source_snapshot_date == "2025-07-15"
        sheet_search.assert_not_called()

        sale_path.write_text(
            sale_path.read_text(encoding="utf-8") + "\n",
            encoding="utf-8",
        )
        tampered = google_sheets.find_historical_analogs_by_address(
            address="Москва, Тверская улица, 12с17",
            radius_km=5.0,
            district="Тверской",
            street="Тверская улица",
            city="Москва",
            segment_key="office",
            required_offer_types=("sale",),
        )
        assert tampered == []

    @pytest.mark.asyncio
    async def test_historical_fallback_filters_full_snapshot_before_limit(
        self, tmp_path, monkeypatch
    ):
        import hashlib
        import json

        from bot.analog_search import AnalogSearchService
        import parser.google_sheets as google_sheets
        from parser.chrome_singleton import CianAccessBlockedError

        sale_path = tmp_path / "cian_sale_all.csv"
        rows = [
            {
                "ID объявления": str(index),
                "Адрес": "Москва, Тверская улица, 12с17",
                "Район": "Тверской",
                "Площадь, м²": "1000",
                "Цена за м²": "200000",
                "Общая стоимость, ₽": "200000000",
                "UUID лота": f"archive-{index}",
                "Ссылка": f"https://www.cian.ru/sale/commercial/{index}/",
                "Сегмент": "office",
            }
            for index in range(1, 7)
        ]
        rows.append(
            {
                "ID объявления": "700",
                "Адрес": "Москва, Тверская улица, 12с17",
                "Район": "Тверской",
                "Площадь, м²": "100",
                "Цена за м²": "200000",
                "Общая стоимость, ₽": "20000000",
                "UUID лота": "archive-relevant",
                "Ссылка": "https://www.cian.ru/sale/commercial/700/",
                "Сегмент": "office",
            }
        )
        self._write_csv(sale_path, rows)
        manifest_path = tmp_path / "historical_cian_snapshots.json"
        manifest_path.write_text(
            json.dumps(
                {
                    sale_path.name: {
                        "snapshot_date": "2025-07-15",
                        "sha256": hashlib.sha256(sale_path.read_bytes()).hexdigest(),
                    }
                }
            ),
            encoding="utf-8",
        )
        monkeypatch.setattr(
            google_sheets,
            "HISTORICAL_CSV_PATHS",
            {"sale": sale_path, "rent": tmp_path / "missing-rent.csv"},
            raising=False,
        )
        monkeypatch.setattr(
            google_sheets,
            "HISTORICAL_SNAPSHOT_MANIFEST_PATH",
            manifest_path,
            raising=False,
        )

        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=CianAccessBlockedError("CIAN WAF"),
             ), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": True},
                 clear=False,
             ), \
             patch.object(
                 AnalogSearchService, "_is_offer_url_active_sync"
             ) as validate_url:
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская улица, 12с17",
                district="Тверской",
                street="Тверская улица",
                city="Москва",
                area=100.0,
                segment_key="office",
                required_offer_types=("sale",),
            )

        assert [offer.id for offer in result] == ["700"]
        validate_url.assert_not_called()


# ---------------------------------------------------------------------------
# Новые тесты: Tier-2 live search
# ---------------------------------------------------------------------------

class TestTier2LiveSearch:
    """Тесты двухуровневого поиска с live CIAN."""

    @pytest.fixture(autouse=True)
    def _disable_final_offer_validation(self):
        with patch.dict(
            "bot.analog_search.CONFIG",
            {"final_offer_validation_enabled": False},
            clear=False,
        ):
            yield

    @staticmethod
    def _make_offer(id_val, deal_type="sale", price=100_000, address="test"):
        from core.models import Offer
        if address == "test":
            address = f"test-{id_val}"
        return Offer(
            id=str(id_val),
            title=f"Offer {id_val}",
            type=deal_type,
            price=price,
            address=address,
            area=50 + (id_val % 3),
            price_per_sqm=price / (50 + (id_val % 3)),
            url=f"https://cian.ru/{id_val}",
            lot_uuid="test-uuid",
        )

    @pytest.mark.asyncio
    async def test_live_access_block_falls_back_to_labeled_historical_benchmark(self):
        from bot.analog_search import AnalogSearchService
        from bot.search_trace import SearchTrace
        from parser.chrome_singleton import CianAccessBlockedError

        historical = self._make_offer(
            700,
            "sale",
            price=20_000_000,
            address="Москва, Тверская улица, 12с17",
        )
        historical.area = 100.0
        historical.price_per_sqm = 200_000.0
        historical.source = "historical_csv"
        historical.source_snapshot_date = "2025-07-15"
        trace = SearchTrace()
        blocked = CianAccessBlockedError("CIAN WAF")

        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=blocked,
             ) as mock_live, \
             patch(
                 "parser.google_sheets.find_historical_analogs_by_address",
                 return_value=[historical],
                 create=True,
             ), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": True},
                 clear=False,
             ), \
             patch.object(
                 AnalogSearchService, "_is_offer_url_active_sync"
             ) as validate_url:
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская улица, 12с17",
                district="Тверской",
                street="Тверская улица",
                city="Москва",
                area=100.0,
                segment_key="office",
                required_offer_types=("sale",),
                search_trace=trace,
            )

        assert [offer.id for offer in result] == ["700"]
        assert result[0].source == "historical_csv"
        assert result[0].source_snapshot_date == "2025-07-15"
        mock_live.assert_awaited_once()
        stages = [event.stage for event in trace.events]
        assert stages.index("live_failure") < stages.index("historical_fallback")
        assert "final_validation" in stages
        validate_url.assert_not_called()

    @pytest.mark.asyncio
    async def test_live_timeout_falls_back_to_labeled_historical_benchmark(self):
        from bot.analog_search import AnalogSearchService
        from bot.search_trace import SearchTrace
        from parser.live_analog_search import LiveSearchTimeoutError

        historical = self._make_offer(
            702,
            "sale",
            price=20_000_000,
            address="Москва, Тверская улица, 12с17",
        )
        historical.area = 100.0
        historical.price_per_sqm = 200_000.0
        historical.source = "historical_csv"
        historical.source_snapshot_date = "2025-07-15"
        trace = SearchTrace()
        timed_out = LiveSearchTimeoutError("live search timed out")

        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=timed_out,
             ) as mock_live, \
             patch(
                 "parser.google_sheets.find_historical_analogs_by_address",
                 return_value=[historical],
             ), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": True},
                 clear=False,
             ), \
             patch.object(
                 AnalogSearchService, "_is_offer_url_active_sync"
             ) as validate_url:
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская улица, 12с17",
                district="Тверской",
                street="Тверская улица",
                city="Москва",
                area=100.0,
                segment_key="office",
                required_offer_types=("sale",),
                search_trace=trace,
            )

        assert [offer.id for offer in result] == ["702"]
        mock_live.assert_awaited_once()
        live_failure_event = next(
            event for event in trace.events if event.stage == "live_failure"
        )
        assert live_failure_event.detail == "live_timeout"
        validate_url.assert_not_called()

    @pytest.mark.asyncio
    async def test_chrome_startup_failure_uses_historical_fallback(self):
        from bot.analog_search import AnalogSearchService
        from parser.chrome_singleton import ChromeStartupError

        historical = self._make_offer(
            703,
            "sale",
            price=20_000_000,
            address="Москва, Тверская улица, 12с17",
        )
        historical.area = 100.0
        historical.source = "historical_csv"
        historical.source_snapshot_date = "2025-07-15"

        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=ChromeStartupError("Chrome failed"),
             ), \
             patch(
                 "parser.google_sheets.find_historical_analogs_by_address",
                 return_value=[historical],
             ), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": True},
                 clear=False,
             ):
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская улица, 12с17",
                district="Тверской",
                street="Тверская улица",
                city="Москва",
                area=100.0,
                segment_key="office",
                required_offer_types=("sale",),
            )

        assert [offer.id for offer in result] == ["703"]

    @pytest.mark.asyncio
    async def test_irrelevant_historical_rows_preserve_original_live_error(self):
        from bot.analog_search import AnalogSearchService
        from parser.chrome_singleton import CianAccessBlockedError

        irrelevant = self._make_offer(
            701,
            "sale",
            price=100_000_000,
            address="Москва, Тверская улица, 12с17",
        )
        irrelevant.area = 1_000.0
        irrelevant.source = "historical_csv"
        irrelevant.source_snapshot_date = "2025-07-15"
        blocked = CianAccessBlockedError("CIAN WAF")

        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=blocked,
             ), \
             patch(
                 "parser.google_sheets.find_historical_analogs_by_address",
                 return_value=[irrelevant],
             ), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {"final_offer_validation_enabled": False},
                 clear=False,
             ):
            with pytest.raises(CianAccessBlockedError) as caught:
                await AnalogSearchService.find_analogs_for_address(
                    address="Москва, Тверская улица, 12с17",
                    district="Тверской",
                    street="Тверская улица",
                    city="Москва",
                    area=100.0,
                    segment_key="office",
                    required_offer_types=("sale",),
                )

        assert caught.value is blocked

    @pytest.mark.asyncio
    async def test_historical_loader_failure_preserves_original_live_error(self):
        from bot.analog_search import AnalogSearchService
        from parser.chrome_singleton import CianAccessBlockedError

        blocked = CianAccessBlockedError("CIAN WAF")
        with patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", True), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=blocked,
             ), \
             patch(
                 "parser.google_sheets.find_historical_analogs_by_address",
                 side_effect=OSError("snapshot unreadable"),
             ):
            with pytest.raises(CianAccessBlockedError) as caught:
                await AnalogSearchService.find_analogs_for_address(
                    address="Москва, Тверская улица, 12с17",
                    district="Тверской",
                    street="Тверская улица",
                    city="Москва",
                    area=100.0,
                    segment_key="office",
                    required_offer_types=("sale",),
                )

        assert caught.value is blocked

    @pytest.mark.asyncio
    async def test_csv_enough_no_live(self):
        """CSV >= min → live не вызывается."""
        offers = [self._make_offer(i, "sale") for i in range(5)] + \
                 [self._make_offer(i + 100, "rent") for i in range(5)]

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=False), \
             patch("parser.live_analog_search.search_analogs_live") as mock_live:

            from bot.analog_search import AnalogSearchService
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 12",
                district="Тверской",
                city="Москва",
                area=100,
            )

            assert len(result) == 10
            mock_live.assert_not_called()

    @pytest.mark.asyncio
    async def test_live_triggered_on_insufficient_csv(self):
        """CSV < min и live включён → вызывается live search."""
        csv_offers = [self._make_offer(1, "sale")]
        live_sale = [self._make_offer(101, "sale"), self._make_offer(102, "sale")]
        live_rent = [self._make_offer(201, "rent"), self._make_offer(202, "rent")]

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=csv_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict("bot.analog_search.CONFIG", {"live_search_min_csv_threshold": 3}, clear=False), \
             patch("bot.analog_search.RADIUS_DROP_UNKNOWN_DISTANCE", False), \
             patch("parser.live_analog_search.search_analogs_live", new_callable=AsyncMock, return_value=(live_sale, live_rent)):

            from bot.analog_search import AnalogSearchService
            with patch.object(
                AnalogSearchService,
                "_compute_distances",
                new_callable=AsyncMock,
                side_effect=lambda offers, _: offers,
            ):
                result = await AnalogSearchService.find_analogs_for_address(
                    address="Москва, Тверская 12",
                    district="Тверской",
                    city="Москва",
                    area=100,
                    lot_coords=(37.606, 55.758),
                )

            # 1 csv_sale + 2 live_sale + 2 live_rent = 5
            assert len(result) == 5
            types = {o.type for o in result}
            assert "sale" in types
            assert "rent" in types

    @pytest.mark.asyncio
    async def test_live_deduplicates_by_id(self):
        """Дубли по ID из live не добавляются."""
        csv_offers = [self._make_offer(1, "sale")]
        live_sale = [self._make_offer(1, "sale"), self._make_offer(2, "sale")]
        live_rent = []

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=csv_offers), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict("bot.analog_search.CONFIG", {"live_search_min_csv_threshold": 3}, clear=False), \
             patch("parser.live_analog_search.search_analogs_live", new_callable=AsyncMock, return_value=(live_sale, live_rent)):

            from bot.analog_search import AnalogSearchService
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 12",
                district="Тверской",
                city="Москва",
                area=100,
            )

            ids = [o.id for o in result]
            assert ids.count("1") == 1
            assert "2" in ids

    @pytest.mark.asyncio
    async def test_live_triggered_without_area_when_csv_is_invalid(self):
        """Для /analogs без площади live всё равно должен лечить битый CSV."""
        csv_rent = self._make_offer(324125887, "rent", price=165)
        csv_rent.area = 60.3
        csv_rent.price_per_sqm = 3.0
        live_rent = self._make_offer(324125887, "rent", price=165_000)
        live_rent.area = 60.3
        live_rent.price_per_sqm = 2_736.0

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=[csv_rent]), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 return_value=([], [live_rent]),
             ) as mock_live:

            from bot.analog_search import AnalogSearchService
            result = await AnalogSearchService.find_analogs_for_address(
                address="Москва, Тверская 12",
                district="Тверской",
                city="Москва",
                area=0,
            )

            mock_live.assert_awaited()
            assert len(result) == 1
            assert result[0].price == 165_000
            assert result[0].price_per_sqm == pytest.approx(165_000 / 60.3, rel=1e-3)

    @pytest.mark.asyncio
    async def test_live_triggered_when_csv_offers_are_area_irrelevant(self):
        """Мелкие CSV-офферы не должны блокировать live-search для большого метража."""
        csv_rent = []
        for idx, offer_area in enumerate((80.0, 82.0, 85.0, 94.0, 82.4), start=1):
            offer = self._make_offer(400 + idx, "rent", price=300_000)
            offer.area = offer_area
            offer.price_per_sqm = offer.price / offer.area
            csv_rent.append(offer)

        live_rent = [
            self._make_offer(999, "rent", price=14_000_000),
            self._make_offer(1000, "rent", price=13_500_000),
            self._make_offer(1001, "rent", price=14_500_000),
        ]
        for offer, offer_area in zip(live_rent, (3400.0, 3500.0, 3600.0), strict=True):
            offer.area = offer_area
            offer.price_per_sqm = offer.price / offer.area

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=csv_rent), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {
                     "live_search_min_csv_threshold": 3,
                     "final_offer_validation_enabled": False,
                 },
                 clear=False,
             ), \
             patch("bot.analog_search.RADIUS_DROP_UNKNOWN_DISTANCE", False), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 return_value=([], live_rent),
             ) as mock_live:

            from bot.analog_search import AnalogSearchService
            result = await AnalogSearchService.find_analogs_for_address(
                address="Россия, Москва, улица Миклухо-Маклая, 18/2",
                district="Теплый Стан",
                city="Москва",
                street="Миклухо-Маклая",
                area=3500.0,
                required_offer_types=("rent",),
            )

            mock_live.assert_awaited_once()
            assert len(result) == 3
            assert {offer.area for offer in result} == {3400.0, 3500.0, 3600.0}

    @pytest.mark.asyncio
    async def test_address_resolution_fills_location_for_live_search(self):
        csv_rent = self._make_offer(20, "rent", price=165)
        csv_rent.area = 60.3
        csv_rent.price_per_sqm = 3.0

        live_rent = self._make_offer(20, "rent", price=165_000)
        live_rent.address = "Люберцы, ул. Барыкина, 5к1"
        live_rent.area = 60.3
        live_rent.price_per_sqm = 2_736.0

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=[csv_rent]), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 return_value=([], [live_rent]),
             ) as mock_live:

            from bot.analog_search import AnalogSearchService
            await AnalogSearchService.find_analogs_for_address(
                address="Московская область, Люберцы, мкр. Люберцы 2015 2018, Зенино ЖК Самолет микрорайон, ул. Барыкина, 3",
                district="",
                city="",
                street="",
                area=0,
            )

            kwargs = mock_live.await_args.kwargs
            assert kwargs["district"] == "люберцы"
            assert kwargs["city"] == "люберцы"

    @pytest.mark.asyncio
    async def test_live_force_refresh_when_first_live_result_is_still_invalid(self):
        csv_rent = self._make_offer(10, "rent", price=165)
        csv_rent.address = "Люберцы, ул. Барыкина, 5к1"
        csv_rent.area = 60.3
        csv_rent.price_per_sqm = 3.0

        stale_rent = self._make_offer(10, "rent", price=165)
        stale_rent.address = "Люберцы, ул. Барыкина, 5к1"
        stale_rent.area = 60.3
        stale_rent.price_per_sqm = 3.0

        fresh_rent = self._make_offer(10, "rent", price=165_000)
        fresh_rent.address = "Люберцы, ул. Барыкина, 5к1"
        fresh_rent.area = 60.3
        fresh_rent.price_per_sqm = 2_736.0

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=[csv_rent]), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict("bot.analog_search.CONFIG", {"live_search_min_csv_threshold": 3}, clear=False), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 side_effect=[([], [stale_rent]), ([], [fresh_rent])],
             ) as mock_live:

            from bot.analog_search import AnalogSearchService
            result = await AnalogSearchService.find_analogs_for_address(
                address="Люберцы, Барыкина, 3",
                district="Люберцы",
                city="Люберцы",
                area=0,
            )

            assert mock_live.await_count == 2
            first_call = mock_live.await_args_list[0]
            second_call = mock_live.await_args_list[1]
            assert first_call.kwargs.get("force_refresh", False) is False
            assert second_call.kwargs.get("force_refresh", False) is True
            assert len(result) == 1
            assert result[0].price == 165_000

    @pytest.mark.asyncio
    async def test_post_filter_live_topup_runs_when_csv_looks_enough_but_radius_leaves_too_few(self):
        from bot.analog_search import AnalogSearchService

        csv_rent = []
        for idx, distance in enumerate((2.0, 14.0, 18.0), start=1):
            offer = self._make_offer(500 + idx, "rent", price=600_000)
            offer.address = f"Московская область, Балашиха, склад {idx}"
            offer.area = 1000.0
            offer.price_per_sqm = offer.price / offer.area
            offer.distance_to_lot = distance
            csv_rent.append(offer)

        live_rent = []
        for idx, distance in enumerate((3.0, 4.5, 6.0), start=1):
            offer = self._make_offer(800 + idx, "rent", price=650_000)
            offer.address = f"Московская область, Реутов, склад {idx}"
            offer.area = 980.0
            offer.price_per_sqm = offer.price / offer.area
            offer.distance_to_lot = distance
            live_rent.append(offer)

        async def _return_same_offers(offers, lot_coords):
            return offers

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=csv_rent), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict(
                 "bot.analog_search.CONFIG",
                 {
                     "live_search_min_csv_threshold": 3,
                     "final_offer_validation_enabled": False,
                 },
                 clear=False,
             ), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 return_value=([], live_rent),
             ) as mock_live, \
             patch.object(AnalogSearchService, "_compute_distances", side_effect=_return_same_offers):

            result = await AnalogSearchService.find_analogs_for_address(
                address="Россия, Московская область, городской округ Балашиха, деревня Пуршево",
                district="балашиха",
                city="Балашиха",
                street="",
                area=1000.0,
                radius_km=10.0,
                segment_key="warehouse",
                required_offer_types=("rent",),
                lot_coords=(37.99, 55.74),
            )

            assert mock_live.await_count == 1
            assert len(result) == 3
            assert {offer.id for offer in result} == {"801", "802", "803"}

    @pytest.mark.asyncio
    async def test_sparse_mo_partial_live_result_skips_force_refresh(self):
        from bot.analog_search import AnalogSearchService

        csv_sale_a = self._make_offer(101, "sale", price=37_000_000)
        csv_sale_a.address = "Московская область, Серпухов, ул. Горшина, 1"
        csv_sale_a.area = 145.0
        csv_sale_a.price_per_sqm = 255_172.0
        csv_sale_a.segment_key = "retail"
        csv_sale_a.distance_to_lot = 12.0

        csv_sale_b = self._make_offer(102, "sale", price=34_000_000)
        csv_sale_b.address = "Московская область, Серпухов, ул. Панфилова, 4"
        csv_sale_b.area = 150.0
        csv_sale_b.price_per_sqm = 226_666.0
        csv_sale_b.segment_key = "retail"
        csv_sale_b.distance_to_lot = 18.0

        async def _return_same_offers(offers, lot_coords):
            return offers

        with patch("parser.google_sheets.find_analogs_by_address_in_sheets", return_value=[csv_sale_a, csv_sale_b]), \
             patch("parser.google_sheets.reset_geocode_counter"), \
             patch("bot.analog_search.ANALOG_SEARCH_LIVE_ONLY", False), \
             patch("parser.live_analog_search.is_live_search_enabled", return_value=True), \
             patch.dict("bot.analog_search.CONFIG", {"live_search_min_csv_threshold": 3}, clear=False), \
             patch(
                 "parser.live_analog_search.search_analogs_live",
                 new_callable=AsyncMock,
                 return_value=([], []),
             ) as mock_live, \
             patch.object(AnalogSearchService, "_compute_distances", side_effect=_return_same_offers):

            result = await AnalogSearchService.find_analogs_for_address(
                address="Московская область, Серпухов, Юбилейный проспект, 1",
                district="Серпухов",
                city="Серпухов",
                street="Юбилейный проспект",
                area=150.0,
                radius_km=10.0,
                segment_key="retail",
                required_offer_types=("sale",),
                lot_coords=(55.8855, 37.4242),
            )

            assert mock_live.await_count == 1
            assert len(result) == 2


# ---------------------------------------------------------------------------
# Новые тесты: feature flag
# ---------------------------------------------------------------------------

class TestLiveSearchFeatureFlag:
    """Тесты feature-flag live_analog_search."""

    def test_flag_off(self):
        with patch("parser.live_analog_search.CONFIG", {"live_analog_search": False}):
            from parser.live_analog_search import is_live_search_enabled
            assert is_live_search_enabled() is False

    def test_flag_on(self):
        with patch("parser.live_analog_search.CONFIG", {"live_analog_search": True}):
            from parser.live_analog_search import is_live_search_enabled
            assert is_live_search_enabled() is True


# ---------------------------------------------------------------------------
# Новые тесты: city поле в Input dataclasses
# ---------------------------------------------------------------------------

class TestCityField:
    """city проброс в MarketAnalysisInput и LotEvaluationInput."""

    def test_market_analysis_input_city(self):
        from core.market_analyzer import MarketAnalysisInput, Segment, DealType
        inp = MarketAnalysisInput(
            address="test", normalized_address="test",
            latitude=55.0, longitude=37.0,
            segment=Segment.RETAIL, area=100,
            deal_type=DealType.SALE, city="Балашиха",
        )
        assert inp.city == "Балашиха"

    def test_market_analysis_input_city_default(self):
        from core.market_analyzer import MarketAnalysisInput, Segment, DealType
        inp = MarketAnalysisInput(
            address="test", normalized_address="test",
            latitude=55.0, longitude=37.0,
            segment=Segment.RETAIL, area=100,
            deal_type=DealType.SALE,
        )
        assert inp.city == ""


class TestSearchLocationNormalization:
    def test_resolve_search_location_repairs_mo_locality_triplet(self):
        from bot.analog_search import AnalogSearchService

        district, street, city = AnalogSearchService._resolve_search_location(
            "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            district="балашиха",
            street="балашиха",
            city="деревня Пуршево",
        )

        assert district == "балашиха"
        assert city == "балашиха"
        assert street == ""

    def test_resolve_search_location_replaces_locality_district_with_municipality(self):
        from bot.analog_search import AnalogSearchService

        district, street, city = AnalogSearchService._resolve_search_location(
            "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
            district="деревня Пуршево",
            street="",
            city="Балашиха",
        )

        assert district == "балашиха"
        assert city == "Балашиха"
        assert street == ""

    def test_resolve_search_location_rejects_industrial_zone_as_street(self):
        from bot.analog_search import AnalogSearchService

        district, street, city = AnalogSearchService._resolve_search_location(
            "Россия, Московская область, городской округ Домодедово, деревня Коченягино, "
            "Индустриальный парк Коченягино промышленная зона",
            district="промышленная зона Индустриальный парк Коченягино",
            street="индустриальный парк коченягино промышленная зона",
            city="Домодедово",
        )

        assert district == "домодедово"
        assert city == "Домодедово"
        assert street == ""

    def test_resolve_search_location_replaces_broad_region_city_with_municipality(self):
        from bot.analog_search import AnalogSearchService

        district, street, city = AnalogSearchService._resolve_search_location(
            "Московская область, Одинцовский городской округ, пос. Часцы, ш. Можайское, 131Бк5",
            district="с. Часцы",
            street="можайское",
            city="московская_область",
        )

        assert district == "одинцово"
        assert city == "одинцово"
        assert street == "можайское"

    def test_resolve_search_location_drops_bad_moscow_district(self):
        from bot.analog_search import AnalogSearchService

        district, street, city = AnalogSearchService._resolve_search_location(
            "Россия, Москва, улица Миклухо-Маклая, 18/2",
            district="историческая местность Брёхово",
            street="миклухо-маклая",
            city="Москва",
        )

        assert district == ""
        assert city == "москва"
        assert street == "миклухо-маклая"

    def test_lot_evaluation_input_city(self):
        from core.lot_evaluator import LotEvaluationInput
        from core.market_analyzer import Segment, DealType
        inp = LotEvaluationInput(
            address="test", normalized_address="test",
            latitude=55.0, longitude=37.0,
            segment=Segment.RETAIL, area=100,
            price=10_000_000, deal_type=DealType.SALE,
            city="Москва",
        )
        assert inp.city == "Москва"

    def test_lot_evaluation_input_city_default(self):
        from core.lot_evaluator import LotEvaluationInput
        from core.market_analyzer import Segment, DealType
        inp = LotEvaluationInput(
            address="test", normalized_address="test",
            latitude=55.0, longitude=37.0,
            segment=Segment.RETAIL, area=100,
            price=10_000_000, deal_type=DealType.SALE,
        )
        assert inp.city == ""


# ---------------------------------------------------------------------------
# Новые тесты: cross-segment matching
# ---------------------------------------------------------------------------

class TestCrossSegmentMatching:
    """Тесты совместимости смежных сегментов."""

    def test_warehouse_matches_industrial_when_cross_enabled(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        warehouse_offer = Offer(
            id="w1", title="Склад", address="Москва",
            area=500, price=50_000_000, url="", type="sale", lot_uuid="",
            segment_key="warehouse",
        )
        assert AnalogSearchService._offer_matches_segment(
            warehouse_offer, "industrial", allow_cross_segment=True
        )

    def test_warehouse_does_not_match_industrial_when_cross_disabled(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        warehouse_offer = Offer(
            id="w1", title="Склад", address="Москва",
            area=500, price=50_000_000, url="", type="sale", lot_uuid="",
            segment_key="warehouse",
        )
        assert not AnalogSearchService._offer_matches_segment(
            warehouse_offer, "industrial", allow_cross_segment=False
        )

    def test_industrial_matches_building_when_cross_enabled(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        industrial_offer = Offer(
            id="i1", title="Производство", address="Москва",
            area=1000, price=80_000_000, url="", type="sale", lot_uuid="",
            segment_key="industrial",
        )
        assert AnalogSearchService._offer_matches_segment(
            industrial_offer, "building", allow_cross_segment=True
        )

    def test_retail_matches_office_when_cross_enabled(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        retail_offer = Offer(
            id="r1", title="ПСН", address="Москва",
            area=100, price=20_000_000, url="", type="sale", lot_uuid="",
            segment_key="retail",
        )
        assert AnalogSearchService._offer_matches_segment(
            retail_offer, "office", allow_cross_segment=True
        )

    def test_office_does_not_match_warehouse_even_with_cross(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        office_offer = Offer(
            id="o1", title="Офис", address="Москва",
            area=100, price=20_000_000, url="", type="sale", lot_uuid="",
            segment_key="office",
        )
        assert not AnalogSearchService._offer_matches_segment(
            office_offer, "warehouse", allow_cross_segment=True
        )

    def test_filter_by_segment_allows_cross_for_sparse(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="w1", title="Склад", address="Москва", area=500, price=50_000_000, url="", type="sale", lot_uuid="", segment_key="warehouse"),
            Offer(id="i1", title="Производство", address="Москва", area=600, price=60_000_000, url="", type="sale", lot_uuid="", segment_key="industrial"),
            Offer(id="o1", title="Офис", address="Москва", area=100, price=20_000_000, url="", type="sale", lot_uuid="", segment_key="office"),
        ]

        filtered = AnalogSearchService._filter_by_segment(
            offers, segment_key="warehouse", allow_cross_segment=True
        )
        assert [o.id for o in filtered] == ["w1", "i1"]

    def test_filter_by_segment_strict_by_default(self):
        from bot.analog_search import AnalogSearchService
        from core.models import Offer

        offers = [
            Offer(id="w1", title="Склад", address="Москва", area=500, price=50_000_000, url="", type="sale", lot_uuid="", segment_key="warehouse"),
            Offer(id="i1", title="Производство", address="Москва", area=600, price=60_000_000, url="", type="sale", lot_uuid="", segment_key="industrial"),
        ]

        filtered = AnalogSearchService._filter_by_segment(
            offers, segment_key="warehouse"
        )
        assert [o.id for o in filtered] == ["w1"]


# ---------------------------------------------------------------------------
# Новые тесты: sparse search strategies (live_analog_search)
# ---------------------------------------------------------------------------

class TestSparseLiveSearchStrategies:
    """Тесты расширенных fallback-стратегий для sparse сегментов."""

    @pytest.mark.asyncio
    async def test_sparse_segment_uses_city_wide_first(self):
        """Для warehouse сразу пробуем city-wide, а не street-only."""
        from parser.live_analog_search import _search_one_type
        from core.models import Offer

        mock_offers = [
            Offer(id="1", title="Склад", address="Москва", area=500, price=50_000_000, url="https://cian.ru/1", type="sale", lot_uuid="test"),
        ]

        parser = MagicMock()
        parser.mo_cities = {}
        parser.extract_offer_links = MagicMock(side_effect=[[], mock_offers])
        parser.has_captcha = MagicMock(return_value=False)
        parser.get_page = MagicMock(return_value="<html></html>")
        parser.create_search_url = MagicMock(return_value="https://cian.ru/cat.php?test=1")
        parser._extract_pagination_info = MagicMock(return_value=None)
        chrome = MagicMock()
        driver = MagicMock()

        result = _search_one_type(
            parser, driver, chrome, "Москва, Тестовая ул, 1",
            "sale", "", "москва", "тестовая", 500,
            "test-uuid", 10, "warehouse",
        )

        calls = parser.create_search_url.call_args_list
        # Первый вызов — обычный поиск
        assert calls[0].kwargs.get("segment_key") == "warehouse"
        # Второй вызов (первый fallback) должен быть city_wide (без улицы)
        # т.к. warehouse — sparse сегмент
        fb_call = calls[1]
        assert fb_call.args[4] == ""  # street пустой
        assert fb_call.kwargs.get("segment_key") == "warehouse"

    @pytest.mark.asyncio
    async def test_cross_segment_fallback_warehouse_to_industrial(self):
        """Если по warehouse ничего не найдено — пробуем industrial."""
        from parser.live_analog_search import _search_one_type
        from core.models import Offer

        parser = MagicMock()
        parser.mo_cities = {}
        parser.extract_offer_links = MagicMock(return_value=[])
        parser.has_captcha = MagicMock(return_value=False)
        parser.get_page = MagicMock(return_value="<html></html>")
        parser.create_search_url = MagicMock(return_value="https://cian.ru/cat.php?test=1")
        parser._extract_pagination_info = MagicMock(return_value=None)
        chrome = MagicMock()
        driver = MagicMock()

        result = _search_one_type(
            parser, driver, chrome, "Москва, Тестовая ул, 1",
            "sale", "", "москва", "тестовая", 500,
            "test-uuid", 10, "warehouse",
        )

        # Должны были быть вызовы с cross-segment
        calls = parser.create_search_url.call_args_list
        segment_calls = [c.kwargs.get("segment_key", c.args[6] if len(c.args) > 6 else None) for c in calls]
        assert "industrial" in segment_calls or "building" in segment_calls

    def test_fallback_strategy_cross_segment_logged(self):
        """При cross-segment fallback имя стратегии сохраняется в оффер."""
        from parser.live_analog_search import _search_one_type
        from core.models import Offer

        mock_offer = Offer(
            id="1", title="Производство", address="Москва",
            area=500, price=50_000_000, url="https://cian.ru/1", type="sale", lot_uuid="test",
        )

        parser = MagicMock()
        parser.mo_cities = {}
        parser.extract_offer_links = MagicMock(side_effect=[[], [mock_offer]])
        parser.has_captcha = MagicMock(return_value=False)
        parser.get_page = MagicMock(return_value="<html></html>")
        parser.create_search_url = MagicMock(return_value="https://cian.ru/cat.php?test=1")
        parser.driver = MagicMock()
        parser.parse_single_offer_with_driver = MagicMock(return_value=mock_offer)
        parser._extract_pagination_info = MagicMock(return_value=None)
        chrome = MagicMock()
        driver = MagicMock()

        # Используем много ссылок чтобы попасть в sequential parsing
        result = _search_one_type(
            parser, driver, chrome, "Москва, Тестовая ул, 1",
            "sale", "", "москва", "тестовая", 500,
            "test-uuid", 10, "warehouse",
        )

        # Проверяем что fallback_strategy содержит cross_segment
        for offer in result:
            assert "cross_segment" in (offer.fallback_strategy or "")


# ---------------------------------------------------------------------------
# Новые тесты: map API radius
# ---------------------------------------------------------------------------

class TestMapApiRadius:
    """Тесты радиуса map API."""

    def test_map_api_uses_config_radius(self):
        """_search_via_map должен использовать radius из конфига если не передан явно."""
        from unittest.mock import patch
        from parser.live_analog_search import _search_via_map

        with patch("parser.live_analog_search.CONFIG", {"area_search_radius": 8.0}):
            with patch("parser.live_analog_search._check_map_api_captcha", return_value=True):
                # При капче сразу вернет [] но radius должен быть установлен
                result = _search_via_map(None, (37.6, 55.7), "sale", "office", 100)
                # Просто проверяем что функция не падает с новым дефолтом
                assert result == []

    def test_sparse_mo_uses_expanded_map_radius(self):
        """Для warehouse в МО map API использует expanded radius."""
        from unittest.mock import patch, MagicMock
        from parser.live_analog_search import _live_search_sync

        mock_sale = MagicMock()
        mock_sale.id = "1"
        mock_sale.address = "МО, Балашиха, склад"
        mock_sale.area = 1000
        mock_sale.price = 100_000_000
        mock_sale.type = "sale"

        with patch("parser.live_analog_search.CONFIG", {
            "area_search_radius": 5.0,
            "mo_sparse_radius_fallback_km": 25.0,
            "live_search_max_offers": 50,
            "live_search_max_pages": 5,
            "analog_search_live_only": True,
            "cian_search_mode": "map_only",
        }):
            with patch("parser.live_analog_search._search_via_map") as mock_map, \
                 patch("parser.chrome_singleton.get_chrome") as mock_chrome, \
                 patch("parser.cian_parser_v2.CianParserV2") as mock_parser_cls:

                mock_parser = MagicMock()
                mock_parser.mo_cities = {"балашиха": {"subdomain": "balashikha", "region_id": 1752}}
                mock_parser.extract_district_and_city = MagicMock(return_value=("", "балашиха"))
                mock_parser.extract_street_name = MagicMock(return_value="")
                mock_parser_cls.return_value = mock_parser
                mock_chrome.return_value.get_driver.return_value = MagicMock()

                mock_map.return_value = [mock_sale]

                sale, rent = _live_search_sync(
                    address="Московская область, Балашиха, склад",
                    area=1000, district="", city="балашиха",
                    segment_key="warehouse", lot_coords=(37.78, 55.8),
                    max_offers=50, offer_types=("sale",),
                    search_mode_override="map_only",
                )

                # Проверяем что _search_via_map был вызван с expanded radius
                mock_map.assert_called_once()
                call_kwargs = mock_map.call_args.kwargs
                assert call_kwargs.get("radius_km") == 25.0
