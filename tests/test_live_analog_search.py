import asyncio
import csv
from unittest.mock import AsyncMock, patch

import pytest

from core.models import Offer


def _make_offer(offer_id: str) -> Offer:
    return Offer(
        id=offer_id,
        title=f"Offer {offer_id}",
        address="Москва, Тверская 1",
        area=50.0,
        price=10_000_000.0,
        url=f"https://www.cian.ru/{offer_id}/",
        type="sale",
        lot_uuid="test",
    )


class _DummyLoop:
    def run_in_executor(self, *_args, **_kwargs):
        fut = asyncio.Future()
        return fut


def test_compute_distances_unknown_geocode_is_zero():
    from parser import live_analog_search as las

    offer = _make_offer("1")
    offer.distance_to_lot = 0.0

    with patch.object(las, "_geocode_offer_address", return_value=None):
        las._compute_distances([offer], (37.61, 55.75))

    assert offer.distance_to_lot == 0.0


def test_geocode_offer_address_uses_geocoder_service():
    from parser import live_analog_search as las

    with patch(
        "core.geocoder.geocoder_service.geocode_address_for_distance",
        new=AsyncMock(return_value=(55.75, 37.61)),
    ):
        coords = las._geocode_offer_address("Москва, Тверская 1")

    assert coords == (37.61, 55.75)


def test_live_search_preserves_cian_access_block_error():
    from parser import live_analog_search as las
    from parser.chrome_singleton import CianAccessBlockedError

    with patch(
        "parser.chrome_singleton.get_chrome",
        side_effect=CianAccessBlockedError("CIAN WAF"),
    ):
        with pytest.raises(CianAccessBlockedError):
            las._live_search_sync(
                "Москва, Тверская 12",
                100.0,
                "тверской",
                "москва",
                "office",
                (37.6094, 55.7633),
                10,
                ("sale", "rent"),
                "both",
            )


def test_append_offers_to_csv_updates_existing_offer(tmp_path):
    from parser import live_analog_search as las

    csv_path = tmp_path / "rent.csv"
    stale_offer = _make_offer("324125887")
    stale_offer.type = "rent"
    stale_offer.area = 60.3
    stale_offer.price = 165.0
    stale_offer.price_per_sqm = 3.0

    fresh_offer = _make_offer("324125887")
    fresh_offer.type = "rent"
    fresh_offer.area = 60.3
    fresh_offer.price = 165_000.0
    fresh_offer.price_per_sqm = 2_736.0

    las._append_offers_to_csv([stale_offer], csv_path)
    las._append_offers_to_csv([fresh_offer], csv_path)

    rows = csv_path.read_text(encoding="utf-8")
    assert "165,000" in rows or "165000" in rows
    assert "2,736" in rows or "2736" in rows

    with csv_path.open("r", encoding="utf-8") as fh:
        parsed_rows = list(csv.DictReader(fh))

    assert len(parsed_rows) == 1
    assert parsed_rows[0]["ID объявления"] == "324125887"


def test_append_offers_to_csv_persists_segment_key(tmp_path):
    from parser import live_analog_search as las

    csv_path = tmp_path / "sale.csv"
    offer = _make_offer("office-1")
    offer.segment_key = "office"

    las._append_offers_to_csv([offer], csv_path)

    with csv_path.open("r", encoding="utf-8") as fh:
        parsed_rows = list(csv.DictReader(fh))

    assert parsed_rows[0]["Сегмент"] == "office"


def test_read_cached_results_uses_segment_specific_cache_key():
    from parser import live_analog_search as las

    from unittest.mock import MagicMock
    cache = MagicMock()
    cache.get_cached_offers.side_effect = [[], []]

    with patch.object(las, "_get_offers_cache", return_value=cache):
        las._read_cached_results("Москва, Тверская 1", 42.0, "retail")

    assert cache.get_cached_offers.call_args_list[0].kwargs["segment_key"] == "retail"
    assert cache.get_cached_offers.call_args_list[1].kwargs["segment_key"] == "retail"


def test_search_one_type_skips_pagination_for_mo_region_when_page1_is_enough():
    from parser import live_analog_search as las

    class _Parser:
        def __init__(self):
            self.calls = []
            self.last_url = ""
            self.mo_cities = {"химки": {"region_id": 1758}}

        def create_search_url(self, district, city, offer_type, area, street, page=1, skip_area_filter=False, segment_key="office", lot_coords=None):
            self.calls.append(
                {
                    "district": district,
                    "city": city,
                    "offer_type": offer_type,
                    "area": area,
                    "street": street,
                    "page": page,
                    "skip_area_filter": skip_area_filter,
                    "segment_key": segment_key,
                }
            )
            return f"https://example.com/{city or 'empty'}-{page}-{'noarea' if skip_area_filter else 'area'}"

        def get_page(self, url):
            self.last_url = url
            return "<html></html>"

        def has_captcha(self, _page):
            return False

        def extract_offer_links(self, _soup):
            if "московская_область" in self.last_url:
                return [f"https://www.cian.ru/{idx}/" for idx in range(28)]
            return []

        def _extract_pagination_info(self, _soup):
            return {"total_pages": 9}

    parser = _Parser()

    with patch.object(las, "LIVE_PAGE1_LINKS_ENOUGH", 20), \
         patch.object(las, "LIVE_MO_FALLBACK_PAGE1_ONLY", True), \
         patch.object(las, "_parse_offers_sequential", return_value=[]):
        offers = las._search_one_type(
            parser=parser,
            driver=None,
            chrome=None,
            address="Химки, Юбилейный проспект",
            offer_type="sale",
            district="химки",
            city="химки",
            street="Юбилейный проспект",
            area=150.0,
            synthetic_uuid="live_химки_150",
            max_offers=50,
            segment_key="retail",
        )

    assert offers == []
    assert len(parser.calls) == 4
    assert parser.calls[-1]["city"] == "московская_область"
    assert all(call["page"] == 1 for call in parser.calls)


def test_search_one_type_does_not_skip_pagination_for_warehouse_mo_region():
    from parser import live_analog_search as las

    class _Parser:
        def __init__(self):
            self.calls = []
            self.last_url = ""
            self.mo_cities = {"балашиха": {"region_id": 1752}}

        def create_search_url(self, district, city, offer_type, area, street, page=1, skip_area_filter=False, segment_key="office", lot_coords=None):
            self.calls.append(
                {
                    "district": district,
                    "city": city,
                    "offer_type": offer_type,
                    "area": area,
                    "street": street,
                    "page": page,
                    "skip_area_filter": skip_area_filter,
                    "segment_key": segment_key,
                }
            )
            return f"https://example.com/{city or 'empty'}-{page}-{'noarea' if skip_area_filter else 'area'}"

        def get_page(self, url):
            self.last_url = url
            return "<html></html>"

        def has_captcha(self, _page):
            return False

        def extract_offer_links(self, _soup):
            if "московская_область" in self.last_url:
                return [f"https://www.cian.ru/{idx}/" for idx in range(28)]
            return []

        def _extract_pagination_info(self, _soup):
            return {"total_pages": 4}

    parser = _Parser()

    with patch.object(las, "LIVE_PAGE1_LINKS_ENOUGH", 20), \
         patch.object(las, "LIVE_MO_FALLBACK_PAGE1_ONLY", True), \
         patch.object(las, "LIVE_MAX_PAGES", 4), \
         patch.object(las, "_parse_offers_sequential", return_value=[]):
        offers = las._search_one_type(
            parser=parser,
            driver=None,
            chrome=None,
            address="Балашиха, Пуршево",
            offer_type="rent",
            district="балашиха",
            city="балашиха",
            street="",
            area=1000.0,
            synthetic_uuid="live_балашиха_1000",
            max_offers=50,
            segment_key="warehouse",
        )

    assert offers == []
    assert any(call["page"] == 2 for call in parser.calls)


def test_parse_offers_sequential_reports_partial_progress():
    from parser import live_analog_search as las

    class _Parser:
        driver = object()

        def parse_single_offer_with_driver(self, _driver, url, _lot_uuid, _offer_type, _area):
            offer_id = url.rstrip("/").rsplit("/", 1)[-1] or "1"
            offer = _make_offer(offer_id)
            offer.url = url
            return offer

    snapshots = []
    parser = _Parser()
    urls = [
        "https://www.cian.ru/1/",
        "https://www.cian.ru/2/",
    ]

    with patch("parser.live_analog_search.time.sleep", return_value=None):
        offers = las._parse_offers_sequential(
            parser,
            urls,
            "uuid",
            "sale",
            150.0,
            progress_callback=lambda partial: snapshots.append([offer.id for offer in partial]),
        )

    assert [offer.id for offer in offers] == ["1", "2"]
    assert snapshots == [["1"], ["1", "2"]]


@pytest.mark.asyncio
async def test_search_analogs_live_timeout_uses_delayed_cache():
    from parser import live_analog_search as las

    cached_sale = [_make_offer("cached-1")]

    with patch.object(las, "is_live_search_enabled", return_value=True), \
         patch.object(las, "LIVE_ONLY_MODE", False), \
         patch.object(las, "_read_cached_results", return_value=([], [])), \
         patch.object(las, "_wait_for_cache_after_timeout", new=AsyncMock(return_value=(cached_sale, []))), \
         patch("parser.live_analog_search.asyncio.get_event_loop", return_value=_DummyLoop()), \
         patch("parser.live_analog_search.asyncio.wait_for", new=AsyncMock(side_effect=asyncio.TimeoutError)):
        sale, rent = await las.search_analogs_live(
            address="Москва, Тверская 1",
            area=70.0,
            district="тверской",
            city="москва",
            lot_coords=(37.61, 55.75),
        )

    assert len(sale) == 1
    assert sale[0].id == "cached-1"
    assert rent == []


@pytest.mark.asyncio
async def test_search_analogs_live_timeout_without_cache_is_classified():
    from parser import live_analog_search as las

    with patch.object(las, "is_live_search_enabled", return_value=True), \
         patch.object(las, "_read_cached_results", return_value=([], [])), \
         patch.object(las, "_wait_for_cache_after_timeout", new=AsyncMock(return_value=([], []))), \
         patch("parser.live_analog_search.asyncio.get_event_loop", return_value=_DummyLoop()), \
         patch("parser.live_analog_search.asyncio.wait_for", new=AsyncMock(side_effect=asyncio.TimeoutError)):
        with pytest.raises(las.LiveSearchTimeoutError):
            await las.search_analogs_live(
                address="Москва, Тверская 1",
                area=70.0,
                district="тверской",
                city="москва",
                lot_coords=(37.61, 55.75),
            )


@pytest.mark.asyncio
async def test_search_analogs_live_propagates_chrome_startup_error():
    from parser import live_analog_search as las
    from parser.chrome_singleton import ChromeStartupError

    startup_error = ChromeStartupError("Chrome failed")
    with patch.object(las, "is_live_search_enabled", return_value=True), \
         patch.object(las, "_read_cached_results", return_value=([], [])), \
         patch("parser.live_analog_search.asyncio.get_event_loop", return_value=_DummyLoop()), \
         patch(
             "parser.live_analog_search.asyncio.wait_for",
             new=AsyncMock(side_effect=startup_error),
         ):
        with pytest.raises(ChromeStartupError) as caught:
            await las.search_analogs_live(
                address="Москва, Тверская 1",
                area=70.0,
                district="тверской",
                city="москва",
                lot_coords=(37.61, 55.75),
            )

    assert caught.value is startup_error


@pytest.mark.asyncio
async def test_search_analogs_live_force_refresh_skips_cache():
    from parser import live_analog_search as las

    fresh_sale = [_make_offer("fresh-1")]

    with patch.object(las, "is_live_search_enabled", return_value=True), \
         patch.object(las, "_read_cached_results", return_value=([_make_offer("cached-1")], [])) as mock_cache, \
         patch("parser.live_analog_search.asyncio.get_event_loop", return_value=_DummyLoop()), \
         patch("parser.live_analog_search.asyncio.wait_for", new=AsyncMock(return_value=(fresh_sale, []))):
        sale, rent = await las.search_analogs_live(
            address="Москва, Тверская 1",
            area=70.0,
            district="тверской",
            city="москва",
            lot_coords=(37.61, 55.75),
            force_refresh=True,
        )

    mock_cache.assert_not_called()
    assert [offer.id for offer in sale] == ["fresh-1"]
    assert rent == []


# ─── _merge_list_and_map_offers ───────────────────────────────────────────────

def _make_map_offer(offer_id: str, dist: float = 0.5) -> Offer:
    o = _make_offer(offer_id)
    o.lat = 55.75
    o.lon = 37.61
    o.distance_to_lot = dist
    o.source = "map_api"
    return o


def test_merge_map_offer_overrides_list_offer_same_id():
    from parser.live_analog_search import _merge_list_and_map_offers
    list_offer = _make_offer("42")
    list_offer.source = "live"
    list_offer.distance_to_lot = 3.0

    map_offer = _make_map_offer("42", dist=0.5)

    result = _merge_list_and_map_offers([list_offer], [map_offer])
    assert len(result) == 1
    assert result[0].source == "map_api"
    assert result[0].distance_to_lot == pytest.approx(0.5)


def test_merge_map_only_offers_added():
    from parser.live_analog_search import _merge_list_and_map_offers
    list_offer = _make_offer("1")
    list_offer.distance_to_lot = 1.0
    map_offer = _make_map_offer("2", dist=0.3)

    result = _merge_list_and_map_offers([list_offer], [map_offer])
    assert {o.id for o in result} == {"1", "2"}


def test_merge_result_sorted_by_distance():
    from parser.live_analog_search import _merge_list_and_map_offers
    a = _make_offer("far")
    a.distance_to_lot = 5.0
    b = _make_map_offer("near", dist=0.3)

    result = _merge_list_and_map_offers([a], [b])
    assert result[0].id == "near"
    assert result[1].id == "far"


def test_merge_empty_inputs():
    from parser.live_analog_search import _merge_list_and_map_offers
    assert _merge_list_and_map_offers([], []) == []
    assert len(_merge_list_and_map_offers([], [_make_map_offer("x")])) == 1
    assert len(_merge_list_and_map_offers([_make_offer("y")], [])) == 1


# ─── _compute_distances с lat/lon ─────────────────────────────────────────────

def test_compute_distances_uses_offer_coords_directly():
    from parser import live_analog_search as las

    offer = _make_offer("coord-offer")
    offer.lat = 55.75  # Москва
    offer.lon = 37.61

    lot_coords = (37.61, 55.75)  # (lon, lat) — формат lot_coords

    with patch.object(las, "_geocode_offer_address") as mock_geo:
        las._compute_distances([offer], lot_coords)

    mock_geo.assert_not_called()
    assert offer.distance_to_lot == pytest.approx(0.0, abs=0.01)


# ─── Sparse segment integration tests ───────────────────────────────────────

def test_sparse_segment_keys_defined():
    from parser.live_analog_search import SPARSE_SEGMENT_KEYS
    assert "warehouse" in SPARSE_SEGMENT_KEYS
    assert "industrial" in SPARSE_SEGMENT_KEYS
    assert "land" in SPARSE_SEGMENT_KEYS


def test_cross_segment_chain_defined():
    from parser.live_analog_search import CROSS_SEGMENT_CHAIN
    assert CROSS_SEGMENT_CHAIN["warehouse"] == ("industrial", "building")
    assert CROSS_SEGMENT_CHAIN["industrial"] == ("warehouse", "building")
    assert CROSS_SEGMENT_CHAIN["building"] == ("warehouse", "industrial")


def test_search_via_map_uses_passed_radius():
    from parser import live_analog_search as las

    with patch.object(las, "_check_map_api_captcha", return_value=True):
        result = las._search_via_map(
            None, (37.6, 55.7), "sale", "warehouse", 500, radius_km=15.0
        )
        assert result == []


def test_search_via_map_defaults_to_config_radius():
    from parser import live_analog_search as las

    with patch.object(las, "_check_map_api_captcha", return_value=True), \
         patch.dict(las.CONFIG, {"area_search_radius": 12.0}, clear=False):
        result = las._search_via_map(
            None, (37.6, 55.7), "sale", "office", 100
        )
        assert result == []
