"""
Тесты парсера CIAN Map API (parser/cian_map_search.py).

Используют mock XHR-ответы, не требуют браузера.
"""
import pytest
from unittest.mock import MagicMock, patch

from core.models import Offer


# ─── _extract_pins_from_responses ─────────────────────────────────────────────

def _make_xhr_response(body: dict, url: str = "https://api.cian.ru/search-offers/v2/search-offers-for-map/") -> dict:
    return {"url": url, "body": body}


def test_extract_pins_data_offersSerialized():
    from parser.cian_map_search import _extract_pins_from_responses
    response = _make_xhr_response({
        "data": {
            "offersSerialized": [
                {"id": 111, "lat": 55.75, "lng": 37.61, "totalArea": 100, "priceRur": 5_000_000, "address": "Тверская 1"},
            ]
        }
    })
    pins = _extract_pins_from_responses([response])
    assert len(pins) == 1
    assert pins[0]["id"] == "111"
    assert pins[0]["lat"] == pytest.approx(55.75)
    assert pins[0]["lon"] == pytest.approx(37.61)
    assert pins[0]["area"] == 100
    assert pins[0]["price"] == 5_000_000


def test_extract_pins_root_level_offers():
    from parser.cian_map_search import _extract_pins_from_responses
    response = _make_xhr_response({
        "offers": [
            {"offerId": 222, "latitude": 55.80, "longitude": 37.65, "area": 80, "price": 3_000_000},
        ]
    })
    pins = _extract_pins_from_responses([response])
    assert len(pins) == 1
    assert pins[0]["id"] == "222"


def test_extract_pins_geo_nested():
    from parser.cian_map_search import _extract_pins_from_responses
    response = _make_xhr_response({
        "results": [
            {
                "cianId": 333,
                "geo": {"lat": 55.70, "lng": 37.50},
                "totalArea": 60,
                "priceRur": 2_000_000,
            }
        ]
    })
    pins = _extract_pins_from_responses([response])
    assert len(pins) == 1
    assert pins[0]["id"] == "333"
    assert pins[0]["lat"] == pytest.approx(55.70)


def test_extract_pins_deduplication():
    from parser.cian_map_search import _extract_pins_from_responses
    item = {"id": 999, "lat": 55.75, "lng": 37.61, "totalArea": 50, "priceRur": 1_000_000}
    responses = [
        _make_xhr_response({"data": {"offersSerialized": [item]}}),
        _make_xhr_response({"offers": [item]}),
    ]
    pins = _extract_pins_from_responses(responses)
    assert len(pins) == 1  # дедупликация по ID


def test_extract_pins_skips_missing_coords():
    from parser.cian_map_search import _extract_pins_from_responses
    response = _make_xhr_response({
        "offers": [
            {"id": 1, "totalArea": 50},  # нет lat/lon
        ]
    })
    pins = _extract_pins_from_responses([response])
    assert pins == []


def test_extract_pins_empty_responses():
    from parser.cian_map_search import _extract_pins_from_responses
    assert _extract_pins_from_responses([]) == []
    assert _extract_pins_from_responses([{"url": "x", "body": {}}]) == []


# ─── _pin_to_offer ─────────────────────────────────────────────────────────────

def test_pin_to_offer_builds_url_when_missing():
    from parser.cian_map_search import _pin_to_offer
    pin = {
        "id": "12345",
        "lat": 55.75,
        "lon": 37.61,
        "price": 100_000,
        "area": 50,
        "address": "Москва, Тверская 1",
        "url": "",
        "_raw": {},
    }
    offer = _pin_to_offer(pin, "rent", "office", "https://cian.ru/map/?deal_type=rent", 55.75, 37.61)
    assert "12345" in offer.url
    assert offer.source == "map_api"
    assert offer.distance_to_lot == pytest.approx(0.0, abs=0.01)


def test_pin_to_offer_uses_existing_url():
    from parser.cian_map_search import _pin_to_offer
    pin = {
        "id": "99",
        "lat": 55.75,
        "lon": 37.61,
        "price": 0,
        "area": 0,
        "address": "",
        "url": "https://balashikha.cian.ru/rent/commercial/99",
        "_raw": {},
    }
    offer = _pin_to_offer(pin, "rent", "office", "", 55.80, 37.61)
    assert offer.url == "https://balashikha.cian.ru/rent/commercial/99"


# ─── _build_map_url ────────────────────────────────────────────────────────────

def test_build_map_url_contains_center_and_region():
    from parser.cian_map_search import _build_map_url
    url = _build_map_url(55.65, 37.50, "rent", "office", region_id=1, zoom=14)
    assert "center=55.65%2C37.5" in url or "center=55.65,37.5" in url.replace("%2C", ",")
    assert "region=1" in url
    assert "deal_type=rent" in url


def test_build_map_url_with_area_filter():
    from parser.cian_map_search import _build_map_url
    url = _build_map_url(55.65, 37.50, "sale", "office", region_id=1, min_area=100, max_area=500)
    assert "minarea=100" in url
    assert "maxarea=500" in url


# ─── CianMapSearcher.search_by_coords (mock driver) ───────────────────────────

def _mock_driver_with_responses(responses: list) -> MagicMock:
    driver = MagicMock()
    driver.execute_script.side_effect = [None, responses]  # first call installs interceptor, second returns responses
    return driver


def test_search_by_coords_returns_offers_within_radius():
    from parser.cian_map_search import CianMapSearcher

    responses = [{
        "url": "https://api.cian.ru/search-offers",
        "body": {
            "data": {
                "offersSerialized": [
                    # Близко (≈0 км)
                    {"id": 1, "lat": 55.75, "lng": 37.61, "totalArea": 100, "priceRur": 5_000_000},
                    # Далеко (≈100 км — за пределами радиуса 2 км)
                    {"id": 2, "lat": 56.85, "lng": 37.61, "totalArea": 100, "priceRur": 5_000_000},
                ]
            }
        }
    }]

    driver = MagicMock()
    driver.execute_script.side_effect = [None, responses]

    searcher = CianMapSearcher(driver)
    with patch("parser.cian_map_search.time.sleep"):
        offers = searcher.search_by_coords(
            55.75, 37.61, deal_type="rent", segment_key="office", area=100, radius_km=2.0
        )

    assert len(offers) == 1
    assert offers[0].id == "1"
    assert offers[0].source == "map_api"
    assert offers[0].lat == pytest.approx(55.75)


def test_search_by_coords_returns_empty_on_no_responses():
    from parser.cian_map_search import CianMapSearcher

    driver = MagicMock()
    driver.execute_script.side_effect = [None, []]

    searcher = CianMapSearcher(driver)
    with patch("parser.cian_map_search.time.sleep"):
        offers = searcher.search_by_coords(
            55.75, 37.61, deal_type="rent", segment_key="office", area=100
        )

    assert offers == []


def test_search_by_coords_returns_empty_on_driver_error():
    from parser.cian_map_search import CianMapSearcher

    driver = MagicMock()
    driver.execute_script.side_effect = Exception("driver crashed")

    searcher = CianMapSearcher(driver)
    with patch("parser.cian_map_search.time.sleep"):
        offers = searcher.search_by_coords(
            55.75, 37.61, deal_type="rent", segment_key="office", area=100
        )

    assert offers == []
