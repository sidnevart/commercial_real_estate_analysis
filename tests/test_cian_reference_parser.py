"""Тесты парсера эталонных CIAN URL."""
import math
import pytest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from scripts.lib.cian_reference import parse_reference_url, VerificationTarget, _haversine_km


# ── Примеры из переписки с пользователем ─────────────────────────────────────

MAP_URL_FROM_USER = (
    "https://www.cian.ru/map/?deal_type=rent&engine_version=2&maxarea=150&minarea=40"
    "&offer_type=offices&office_type%5B0%5D=1&region=1&zoom=15"
    "&center=55.65130290110646,37.50726332422343"
)

LIST_URL_FROM_USER = (
    "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2&maxarea=1000&minarea=40"
    "&offer_type=offices&office_type%5B0%5D=1&street%5B0%5D=925"
    "&bbox=55.65349430480998,37.48472794890396,55.67641763349931,37.54961594939225"
)


class TestMapUrl:
    def test_kind(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.kind == "map"

    def test_center_coordinates(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert abs(t.center_lat - 55.65130) < 0.0001
        assert abs(t.center_lon - 37.50726) < 0.0001

    def test_radius_zoom15(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert 0.5 <= t.radius_km <= 1.2

    def test_region(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.region == 1

    def test_deal_type(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.deal_type == "rent"

    def test_offer_type(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.offer_type == "offices"

    def test_office_type(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.office_type == "1"

    def test_minarea_maxarea(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.minarea == 40
        assert t.maxarea == 150

    def test_street_id_none_for_map(self):
        t = parse_reference_url(MAP_URL_FROM_USER)
        assert t.street_id is None


class TestListUrl:
    def test_kind(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert t.kind == "list"

    def test_center_is_bbox_midpoint(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        expected_lat = (55.65349430480998 + 55.67641763349931) / 2
        expected_lon = (37.48472794890396 + 37.54961594939225) / 2
        assert abs(t.center_lat - expected_lat) < 0.00001
        assert abs(t.center_lon - expected_lon) < 0.00001

    def test_radius_is_half_diagonal(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        diag = _haversine_km(55.65349430480998, 37.48472794890396, 55.67641763349931, 37.54961594939225)
        assert abs(t.radius_km - diag / 2) < 0.01

    def test_radius_reasonable_km(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert 1.0 <= t.radius_km <= 5.0

    def test_street_id(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert t.street_id == 925

    def test_deal_type(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert t.deal_type == "rent"

    def test_minarea_maxarea(self):
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert t.minarea == 40
        assert t.maxarea == 1000

    def test_office_type_decoded(self):
        # office_type%5B0%5D=1 должен декодироваться в office_type[0]=1
        t = parse_reference_url(LIST_URL_FROM_USER)
        assert t.office_type == "1"


class TestZoomVariants:
    @pytest.mark.parametrize("zoom,expected_range", [
        (12, (4.0, 10.0)),
        (13, (2.0, 5.0)),
        (14, (0.8, 2.5)),
        (15, (0.4, 1.5)),
        (16, (0.2, 0.8)),
    ])
    def test_radius_by_zoom(self, zoom, expected_range):
        url = f"https://www.cian.ru/map/?deal_type=rent&offer_type=offices&region=1&zoom={zoom}&center=55.75,37.62"
        t = parse_reference_url(url)
        assert expected_range[0] <= t.radius_km <= expected_range[1], (
            f"zoom={zoom}: radius={t.radius_km:.2f} not in {expected_range}"
        )


class TestMoUrl:
    def test_region_mo(self):
        url = (
            "https://www.cian.ru/map/?deal_type=rent&engine_version=2&maxarea=200&minarea=40"
            "&offer_type=offices&office_type%5B0%5D=1&region=4593&zoom=13"
            "&center=55.78400,37.94200"
        )
        t = parse_reference_url(url)
        assert t.region == 4593
        assert t.kind == "map"

    def test_no_office_type_is_none(self):
        url = (
            "https://www.cian.ru/map/?deal_type=sale&offer_type=offices"
            "&region=4593&zoom=12&center=55.91900,36.86400"
        )
        t = parse_reference_url(url)
        assert t.office_type is None


class TestErrors:
    def test_map_without_center_raises(self):
        url = "https://www.cian.ru/map/?deal_type=rent&region=1&zoom=15"
        with pytest.raises(ValueError, match="center"):
            parse_reference_url(url)

    def test_cat_without_bbox_raises(self):
        url = "https://www.cian.ru/cat.php?deal_type=rent&region=1"
        with pytest.raises(ValueError):
            parse_reference_url(url)

    def test_unknown_path_raises(self):
        url = "https://www.cian.ru/unknown/?deal_type=rent"
        with pytest.raises(ValueError):
            parse_reference_url(url)

    def test_malformed_center_raises(self):
        url = "https://www.cian.ru/map/?deal_type=rent&region=1&zoom=15&center=55.75"
        with pytest.raises(ValueError):
            parse_reference_url(url)

    def test_malformed_bbox_raises(self):
        url = "https://www.cian.ru/cat.php?bbox=55.65,37.48,55.67"
        with pytest.raises(ValueError):
            parse_reference_url(url)


class TestHaversine:
    def test_zero_distance(self):
        assert _haversine_km(55.75, 37.62, 55.75, 37.62) == pytest.approx(0.0, abs=1e-6)

    def test_moscow_to_spb_approx(self):
        dist = _haversine_km(55.75, 37.62, 59.95, 30.32)
        assert 630 <= dist <= 640
