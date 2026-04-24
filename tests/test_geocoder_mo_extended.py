"""
Параметризованные тесты нормализации МО-адресов по корпусу из SPEC-01.

Двойной режим:
- flag=False (legacy): регрессионный контроль — результаты не хуже текущего main.
- flag=True  (v2):     позитивный контроль — mo_go_village и borderline улучшились.
"""
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).parent.parent))

CORPUS_PATH = Path(__file__).parent / "fixtures" / "mo_address_corpus.yaml"


def load_corpus(groups=None):
    with open(CORPUS_PATH, encoding="utf-8") as f:
        entries = yaml.safe_load(f)["entries"]
    if groups:
        entries = [e for e in entries if e.get("group") in groups]
    return entries


# ── Тесты расширения regex ────────────────────────────────────────────────────

class TestSmallLocalityRegexExtended:
    """_extract_small_locality теперь ловит СНТ/ДНП/хутор/микрорайон."""

    @pytest.mark.parametrize("address,expected_fragment", [
        ("Московская область, Истринский район, СНТ Маяк", "снт маяк"),
        ("МО, Ленинский район, ДНП Сосновка", "днп сосновка"),
        ("Московская область, городской округ Серпухов, СНТ Заря", "снт заря"),
        ("Московская область, хутор Новый", "хутор новый"),
        ("Московская область, микрорайон Южный", "микрорайон южный"),
        ("МО, Территория ТИЗ Рассвет", "территория тиз"),
    ])
    def test_new_locality_types_extracted(self, address, expected_fragment):
        from core.geocoder import _extract_small_locality
        result = (_extract_small_locality(address) or "").lower()
        assert expected_fragment in result, (
            f"Expected '{expected_fragment}' in '{result}' for address: {address}"
        )

    @pytest.mark.parametrize("address", [
        "Москва, Тверская улица, 12",
        "Москва, Ленинский проспект, 15",
        "Москва, Садовая-Кудринская, 11",
    ])
    def test_moscow_addresses_not_affected(self, address):
        from core.geocoder import _extract_small_locality
        result = _extract_small_locality(address)
        assert not result, f"Expected no locality for Москва address: {address} → '{result}'"

    @pytest.mark.parametrize("address,expected_fragment", [
        ("Московская область, деревня Пуршево", "деревня пуршево"),
        ("МО, посёлок Часцы", "посёлок часцы"),
        ("Московская область, д. Молоково", "д. молоково"),
    ])
    def test_legacy_types_still_work(self, address, expected_fragment):
        from core.geocoder import _extract_small_locality
        result = (_extract_small_locality(address) or "").lower()
        assert expected_fragment in result


# ── Тесты parse_structured ────────────────────────────────────────────────────

class TestParseStructured:
    def test_moscow_address(self):
        from core.geocoder import GeocoderService
        p = GeocoderService().parse_structured("Москва, Тверская улица, 12")
        assert p.is_moscow
        assert not p.is_mo
        assert p.city == "москва"

    def test_mo_go_village(self):
        from core.geocoder import GeocoderService
        p = GeocoderService().parse_structured(
            "Московская область, городской округ Балашиха, деревня Пуршево"
        )
        assert p.is_mo
        assert not p.is_moscow
        assert "балашиха" in p.city.lower()
        assert "пуршево" in p.locality.lower()

    def test_mo_snt(self):
        from core.geocoder import GeocoderService
        p = GeocoderService().parse_structured(
            "Московская область, Истринский район, СНТ Маяк"
        )
        assert p.is_mo
        assert "снт маяк" in p.locality.lower()

    def test_empty_address(self):
        from core.geocoder import GeocoderService
        p = GeocoderService().parse_structured("")
        assert p.raw == ""
        assert not p.is_moscow
        assert not p.is_mo


# ── Тесты CianParserV2.extract_district_and_city v2-ветвь ────────────────────

class TestExtractDistrictCityV2:
    @pytest.fixture(autouse=True)
    def enable_flag(self, monkeypatch):
        from core.feature_flags import feature_flags
        monkeypatch.setitem(feature_flags._cache, 'mo_address_normalization_v2', True)

    def test_balashikha_village(self):
        from parser.cian_parser_v2 import CianParserV2
        p = CianParserV2.__new__(CianParserV2)
        district, city = p._extract_district_and_city_v2(
            "Московская область, городской округ Балашиха, деревня Пуршево"
        )
        assert "балашиха" in city.lower()
        assert "пуршево" in district.lower()

    def test_odintsovo_poselok(self):
        from parser.cian_parser_v2 import CianParserV2
        p = CianParserV2.__new__(CianParserV2)
        district, city = p._extract_district_and_city_v2(
            "Московская область, Одинцовский городской округ, посёлок Часцы"
        )
        assert "одинцово" in city.lower()
        assert "часц" in district.lower()

    def test_snt_with_go(self):
        from parser.cian_parser_v2 import CianParserV2
        p = CianParserV2.__new__(CianParserV2)
        district, city = p._extract_district_and_city_v2(
            "Московская область, городской округ Серпухов, СНТ Заря"
        )
        assert "серпухов" in city.lower()
        assert "снт заря" in district.lower()

    def test_moscow_returns_moskva(self):
        from parser.cian_parser_v2 import CianParserV2
        p = CianParserV2.__new__(CianParserV2)
        district, city = p._extract_district_and_city_v2("Москва, Тверская, 12")
        assert city == "москва"


class TestExtractDistrictCityLegacyUnchanged:
    """При flag=False v2-ветвь не вызывается — legacy path активен."""

    @pytest.fixture(autouse=True)
    def disable_flag(self, monkeypatch):
        from core.feature_flags import feature_flags
        monkeypatch.setitem(feature_flags._cache, 'mo_address_normalization_v2', False)

    def test_flag_off_does_not_call_v2(self, monkeypatch):
        from parser.cian_parser_v2 import CianParserV2
        v2_calls = []

        original_v2 = CianParserV2._extract_district_and_city_v2
        monkeypatch.setattr(
            CianParserV2,
            '_extract_district_and_city_v2',
            lambda self, addr: v2_calls.append(addr) or ("", ""),
        )

        import unittest.mock
        with unittest.mock.patch.object(CianParserV2, '__init__', lambda self, **kw: None):
            inst = CianParserV2()
            inst.mo_cities = {}
            inst.moscow_districts = {}
            inst.extract_district_and_city("Москва, Тверская улица, 12")

        assert not v2_calls, "v2 branch was called even though flag is OFF"

    def test_moscow_legacy(self, monkeypatch):
        """Москва даёт city=москва в legacy-режиме."""
        from parser.cian_parser_v2 import CianParserV2
        import unittest.mock
        with unittest.mock.patch.object(CianParserV2, '__init__', lambda self, **kw: None):
            inst = CianParserV2()
            inst.mo_cities = {}
            inst.moscow_districts = {}
            district, city = inst.extract_district_and_city("Москва, Тверская улица, 12")
        assert city == "москва"


# ── Параметризованные тесты по корпусу (v2) ──────────────────────────────────

@pytest.mark.parametrize("entry", load_corpus(groups=["mo_go_village"]), ids=lambda e: e["id"])
def test_mo_go_village_v2_city(entry, monkeypatch):
    """v2: city совпадает с ожидаемым для mo_go_village."""
    from core.feature_flags import feature_flags
    monkeypatch.setitem(feature_flags._cache, 'mo_address_normalization_v2', True)
    from core.geocoder import GeocoderService
    parsed = GeocoderService().parse_structured(entry["address"])
    from parser.cian_parser_v2 import CianParserV2
    p = CianParserV2.__new__(CianParserV2)
    city = p._apply_cian_city_aliases(parsed.city)
    expected = (entry["expected"]["city"] or "").lower().replace("ё", "е")
    city_norm = city.lower().replace("ё", "е")
    if not expected:
        pytest.skip("No expected city in corpus for this entry")
    assert expected in city_norm, (
        f"{entry['id']}: expected city containing '{expected}', got '{city}'"
    )


@pytest.mark.parametrize("entry", load_corpus(groups=["borderline"]), ids=lambda e: e["id"])
def test_borderline_v2_locality_extracted(entry, monkeypatch):
    """v2: locality (деревня/СНТ/ДНП/хутор) извлекается для borderline."""
    from core.feature_flags import feature_flags
    monkeypatch.setitem(feature_flags._cache, 'mo_address_normalization_v2', True)
    from core.geocoder import GeocoderService
    parsed = GeocoderService().parse_structured(entry["address"])
    expected_district = (entry["expected"]["district"] or "").lower().replace("ё", "е")
    if not expected_district:
        pytest.skip("No expected district in corpus")
    actual = (parsed.locality.lower() or parsed.district.lower()).replace("ё", "е")
    keyword = expected_district.split()[0] if expected_district else ""
    assert keyword in actual, (
        f"{entry['id']}: expected district keyword '{keyword}' in '{actual}', locality='{parsed.locality}'"
    )


@pytest.mark.parametrize("entry", load_corpus(groups=["simple_moscow"]), ids=lambda e: e["id"])
def test_simple_moscow_v2_unchanged(entry, monkeypatch):
    """v2 не ломает простые московские адреса."""
    from core.feature_flags import feature_flags
    monkeypatch.setitem(feature_flags._cache, 'mo_address_normalization_v2', True)
    from core.geocoder import GeocoderService
    parsed = GeocoderService().parse_structured(entry["address"])
    assert parsed.is_moscow, f"{entry['id']}: expected is_moscow=True for: {entry['address']}"
    assert parsed.city == "москва"
