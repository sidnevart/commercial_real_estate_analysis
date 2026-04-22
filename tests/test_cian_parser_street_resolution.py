from pathlib import Path
from unittest.mock import Mock

from parser.cian_parser_v2 import CianParserV2
from parser.cian_street_registry import CianStreetRegistry


def _build_temp_registry(tmp_path: Path) -> CianStreetRegistry:
    return CianStreetRegistry(
        db_path=tmp_path / "streets.db",
        simple_json_path=tmp_path / "simple.json",
        detailed_json_path=tmp_path / "detailed.json",
    )


def test_find_street_id_uses_local_registry_first(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("CIAN_ENABLE_DIRECT_STREET_LOOKUP", "false")

    parser = CianParserV2(skip_driver_init=True)
    parser.street_registry = _build_temp_registry(tmp_path)
    parser.street_registry.upsert(
        street_name="улица Тверская",
        street_id=563,
        city="Москва",
        source="test",
    )

    parser._find_street_id_via_external_service = Mock(return_value=None)

    street_id = parser.find_street_id("тверская ул.", "Москва")

    assert street_id == 563
    parser._find_street_id_via_external_service.assert_not_called()


def test_find_street_id_uses_external_and_persists(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("CIAN_ENABLE_DIRECT_STREET_LOOKUP", "false")

    parser = CianParserV2(skip_driver_init=True)
    parser.street_registry = _build_temp_registry(tmp_path)

    parser._find_street_id_via_external_service = Mock(
        return_value=(1265, "1-й Красногвардейский проезд")
    )

    street_id = parser.find_street_id("1-й Красногвардейский проезд", "Москва")

    assert street_id == 1265
    assert parser.street_registry.find("1-й Красногвардейский проезд", "Москва") == 1265
