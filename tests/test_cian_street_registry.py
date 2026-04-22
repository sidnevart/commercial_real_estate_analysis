from pathlib import Path

from parser.cian_street_registry import CianStreetRegistry


def test_registry_upsert_and_exact_lookup(tmp_path: Path):
    registry = CianStreetRegistry(
        db_path=tmp_path / "streets.db",
        simple_json_path=tmp_path / "simple.json",
        detailed_json_path=tmp_path / "detailed.json",
    )

    ok = registry.upsert(
        street_name="улица Тверская",
        street_id=563,
        city="Москва",
        source="test",
    )

    assert ok is True
    assert registry.find("улица Тверская", "москва") == 563


def test_registry_fuzzy_lookup(tmp_path: Path):
    registry = CianStreetRegistry(
        db_path=tmp_path / "streets.db",
        simple_json_path=tmp_path / "simple.json",
        detailed_json_path=tmp_path / "detailed.json",
    )

    registry.upsert(
        street_name="улица Тверская",
        street_id=563,
        city="Москва",
        source="test",
    )

    # Поменяли порядок слов + сокращение, но должен сработать fuzzy token sort
    assert registry.find("тверская ул.", "Москва") == 563


def test_registry_exports_json(tmp_path: Path):
    simple_path = tmp_path / "simple.json"
    detailed_path = tmp_path / "detailed.json"
    registry = CianStreetRegistry(
        db_path=tmp_path / "streets.db",
        simple_json_path=simple_path,
        detailed_json_path=detailed_path,
    )

    registry.upsert("улица Тверская", 563, city="Москва", source="test")
    s, d = registry.export_json()

    assert s.exists()
    assert d.exists()
    assert s == simple_path
    assert d == detailed_path
    assert "тверская" in s.read_text(encoding="utf-8").lower()
