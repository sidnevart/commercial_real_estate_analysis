"""Валидация схемы YAML-корпуса адресов."""
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).parent.parent))

CORPUS_PATH = Path(__file__).parent / "fixtures" / "mo_address_corpus.yaml"

VALID_GROUPS = {"simple_moscow", "mo_go_village", "borderline"}
VALID_SEGMENTS = {"office", "retail", "warehouse", "industrial", "building", "land"}
VALID_DEAL_TYPES = {"rent", "sale"}
VALID_URL_KINDS = {"map", "list"}
REQUIRED_ENTRY_FIELDS = {"id", "group", "address", "segment", "area_range", "deal_type", "expected", "reference_urls"}
REQUIRED_EXPECTED_FIELDS = {"city", "district", "region_id"}


@pytest.fixture(scope="module")
def corpus() -> dict:
    assert CORPUS_PATH.exists(), f"Corpus not found: {CORPUS_PATH}"
    with open(CORPUS_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


@pytest.fixture(scope="module")
def entries(corpus) -> list[dict]:
    return corpus.get("entries", [])


class TestCorpusRoot:
    def test_version_present(self, corpus):
        assert "version" in corpus

    def test_entries_present(self, corpus):
        assert "entries" in corpus
        assert isinstance(corpus["entries"], list)

    def test_entries_count(self, entries):
        assert 20 <= len(entries) <= 30, f"Expected 20-30 entries, got {len(entries)}"


class TestEntryIds:
    def test_ids_unique(self, entries):
        ids = [e["id"] for e in entries]
        assert len(ids) == len(set(ids)), "Duplicate IDs found"

    def test_ids_nonempty(self, entries):
        for e in entries:
            assert e.get("id"), f"Empty id in entry: {e}"


class TestEntryFields:
    @pytest.mark.parametrize("field", sorted(REQUIRED_ENTRY_FIELDS))
    def test_required_field_present(self, entries, field):
        missing = [e["id"] for e in entries if field not in e]
        assert not missing, f"Field '{field}' missing in: {missing}"

    def test_group_valid(self, entries):
        bad = [e["id"] for e in entries if e.get("group") not in VALID_GROUPS]
        assert not bad, f"Invalid group in: {bad}"

    def test_segment_valid(self, entries):
        bad = [e["id"] for e in entries if e.get("segment") not in VALID_SEGMENTS]
        assert not bad, f"Invalid segment in: {bad}"

    def test_deal_type_valid(self, entries):
        bad = [e["id"] for e in entries if e.get("deal_type") not in VALID_DEAL_TYPES]
        assert not bad, f"Invalid deal_type in: {bad}"

    def test_area_range_format(self, entries):
        for e in entries:
            ar = e.get("area_range")
            assert isinstance(ar, list) and len(ar) == 2, f"{e['id']}: area_range must be [min, max]"
            assert ar[0] > 0 and ar[1] > ar[0], f"{e['id']}: area_range must be [min, max] with min>0, max>min"

    def test_expected_fields(self, entries):
        for e in entries:
            exp = e.get("expected", {})
            missing = REQUIRED_EXPECTED_FIELDS - set(exp.keys())
            assert not missing, f"{e['id']}: missing expected fields: {missing}"

    def test_expected_min_offers_nonnegative(self, entries):
        bad = [e["id"] for e in entries if e.get("expected_min_offers", 0) < 0]
        assert not bad, f"Negative expected_min_offers in: {bad}"


class TestReferenceUrls:
    def test_each_entry_has_reference_urls(self, entries):
        bad = [e["id"] for e in entries if not e.get("reference_urls")]
        assert not bad, f"No reference_urls in: {bad}"

    def test_each_entry_has_primary_url(self, entries):
        bad = []
        for e in entries:
            has_primary = any(r.get("primary") for r in e.get("reference_urls", []))
            if not has_primary:
                bad.append(e["id"])
        assert not bad, f"No primary reference_url in: {bad}"

    def test_url_kind_valid(self, entries):
        bad = []
        for e in entries:
            for r in e.get("reference_urls", []):
                if r.get("kind") not in VALID_URL_KINDS:
                    bad.append(f"{e['id']}:{r.get('kind')}")
        assert not bad, f"Invalid URL kind in: {bad}"

    def test_urls_nonempty(self, entries):
        bad = []
        for e in entries:
            for r in e.get("reference_urls", []):
                if not r.get("url"):
                    bad.append(e["id"])
        assert not bad, f"Empty URL in: {bad}"

    def test_urls_parseable(self, entries):
        from scripts.lib.cian_reference import parse_reference_url
        errors = []
        for e in entries:
            for r in e.get("reference_urls", []):
                try:
                    parse_reference_url(r["url"])
                except Exception as exc:
                    errors.append(f"{e['id']} ({r['kind']}): {exc}")
        assert not errors, "Failed to parse reference URLs:\n" + "\n".join(errors)


class TestGroupDistribution:
    def test_simple_moscow_count(self, entries):
        count = sum(1 for e in entries if e.get("group") == "simple_moscow")
        assert count >= 5, f"Expected ≥5 simple_moscow, got {count}"

    def test_mo_go_village_count(self, entries):
        count = sum(1 for e in entries if e.get("group") == "mo_go_village")
        assert count >= 8, f"Expected ≥8 mo_go_village, got {count}"

    def test_borderline_count(self, entries):
        count = sum(1 for e in entries if e.get("group") == "borderline")
        assert count >= 5, f"Expected ≥5 borderline, got {count}"
