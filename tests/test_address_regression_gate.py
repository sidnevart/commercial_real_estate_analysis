from core.models import Offer
from pathlib import Path


def _offer(source: str, original_source: str = "") -> Offer:
    return Offer(
        id="1",
        title="offer",
        address="Москва",
        area=100.0,
        price=10_000_000.0,
        url="",
        type="sale",
        lot_uuid="test",
        source=source,
        original_source=original_source,
    )


def test_live_proof_rejects_historical_snapshot_only():
    from scripts.run_address_regression import is_live_derived_offer

    assert is_live_derived_offer(_offer("historical_csv")) is False


def test_live_proof_accepts_direct_and_live_derived_cache_offers():
    from scripts.run_address_regression import is_live_derived_offer

    assert is_live_derived_offer(_offer("live")) is True
    assert is_live_derived_offer(_offer("map_api")) is True
    assert is_live_derived_offer(_offer("offers_cache", "live")) is True


def test_regression_runner_uses_graceful_runtime_shutdown():
    source = (
        Path(__file__).resolve().parents[1] / "scripts" / "run_address_regression.py"
    ).read_text(encoding="utf-8")

    assert "os._exit" not in source
    assert "shutdown_live_search_executor" in source
    assert "get_chrome().quit()" in source


def test_registry_case_preserves_segment_contract():
    from scripts.run_address_regression import build_case

    case = build_case(
        [
            {
                "address": "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
                "area": 1200.0,
                "flow": "market_warehouse_sale",
                "extra": {"segment_key": "warehouse"},
            },
            {
                "address": "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
                "area": 100.0,
                "reason": "runtime_failure_without_domain_contract",
            },
        ],
        "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
        radius_km=10.0,
        area=100.0,
    )

    assert case["segment_key"] == "warehouse"
    assert case["required_offer_types"] == ("sale",)
