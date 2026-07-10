from core.models import Offer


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
