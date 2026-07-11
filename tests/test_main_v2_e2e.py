import asyncio
from datetime import datetime
from typing import List
from unittest.mock import MagicMock

import pytest

from core.models import Lot, Offer, PropertyClassification
import parser.main_v2 as main_v2


class DummyCianParser:
    """Упрощённый парсер, который не использует браузер и сеть."""

    def __init__(self) -> None:
        pass

    def extract_district_and_city(self, address: str):
        return "Арбат", "москва"

    def parse_offers_from_address(
        self,
        address: str,
        lot_property_category: str,
        lot_area: float,
        lot_uuid: str,
        max_pages: int = 1,
    ) -> tuple[list[Offer], list[Offer]]:
        sale = [
            Offer(
                id="sale-1",
                title="Офис продажа",
                address=address,
                area=lot_area,
                price=lot_area * 200_000,
                url="https://example.com/sale-1",
                type="sale",
                lot_uuid=lot_uuid,
            )
        ]
        rent = [
            Offer(
                id="rent-1",
                title="Офис аренда",
                address=address,
                area=lot_area,
                price=lot_area * 2_000,
                url="https://example.com/rent-1",
                type="rent",
                lot_uuid=lot_uuid,
            )
        ]
        for o in sale + rent:
            o.district = "Арбат"
            o.distance_to_lot = 1.0
        return sale, rent

    def __del__(self):
        pass


async def _run_main_v2_once(
    monkeypatch: pytest.MonkeyPatch,
    options: main_v2.ParserRunOptions | None = None,
):
    """Запускает main_v2 в сильно замоканном окружении."""

    async def fake_fetch_lots(max_pages: int = 1, strict: bool = False) -> List[Lot]:
        now = datetime.now()
        lot = Lot(
            id="lot-1",
            name="Тестовый лот",
            address="г Москва, ул Арбат, дом 10",
            coords=None,
            area=100.0,
            price=10_000_000.0,
            notice_number="N1",
            lot_number=1,
            auction_type="auction",
            sale_type="sale",
            law_reference="Закон",
            application_start=now,
            application_end=now,
            auction_start=now,
            cadastral_number="77:01:0000000:1",
            property_category="commercial",
            ownership_type="ownership",
            auction_step=100_000.0,
            deposit=1_000_000.0,
            recipient="Получатель",
            recipient_inn="7700000000",
            recipient_kpp="770001001",
            bank_name="Банк",
            bank_bic="044525225",
            bank_account="40702810900000000001",
            correspondent_account="30101810400000000225",
            auction_url="https://example.com/lot",
        )
        return [lot]

    # Мокаем зависимостей, которые требуют сети/БД/браузера
    monkeypatch.setattr(main_v2, "fetch_lots", fake_fetch_lots)
    monkeypatch.setattr(main_v2, "CianParserV2", DummyCianParser)

    monkeypatch.setattr(main_v2.offers_cache, "recalculate_districts_in_cache", lambda *args, **kwargs: 0)

    monkeypatch.setattr(main_v2.dedup_db, "is_duplicate", lambda lot: (False, {}))
    monkeypatch.setattr(main_v2.dedup_db, "add_lot", lambda lot: None)
    monkeypatch.setattr(main_v2.dedup_db, "mark_processed", lambda *args, **kwargs: None)
    monkeypatch.setattr(main_v2.dedup_db, "get_stats", lambda: {})

    persistence_calls = []
    monkeypatch.setattr(main_v2, "push_lots", lambda lots, sheet_name: persistence_calls.append(("lots", sheet_name)))
    monkeypatch.setattr(main_v2, "push_offers", lambda sheet_name, offers: persistence_calls.append(("offers", sheet_name)))
    monkeypatch.setattr(main_v2, "push_district_stats", lambda stats: persistence_calls.append(("districts", None)))
    monkeypatch.setattr(main_v2, "apply_all_formatting", lambda: persistence_calls.append(("format", None)) or True)

    async def fake_classify_property(lot: Lot) -> PropertyClassification:
        return PropertyClassification(category="test", size_category="100-200")

    monkeypatch.setattr(main_v2, "classify_property", fake_classify_property)

    # Отключаем реального бота
    monkeypatch.setattr(main_v2.bot_service, "initialize", lambda token=None: None)
    monkeypatch.setattr(main_v2.bot_service, "is_enabled", lambda: False)

    await main_v2.main_v2(max_pages=1, production_mode=False, options=options)
    return persistence_calls


def test_main_v2_e2e_smoke(monkeypatch: pytest.MonkeyPatch):
    """E2E-smoke: прогоняет main_v2 с замоканными внешними зависимостями."""
    asyncio.run(_run_main_v2_once(monkeypatch))


def test_bounded_smoke_does_not_persist_or_notify(monkeypatch: pytest.MonkeyPatch):
    options = main_v2.ParserRunOptions(
        max_torgi_pages=1,
        max_lots=1,
        max_cian_pages=1,
        persist=False,
        notify=False,
    )

    persistence_calls = asyncio.run(_run_main_v2_once(monkeypatch, options))

    assert persistence_calls == []


def test_production_does_not_commit_dedup_before_cian_starts(
    monkeypatch: pytest.MonkeyPatch,
):
    from parser.chrome_singleton import CianAccessBlockedError

    async def fake_fetch_lots(max_pages: int = 1, strict: bool = False) -> List[Lot]:
        now = datetime.now()
        return [
            Lot(
                id="retry-after-waf",
                name="Лот для повтора",
                address="г Москва, ул Арбат, дом 10",
                coords=None,
                area=100.0,
                price=10_000_000.0,
                notice_number="N-WAF",
                lot_number=1,
                auction_type="auction",
                sale_type="sale",
                law_reference="Закон",
                application_start=now,
                application_end=now,
                auction_start=now,
                cadastral_number="77:01:0000000:2",
                property_category="commercial",
                ownership_type="ownership",
                auction_step=100_000.0,
                deposit=1_000_000.0,
                recipient="Получатель",
                recipient_inn="7700000000",
                recipient_kpp="770001001",
                bank_name="Банк",
                bank_bic="044525225",
                bank_account="40702810900000000001",
                correspondent_account="30101810400000000225",
                auction_url="https://example.com/retry-after-waf",
            )
        ]

    class BlockedCianParser:
        def __init__(self):
            raise CianAccessBlockedError("cian-captcha")

    add_lot = MagicMock()
    monkeypatch.setattr(main_v2, "fetch_lots", fake_fetch_lots)
    monkeypatch.setattr(main_v2, "CianParserV2", BlockedCianParser)
    monkeypatch.setattr(main_v2, "setup_all_headers", lambda: True)
    monkeypatch.setattr(main_v2.dedup_db, "is_duplicate", lambda _lot: (False, None))
    monkeypatch.setattr(main_v2.dedup_db, "add_lot", add_lot)
    monkeypatch.setattr(main_v2.bot_service, "initialize", lambda _token=None: None)
    monkeypatch.setattr(main_v2.bot_service, "is_enabled", lambda: False)
    with pytest.raises(CianAccessBlockedError):
        asyncio.run(main_v2.main_v2(max_pages=1, production_mode=True))

    add_lot.assert_not_called()
