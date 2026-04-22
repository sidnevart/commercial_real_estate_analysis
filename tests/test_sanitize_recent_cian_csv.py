def test_load_cases_deduplicates_recent_entries(tmp_path):
    from scripts.sanitize_recent_cian_csv import _load_cases

    registry = tmp_path / "analog_regressions.jsonl"
    registry.write_text(
        "\n".join(
            [
                '{"address":"Москва, Тверская 12","district":"","street":"","city":"","extra":{"segment_key":"office"}}',
                '{"address":"Москва, Тверская 12","district":"","street":"","city":"","extra":{"segment_key":"office"}}',
                '{"address":"Россия, Москва, Холодильный переулок, 3","district":"даниловский","street":"холодильный","city":"Москва","extra":{"segment_key":"office"}}',
            ]
        ),
        encoding="utf-8",
    )

    cases = _load_cases(registry, limit=10)
    assert len(cases) == 2
    assert cases[-1]["address"] == "Россия, Москва, Холодильный переулок, 3"


def test_collect_candidate_ids_groups_by_offer_type(monkeypatch):
    from scripts.sanitize_recent_cian_csv import _collect_candidate_ids
    from core.models import Offer

    monkeypatch.setattr(
        "bot.analog_search.AnalogSearchService._resolve_search_location",
        lambda address, district, street, city: (district, street, city),
    )

    def fake_find(*args, **kwargs):
        return [
            Offer(
                id="sale-1",
                title="Sale",
                address="Москва",
                area=100.0,
                price=1.0,
                url="https://www.cian.ru/sale/commercial/1/",
                type="sale",
                lot_uuid="uuid",
            ),
            Offer(
                id="rent-1",
                title="Rent",
                address="Москва",
                area=100.0,
                price=1.0,
                url="https://www.cian.ru/rent/commercial/2/",
                type="rent",
                lot_uuid="uuid",
            ),
        ]

    monkeypatch.setattr(
        "parser.google_sheets.find_analogs_by_address_in_sheets",
        fake_find,
    )

    ids = _collect_candidate_ids(
        [
            {
                "address": "Россия, Москва, Холодильный переулок, 3",
                "district": "даниловский",
                "street": "холодильный",
                "city": "Москва",
                "radius_km": 10.0,
                "extra": {"segment_key": "office"},
            }
        ],
        per_type_limit=5,
    )

    assert ids["sale"] == {"sale-1"}
    assert ids["rent"] == {"rent-1"}
