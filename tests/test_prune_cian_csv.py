from pathlib import Path


def test_row_matches_filters_by_address_and_id():
    from scripts.prune_cian_csv import row_matches_filters

    row = {
        "Адрес": "Россия, Москва, Холодильный переулок, 3",
        "ID объявления": "325396941",
        "Ссылка": "https://www.cian.ru/rent/commercial/325396941/",
    }

    assert row_matches_filters(
        row,
        address_substrings=["холодильный"],
        offer_ids=[],
        urls=[],
    )
    assert row_matches_filters(
        row,
        address_substrings=[],
        offer_ids=["325396941"],
        urls=[],
    )
    assert row_matches_filters(
        row,
        address_substrings=[],
        offer_ids=[],
        urls=["https://www.cian.ru/rent/commercial/325396941"],
    )


def test_prune_rows_removes_only_invalid_matches():
    from scripts.prune_cian_csv import prune_rows

    rows = [
        {
            "Адрес": "Россия, Москва, Холодильный переулок, 3",
            "ID объявления": "325396941",
            "Ссылка": "https://www.cian.ru/rent/commercial/325396941/",
        },
        {
            "Адрес": "Россия, Москва, Холодильный переулок, 3",
            "ID объявления": "323827925",
            "Ссылка": "https://www.cian.ru/rent/commercial/323827925/",
        },
        {
            "Адрес": "Россия, Москва, Тверская улица, 1",
            "ID объявления": "300000001",
            "Ссылка": "https://www.cian.ru/rent/commercial/300000001/",
        },
    ]

    def validator(url: str) -> bool:
        return not url.endswith("/325396941/")

    kept_rows, removed_rows, checked_rows = prune_rows(
        rows,
        address_substrings=["холодильный"],
        offer_ids=[],
        urls=[],
        validator=validator,
    )

    assert len(checked_rows) == 2
    assert [row["ID объявления"] for row in removed_rows] == ["325396941"]
    assert [row["ID объявления"] for row in kept_rows] == ["323827925", "300000001"]


def test_write_csv_rows_round_trip(tmp_path: Path):
    from scripts.prune_cian_csv import load_csv_rows, write_csv_rows

    path = tmp_path / "sample.csv"
    fieldnames = ["Адрес", "ID объявления", "Ссылка"]
    rows = [
        {
            "Адрес": "Россия, Москва, Холодильный переулок, 3",
            "ID объявления": "323827925",
            "Ссылка": "https://www.cian.ru/rent/commercial/323827925/",
        }
    ]

    write_csv_rows(path, fieldnames, rows)
    loaded_fields, loaded_rows = load_csv_rows(path)

    assert loaded_fields == fieldnames
    assert loaded_rows == rows
