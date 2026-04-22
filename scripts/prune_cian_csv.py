#!/usr/bin/env python3
"""
Targeted sanitation for local CIAN CSV registries.

Usage examples:
  python3 scripts/prune_cian_csv.py --dataset rent --address-substring "Холодильный"
  python3 scripts/prune_cian_csv.py --dataset rent --offer-id 322490939 --offer-id 325396941 --rewrite
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Callable, Dict, List, Tuple


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


CSV_PATHS: Dict[str, Path] = {
    "sale": ROOT / "cian_sale_all.csv",
    "rent": ROOT / "cian_rent_all.csv",
}


def load_csv_rows(path: Path) -> Tuple[List[str], List[dict]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        return list(reader.fieldnames or []), list(reader)


def row_matches_filters(
    row: dict,
    *,
    address_substrings: List[str],
    offer_ids: List[str],
    urls: List[str],
) -> bool:
    row_address = str(row.get("Адрес", "") or "").lower()
    row_offer_id = str(row.get("ID объявления", "") or "").strip()
    row_url = str(row.get("Ссылка", "") or "").strip().rstrip("/")

    if offer_ids and row_offer_id in offer_ids:
        return True
    if urls and row_url in urls:
        return True
    if address_substrings and any(substr in row_address for substr in address_substrings):
        return True
    return False


def prune_rows(
    rows: List[dict],
    *,
    address_substrings: List[str],
    offer_ids: List[str],
    urls: List[str],
    validator: Callable[[str], bool],
    limit: int = 0,
) -> Tuple[List[dict], List[dict], List[dict]]:
    kept_rows: List[dict] = []
    removed_rows: List[dict] = []
    checked_rows: List[dict] = []
    checked_count = 0

    for row in rows:
        if row_matches_filters(
            row,
            address_substrings=address_substrings,
            offer_ids=offer_ids,
            urls=urls,
        ):
            if limit > 0 and checked_count >= limit:
                kept_rows.append(row)
                continue

            checked_count += 1
            checked_rows.append(row)
            url = str(row.get("Ссылка", "") or "").strip()
            if validator(url):
                kept_rows.append(row)
            else:
                removed_rows.append(row)
            continue

        kept_rows.append(row)

    return kept_rows, removed_rows, checked_rows


def write_csv_rows(path: Path, fieldnames: List[str], rows: List[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Prune unpublished rows from local CIAN CSV files")
    parser.add_argument("--dataset", choices=["sale", "rent", "both"], default="both")
    parser.add_argument("--address-substring", action="append", default=[])
    parser.add_argument("--offer-id", action="append", default=[])
    parser.add_argument("--url", action="append", default=[])
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--rewrite", action="store_true")
    return parser


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()

    address_substrings = [str(value).strip().lower() for value in args.address_substring if str(value).strip()]
    offer_ids = [str(value).strip() for value in args.offer_id if str(value).strip()]
    urls = [str(value).strip().rstrip("/") for value in args.url if str(value).strip()]

    if not address_substrings and not offer_ids and not urls:
        parser.error("At least one filter is required: --address-substring, --offer-id or --url")

    from bot.analog_search import AnalogSearchService

    datasets = ["sale", "rent"] if args.dataset == "both" else [args.dataset]
    summary: List[dict] = []

    for dataset in datasets:
        path = CSV_PATHS[dataset]
        fieldnames, rows = load_csv_rows(path)
        kept_rows, removed_rows, checked_rows = prune_rows(
            rows,
            address_substrings=address_substrings,
            offer_ids=offer_ids,
            urls=urls,
            validator=AnalogSearchService._is_offer_url_active_sync,
            limit=args.limit,
        )

        if args.rewrite and removed_rows:
            write_csv_rows(path, fieldnames, kept_rows)

        summary.append(
            {
                "dataset": dataset,
                "path": str(path),
                "checked": len(checked_rows),
                "removed": len(removed_rows),
                "kept": len(kept_rows),
                "rewritten": bool(args.rewrite and removed_rows),
                "removed_offer_ids": [str(row.get("ID объявления", "") or "") for row in removed_rows],
                "removed_urls": [str(row.get("Ссылка", "") or "") for row in removed_rows],
            }
        )

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
