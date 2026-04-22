#!/usr/bin/env python3
"""Periodically sanitize local CIAN CSV registries using recent regression addresses."""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Dict, List


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_cases(path: Path, limit: int) -> list[dict]:
    if not path.exists():
        return []

    seen: set[str] = set()
    cases: list[dict] = []
    for line in reversed(path.read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        case = json.loads(line)
        address = str(case.get("address", "")).strip()
        if not address:
            continue
        key = "|".join(
            [
                address,
                str(case.get("district", "")),
                str(case.get("street", "")),
                str(case.get("city", "")),
                str(case.get("extra", {}).get("segment_key", "")),
            ]
        )
        if key in seen:
            continue
        seen.add(key)
        cases.append(case)
        if len(cases) >= limit:
            break

    cases.reverse()
    return cases


def _collect_candidate_ids(cases: list[dict], per_type_limit: int) -> Dict[str, set[str]]:
    from bot.analog_search import AnalogSearchService
    from parser.google_sheets import find_analogs_by_address_in_sheets

    ids_by_dataset: Dict[str, set[str]] = {"sale": set(), "rent": set()}

    for case in cases:
        address = str(case.get("address", "")).strip()
        district = str(case.get("district", "") or "").strip()
        street = str(case.get("street", "") or "").strip()
        city = str(case.get("city", "") or "").strip()
        segment_key = str(case.get("extra", {}).get("segment_key", "") or "office")
        radius_km = float(case.get("radius_km", 0.0) or 10.0)

        district, street, city = AnalogSearchService._resolve_search_location(
            address,
            district=district,
            street=street,
            city=city,
        )

        offers = find_analogs_by_address_in_sheets(
            address,
            radius_km,
            district=district,
            street=street,
            city=city,
            segment_key=segment_key,
        )
        grouped: Dict[str, List[str]] = defaultdict(list)
        for offer in offers:
            offer_id = str(getattr(offer, "id", "") or "").strip()
            offer_type = str(getattr(offer, "type", "") or "").strip().lower()
            if not offer_id or offer_type not in ids_by_dataset:
                continue
            grouped[offer_type].append(offer_id)

        for offer_type, offer_ids in grouped.items():
            ids_by_dataset[offer_type].update(offer_ids[:per_type_limit])

    return ids_by_dataset


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Sanitize recent stale CIAN CSV rows")
    parser.add_argument("--registry", default="data/analog_regressions.jsonl")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--per-type-limit", type=int, default=5)
    parser.add_argument("--rewrite", action="store_true")
    return parser


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()

    from scripts.prune_cian_csv import CSV_PATHS, load_csv_rows, prune_rows, write_csv_rows
    from bot.analog_search import AnalogSearchService

    cases = _load_cases(Path(args.registry), args.limit)
    ids_by_dataset = _collect_candidate_ids(cases, args.per_type_limit)

    summary = {
        "cases_loaded": len(cases),
        "datasets": [],
    }

    for dataset in ("sale", "rent"):
        offer_ids = sorted(ids_by_dataset.get(dataset, set()))
        path = CSV_PATHS[dataset]
        fieldnames, rows = load_csv_rows(path)

        kept_rows, removed_rows, checked_rows = prune_rows(
            rows,
            address_substrings=[],
            offer_ids=offer_ids,
            urls=[],
            validator=AnalogSearchService._is_offer_url_active_sync,
        )

        if args.rewrite and removed_rows:
            write_csv_rows(path, fieldnames, kept_rows)

        summary["datasets"].append(
            {
                "dataset": dataset,
                "candidate_offer_ids": offer_ids,
                "checked": len(checked_rows),
                "removed": len(removed_rows),
                "rewritten": bool(args.rewrite and removed_rows),
                "removed_offer_ids": [str(row.get("ID объявления", "") or "") for row in removed_rows],
            }
        )

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
