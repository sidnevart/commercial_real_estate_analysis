#!/usr/bin/env python3
"""
MO smoke matrix: one realistic Moscow-region case per supported segment.

Runs Telegram /market smoke sequentially and stores one JSON artifact per case,
plus an aggregated matrix artifact.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.smoke_market_to_evaluate import main as smoke_main  # type: ignore


DEFAULT_CASES = [
    {
        "case_key": "lyubertsy_office",
        "municipality": "Люберцы",
        "segment_button": "Офис",
        "address": "Московская область, Люберцы, микрорайон Зенино ЖК Самолёт, улица Барыкина, 3",
        "area": "62",
    },
    {
        "case_key": "khimki_retail",
        "municipality": "Химки",
        "segment_button": "Стрит-ритейл",
        "address": "Московская область, Химки, Юбилейный проспект, 1",
        "area": "150",
    },
    {
        "case_key": "krasnogorsk_building",
        "municipality": "Красногорск",
        "segment_button": "ОСЗ / здание",
        "address": "Московская область, Красногорск, Ильинское шоссе, 1А",
        "area": "1000",
    },
    {
        "case_key": "balashikha_warehouse",
        "municipality": "Балашиха",
        "segment_button": "Склад",
        "address": "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
        "area": "1200",
    },
    {
        "case_key": "domodedovo_industrial",
        "municipality": "Домодедово",
        "segment_button": "Производство",
        "address": "Россия, Московская область, городской округ Домодедово, деревня Коченягино, Индустриальный парк Коченягино промышленная зона",
        "area": "1000",
    },
    {
        "case_key": "vidnoe_land",
        "municipality": "Видное",
        "segment_button": "Земля",
        "address": "Московская область, Ленинский городской округ, г. Видное, Белокаменное шоссе, 1",
        "area": "1200",
    },
]


async def run_one(case: dict, log_dir: Path) -> dict:
    artifact = log_dir / f"mo_segment_{case['case_key']}.json"
    argv_backup = sys.argv[:]
    sys.argv = [
        "smoke_market_to_evaluate.py",
        "--address", case["address"],
        "--area", case["area"],
        "--segment-button", case["segment_button"],
        "--deal-button", "Покупка",
        "--expect-evaluate", "false",
        "--result-timeout-sec", "900",
        "--artifact", str(artifact),
    ]
    try:
        await smoke_main()
    except SystemExit:
        pass
    finally:
        sys.argv = argv_backup

    if artifact.exists():
        payload = json.loads(artifact.read_text(encoding="utf-8"))
    else:
        payload = {"success": False, "error": f"artifact missing: {artifact}"}

    payload["case_key"] = case["case_key"]
    payload["municipality"] = case["municipality"]
    payload["segment_button"] = case["segment_button"]
    return payload


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--artifact",
        default=str(ROOT / "logs" / "mo_segment_matrix.json"),
    )
    args = parser.parse_args()

    artifact_path = Path(args.artifact).resolve()
    log_dir = artifact_path.parent
    log_dir.mkdir(parents=True, exist_ok=True)

    results = []
    for case in DEFAULT_CASES:
        started_at = datetime.now().isoformat()
        try:
            payload = await run_one(case, log_dir)
            payload["started_at"] = started_at
            payload["finished_at"] = datetime.now().isoformat()
            results.append(payload)
        except Exception as exc:
            results.append(
                {
                    "case_key": case["case_key"],
                    "municipality": case["municipality"],
                    "segment_button": case["segment_button"],
                    "address": case["address"],
                    "area": case["area"],
                    "started_at": started_at,
                    "finished_at": datetime.now().isoformat(),
                    "success": False,
                    "error": str(exc),
                }
            )

    matrix = {
        "finished_at": datetime.now().isoformat(),
        "results": results,
    }
    artifact_path.write_text(json.dumps(matrix, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(matrix, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
