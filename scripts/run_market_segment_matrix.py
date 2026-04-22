#!/usr/bin/env python3
"""
Batch smoke matrix for /market -> result -> evaluate button across all segments.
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


SEGMENTS = [
    ("office", "Офис"),
    ("retail", "Стрит-ритейл"),
    ("building", "ОСЗ / здание"),
    ("warehouse", "Склад"),
    ("industrial", "Производство"),
    ("land", "Земля"),
]


async def run_one(label: str, button_text: str, address: str, area: str, log_dir: Path) -> dict:
    artifact = log_dir / f"segment_smoke_{label}.json"
    argv_backup = sys.argv[:]
    sys.argv = [
        "smoke_market_to_evaluate.py",
        "--address", address,
        "--area", area,
        "--segment-button", button_text,
        "--artifact", str(artifact),
    ]
    try:
        await smoke_main()
    except SystemExit:
        pass
    finally:
        sys.argv = argv_backup

    if artifact.exists():
        return json.loads(artifact.read_text(encoding="utf-8"))
    return {"success": False, "error": f"artifact missing: {artifact}"}


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--address", default="Москва, Ленинский пр-т 42")
    parser.add_argument("--area", default="42")
    parser.add_argument("--artifact", default=str(ROOT / "logs" / "segment_smoke_matrix.json"))
    args = parser.parse_args()

    log_dir = Path(args.artifact).resolve().parent
    log_dir.mkdir(parents=True, exist_ok=True)

    results = []
    for label, button_text in SEGMENTS:
        started_at = datetime.now().isoformat()
        try:
            payload = await run_one(label, button_text, args.address, args.area, log_dir)
            payload["segment_key"] = label
            payload["segment_button"] = button_text
            payload["started_at"] = started_at
            results.append(payload)
        except Exception as exc:
            results.append({
                "segment_key": label,
                "segment_button": button_text,
                "started_at": started_at,
                "finished_at": datetime.now().isoformat(),
                "success": False,
                "error": str(exc),
            })

    matrix = {
        "address": args.address,
        "area": args.area,
        "finished_at": datetime.now().isoformat(),
        "results": results,
    }
    artifact_path = Path(args.artifact)
    artifact_path.write_text(json.dumps(matrix, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(matrix, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
