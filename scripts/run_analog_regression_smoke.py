#!/usr/bin/env python3
"""Run analog regression cases from JSONL registry."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from bot.analog_search import AnalogSearchService


def _load_cases(path: Path, limit: int) -> list[dict]:
    cases: list[dict] = []
    if not path.exists():
        return cases

    seen: set[str] = set()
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
                str(case.get("area", 0.0)),
                str(case.get("city", "")),
                str(case.get("district", "")),
                str(case.get("street", "")),
                str(
                    case.get("segment_key")
                    or (case.get("extra", {}) or {}).get("segment_key", "")
                ),
                str(case.get("flow", "")),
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


async def _run_case(case: dict) -> dict:
    radius_km = float(case.get("radius_km", 0.0) or 0.0) or None
    area = float(case.get("area", 0.0) or 0.0)
    analogs = await AnalogSearchService.find_analogs_for_address(
        address=str(case.get("address", "")),
        radius_km=radius_km,
        district=str(case.get("district", "")),
        street=str(case.get("street", "")),
        city=str(case.get("city", "")),
        area=area,
    )
    return {
        "address": case.get("address", ""),
        "reason": case.get("reason", ""),
        "analog_count": len(analogs),
        "success": len(analogs) > 0,
    }


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", default="data/analog_regressions.jsonl")
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()

    cases = _load_cases(Path(args.registry), args.limit)
    if not cases:
        print("no_cases")
        return 0

    results = []
    for case in cases:
        results.append(await _run_case(case))

    failures = [result for result in results if not result["success"]]
    for result in results:
        print(json.dumps(result, ensure_ascii=False))

    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
