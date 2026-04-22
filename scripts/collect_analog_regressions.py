#!/usr/bin/env python3
"""Collect analog regression cases from existing FAILED E2E reports."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path


def _extract_address(report: dict) -> str:
    for step in report.get("steps", []):
        if step.get("step_type") != "send_message":
            continue
        text = str(step.get("data", {}).get("text", "")).strip()
        if not text or text.startswith("/"):
            continue
        if text.startswith("http://") or text.startswith("https://"):
            continue
        if any(char.isdigit() for char in text) and any(char.isalpha() for char in text):
            return text
    return ""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reports-dir", default="logs")
    parser.add_argument("--output", default="data/analog_regressions.jsonl")
    args = parser.parse_args()

    reports_dir = Path(args.reports_dir)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    existing: set[str] = set()
    if output_path.exists():
        for line in output_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                existing.add(line.strip())

    added = 0
    for report_path in sorted(reports_dir.glob("*_FAILED.json")):
        try:
            report = json.loads(report_path.read_text(encoding="utf-8"))
        except Exception:
            continue

        address = _extract_address(report)
        if not address:
            continue

        payload = {
            "captured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "source": "failed_report_seed",
            "reason": "failed_e2e_report",
            "flow": report.get("test_name", report_path.stem),
            "address": address,
            "district": "",
            "street": "",
            "city": "",
            "area": 0.0,
            "radius_km": 0.0,
            "sale_count": 0,
            "rent_count": 0,
            "extra": {
                "report_file": str(report_path),
                "errors": report.get("errors", []),
            },
        }

        line = json.dumps(payload, ensure_ascii=False)
        if line in existing:
            continue

        with output_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        existing.add(line)
        added += 1

    print(f"added={added} output={output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
