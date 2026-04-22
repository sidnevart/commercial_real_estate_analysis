#!/usr/bin/env python3
from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
SMOKE_SCRIPT = ROOT / "scripts" / "smoke_market_to_evaluate.py"
LOG_DIR = ROOT / "logs"


CASES = [
    {
        "case_key": "lyubertsy_office",
        "municipality": "Люберцы",
        "address": "Россия, Московская область, Люберцы, микрорайон Зенино ЖК Самолёт, улица Барыкина, 3",
        "segment_button": "Офис",
        "area": "62",
        "deal_button": "Покупка",
    },
    {
        "case_key": "khimki_retail",
        "municipality": "Химки",
        "address": "Россия, Московская область, Химки, Юбилейный проспект, 1",
        "segment_button": "Стрит-ритейл",
        "area": "150",
        "deal_button": "Покупка",
    },
    {
        "case_key": "krasnogorsk_building",
        "municipality": "Красногорск",
        "address": "Россия, Московская область, Красногорск, Ильинское шоссе, 1А",
        "segment_button": "ОСЗ / здание",
        "area": "1000",
        "deal_button": "Покупка",
    },
    {
        "case_key": "balashikha_warehouse_rent",
        "municipality": "Балашиха",
        "address": "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
        "segment_button": "Склад",
        "area": "1000",
        "deal_button": "Аренда",
    },
    {
        "case_key": "podolsk_warehouse_sale",
        "municipality": "Подольск",
        "address": "Россия, Московская область, городской округ Подольск, деревня Бяконтово",
        "segment_button": "Склад",
        "area": "1492",
        "deal_button": "Покупка",
    },
    {
        "case_key": "domodedovo_industrial",
        "municipality": "Домодедово",
        "address": "Россия, Московская область, городской округ Домодедово, деревня Коченягино, промышленная зона Индустриальный парк Коченягино",
        "segment_button": "Производство",
        "area": "1000",
        "deal_button": "Покупка",
    },
    {
        "case_key": "vidnoe_land",
        "municipality": "Видное",
        "address": "Россия, Московская область, Ленинский городской округ, Видное, Белокаменное шоссе, 1",
        "segment_button": "Земля",
        "area": "1200",
        "deal_button": "Покупка",
    },
]


def main() -> int:
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    results = []

    for case in CASES:
        artifact = LOG_DIR / f"mo_complex_{case['case_key']}_{stamp}.json"
        cmd = [
            sys.executable,
            str(SMOKE_SCRIPT),
            "--address",
            case["address"],
            "--segment-button",
            case["segment_button"],
            "--area",
            case["area"],
            "--deal-button",
            case["deal_button"],
            "--expect-evaluate",
            "false",
            "--artifact",
            str(artifact),
        ]
        completed = subprocess.run(cmd, cwd=ROOT, check=False)
        result = dict(case)
        result["artifact"] = str(artifact)
        result["returncode"] = completed.returncode
        if artifact.exists():
            result["smoke"] = json.loads(artifact.read_text(encoding="utf-8"))
        results.append(result)

    matrix_path = LOG_DIR / f"mo_complex_segment_matrix_{stamp}.json"
    matrix_path.write_text(
        json.dumps(
            {
                "generated_at": datetime.now().isoformat(),
                "cases": results,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(matrix_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
