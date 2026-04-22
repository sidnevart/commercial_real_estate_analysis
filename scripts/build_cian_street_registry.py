#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Массовое пополнение локального CIAN street_id реестра.

Вход: TXT-файл (по строке: улица или полный адрес).
Выход: SQLite (data/cian_streets.db) + JSON (parser/data/*street*.json).
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path
from typing import List, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from parser.cian_parser_v2 import CianParserV2
from parser.cian_street_registry import normalize_city_name

log = logging.getLogger("build_cian_street_registry")


def read_lines(file_path: Path) -> List[str]:
    if not file_path.exists():
        raise FileNotFoundError(f"Файл не найден: {file_path}")
    return [line.strip() for line in file_path.read_text(encoding="utf-8").splitlines() if line.strip()]


def detect_city(parser: CianParserV2, text: str, default_city: str) -> str:
    if default_city:
        return normalize_city_name(default_city)
    _, city = parser.extract_district_and_city(text)
    return normalize_city_name(city)


def resolve_line(parser: CianParserV2, raw_text: str, default_city: str, treat_as_address: bool) -> Tuple[str, str, int | None]:
    city = detect_city(parser, raw_text, default_city)

    if treat_as_address:
        street = parser.extract_street_name(raw_text) or raw_text
    else:
        street = raw_text

    street = street.strip()
    if not street:
        return "", city, None

    street_id = parser.find_street_id(street, city)
    return street, city, street_id


def main() -> None:
    cli = argparse.ArgumentParser(description="Batch resolver CIAN street_id")
    cli.add_argument("--input", required=True, help="TXT файл со строками (улицы или адреса)")
    cli.add_argument("--city", default="", help="Фиксированный город для всех строк (опционально)")
    cli.add_argument("--addresses", action="store_true", help="Входной файл содержит полные адреса")
    cli.add_argument("--limit", type=int, default=0, help="Ограничить количество строк")
    cli.add_argument("--sleep", type=float, default=0.2, help="Пауза между запросами")
    cli.add_argument("--selenium", action="store_true", help="Разрешить Selenium fallback")
    cli.add_argument("--export-json", action="store_true", help="Экспортировать JSON после выполнения")
    cli.add_argument("--misses", default="", help="Файл для сохранения unresolved строк")
    args = cli.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    parser = CianParserV2(skip_driver_init=not args.selenium)

    rows = read_lines(Path(args.input))
    if args.limit and args.limit > 0:
        rows = rows[:args.limit]

    total = len(rows)
    success = 0
    misses: List[str] = []

    log.info("Старт batch street_id: rows=%s selenium=%s", total, args.selenium)

    for idx, raw_text in enumerate(rows, start=1):
        street, city, street_id = resolve_line(
            parser=parser,
            raw_text=raw_text,
            default_city=args.city,
            treat_as_address=args.addresses,
        )

        if street_id:
            success += 1
            log.info("[%s/%s] ✅ %s (%s) -> %s", idx, total, street, city or "any", street_id)
        else:
            misses.append(raw_text)
            log.info("[%s/%s] ❌ %s", idx, total, raw_text)

        if args.sleep > 0:
            time.sleep(args.sleep)

    if args.export_json and parser.street_registry:
        simple_path, detailed_path = parser.street_registry.export_json()
        log.info("Экспортировано JSON: %s, %s", simple_path, detailed_path)

    if args.misses:
        misses_path = Path(args.misses)
        misses_path.write_text("\n".join(misses), encoding="utf-8")
        log.info("Unresolved сохранены в %s (%s строк)", misses_path, len(misses))

    if parser.street_registry:
        log.info("Локальный registry count: %s", parser.street_registry.count())

    log.info("Готово: success=%s/%s, misses=%s", success, total, len(misses))

    try:
        parser.close_driver()
    except Exception:
        pass


if __name__ == "__main__":
    main()
