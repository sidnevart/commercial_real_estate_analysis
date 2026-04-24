"""
Прогон корпуса адресов через нормализацию + live-поиск и сверка с эталонными CIAN URL.

Использование:
    ./ci-venv/bin/python scripts/verify_address_corpus.py --dry-run --limit 5
    ./ci-venv/bin/python scripts/verify_address_corpus.py --group mo_go_village
    ./ci-venv/bin/python scripts/verify_address_corpus.py --id mogv-01

Ничего не мутирует в прод-данных. Live-поиск (без --dry-run) использует ChromeSingleton.
"""
import argparse
import asyncio
import json
import logging
import math
import os
import sys
from pathlib import Path
from typing import Any

import yaml

# Добавляем корень проекта в sys.path
_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(_ROOT))

from scripts.lib.cian_reference import parse_reference_url, _haversine_km

logger = logging.getLogger(__name__)


def _load_corpus(corpus_path: Path) -> list[dict]:
    with open(corpus_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return data.get("entries", [])


def _apply_filters(entries: list[dict], *, limit: int, group: str, entry_id: str) -> list[dict]:
    if entry_id:
        entries = [e for e in entries if e["id"] == entry_id]
    if group and group != "all":
        entries = [e for e in entries if e.get("group") == group]
    if limit > 0:
        entries = entries[:limit]
    return entries


def _geocode_compare(geocode_result: Any, expected: dict) -> dict:
    city_actual = (geocode_result.city or "").lower().strip()
    district_actual = (geocode_result.district or "").lower().strip()
    city_expected = (expected.get("city") or "").lower().strip()
    district_expected = (expected.get("district") or "").lower().strip()
    city_match = (city_actual == city_expected) or (not city_expected)
    district_match = (district_actual == district_expected) or (not district_expected)
    return {
        "city_expected": city_expected,
        "city_actual": city_actual,
        "district_expected": district_expected,
        "district_actual": district_actual,
        "city_match": city_match,
        "district_match": district_match,
        "match": city_match and district_match,
    }


def _url_params_compare(bot_map_url: str, target) -> dict:
    """Сравниваем параметры эталонного target с тем, что бот положил в search_map_url."""
    if not bot_map_url:
        return {"match": False, "reason": "no search_map_url on offers"}
    try:
        bot_target = parse_reference_url(bot_map_url)
    except Exception as e:
        return {"match": False, "reason": f"parse bot URL failed: {e}"}

    checks = {
        "deal_type": (bot_target.deal_type == target.deal_type),
        "offer_type": (not target.offer_type or bot_target.offer_type == target.offer_type),
        "office_type": (not target.office_type or bot_target.office_type == target.office_type),
        "minarea": (not target.minarea or bot_target.minarea == target.minarea),
        "maxarea": (not target.maxarea or bot_target.maxarea == target.maxarea),
        "region": (not target.region or bot_target.region == target.region),
    }
    failed = [k for k, v in checks.items() if not v]
    return {"checks": checks, "failed": failed, "match": not failed}


def _offers_radius_check(offers: list, target, area_range: list) -> dict:
    """Проверяем, что найденные офферы в радиусе target."""
    in_radius = []
    out_radius = []
    no_coords = []

    for o in offers:
        lat = getattr(o, "latitude", None) or getattr(o, "_lat", None)
        lon = getattr(o, "longitude", None) or getattr(o, "_lon", None)
        if lat is None or lon is None:
            no_coords.append(getattr(o, "address", str(o)))
            continue
        dist = _haversine_km(target.center_lat, target.center_lon, lat, lon)
        if dist <= target.radius_km * 1.3:
            in_radius.append(dist)
        else:
            out_radius.append({"address": getattr(o, "address", "?"), "dist_km": round(dist, 2)})

    return {
        "total": len(offers),
        "in_radius": len(in_radius),
        "out_of_radius": len(out_radius),
        "no_coords": len(no_coords),
        "out_of_radius_items": out_radius[:5],
        "match": len(out_radius) == 0,
    }


async def _process_entry(entry: dict, *, dry_run: bool, verbose: bool) -> dict:
    entry_id = entry["id"]
    address = entry["address"]
    segment = entry.get("segment", "office")
    deal_type = entry.get("deal_type", "rent")
    area_range = entry.get("area_range", [50, 200])
    expected = entry.get("expected", {})
    reference_urls = entry.get("reference_urls", [])
    expected_min_offers = entry.get("expected_min_offers", 0)

    result: dict = {
        "id": entry_id,
        "group": entry.get("group"),
        "address": address,
        "normalization": None,
        "url_params": {},
        "live_search": None,
        "overall_match": False,
        "diffs": [],
    }

    # ── 1. Геокодирование и сравнение с expected ──────────────────────────────
    try:
        from core.geocoder import GeocoderService
        geocoder = GeocoderService()
        geo_result = await geocoder.geocode(address)
        result["normalization"] = _geocode_compare(geo_result, expected)
        if not result["normalization"]["match"]:
            result["diffs"].append("normalization_mismatch")
    except Exception as e:
        result["normalization"] = {"error": str(e), "match": False}
        result["diffs"].append(f"geocode_error:{e}")
        logger.warning("Geocode failed for %s: %s", entry_id, e)

    # ── 2. Сверка параметров эталонных URL ───────────────────────────────────
    primary_target = None
    for ref in reference_urls:
        ref_kind = ref.get("kind", "map")
        ref_url = ref.get("url", "")
        try:
            target = parse_reference_url(ref_url)
        except Exception as e:
            result["url_params"][ref_kind] = {"error": str(e), "match": False}
            result["diffs"].append(f"ref_parse_error_{ref_kind}:{e}")
            continue
        # URL params comparison — нужен search_map_url от бота (недоступен без live search)
        # Заполним при наличии офферов
        result["url_params"][ref_kind] = {"target": {
            "center_lat": target.center_lat,
            "center_lon": target.center_lon,
            "radius_km": round(target.radius_km, 2),
            "region": target.region,
            "deal_type": target.deal_type,
            "offer_type": target.offer_type,
            "office_type": target.office_type,
            "minarea": target.minarea,
            "maxarea": target.maxarea,
        }}
        if ref.get("primary"):
            primary_target = target

    # ── 3. Live поиск (пропускается при --dry-run) ───────────────────────────
    if not dry_run:
        try:
            from parser.live_analog_search import search_analogs_live
            geo = result.get("normalization") or {}
            district = geo.get("district_actual") or expected.get("district") or ""
            city = geo.get("city_actual") or expected.get("city") or ""
            area = area_range[0] * 1.2

            sale_offers, rent_offers = await search_analogs_live(
                address=address,
                area=area,
                district=district,
                city=city,
                segment_key=segment,
                offer_types=(deal_type,),
            )
            offers = sale_offers if deal_type == "sale" else rent_offers
            result["live_search"] = {
                "offers_found": len(offers),
                "expected_min": expected_min_offers,
                "enough": len(offers) >= expected_min_offers,
            }

            # Сверка URL-параметров через search_map_url первого оффера
            first_map_url = next(
                (getattr(o, "search_map_url", "") for o in offers if getattr(o, "search_map_url", "")),
                "",
            )
            if primary_target and first_map_url:
                url_check = _url_params_compare(first_map_url, primary_target)
                result["url_params"]["bot_vs_primary"] = url_check
                if not url_check["match"]:
                    result["diffs"].append(f"url_params_mismatch:{url_check['failed']}")

            # Проверка радиуса (только если у офферов есть координаты)
            if primary_target and offers:
                radius_check = _offers_radius_check(offers, primary_target, area_range)
                result["live_search"]["radius_check"] = radius_check
                if not radius_check["match"]:
                    result["diffs"].append(
                        f"{radius_check['out_of_radius']}_offers_outside_radius"
                    )

            if len(offers) < expected_min_offers:
                result["diffs"].append(
                    f"too_few_offers:{len(offers)}<{expected_min_offers}"
                )

        except Exception as e:
            result["live_search"] = {"error": str(e), "offers_found": 0, "expected_min": expected_min_offers}
            result["diffs"].append(f"live_search_error:{e}")
            logger.warning("Live search failed for %s: %s", entry_id, e)

    result["overall_match"] = len(result["diffs"]) == 0
    return result


async def _run(args: argparse.Namespace) -> None:
    corpus_path = Path(args.corpus)
    if not corpus_path.exists():
        print(f"❌ Corpus file not found: {corpus_path}", file=sys.stderr)
        sys.exit(1)

    entries = _load_corpus(corpus_path)
    entries = _apply_filters(entries, limit=args.limit, group=args.group, entry_id=args.id)

    if not entries:
        print("⚠️  No entries after filtering", file=sys.stderr)
        return

    print(f"▶ Прогоняем {len(entries)} адресов (dry_run={args.dry_run})", file=sys.stderr)

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    ok = 0
    fail = 0
    with open(output_path, "w", encoding="utf-8") as out:
        for entry in entries:
            if args.verbose:
                print(f"  → {entry['id']}: {entry['address']}", file=sys.stderr)
            result = await _process_entry(entry, dry_run=args.dry_run, verbose=args.verbose)
            line = json.dumps(result, ensure_ascii=False)
            out.write(line + "\n")
            status = "✅" if result["overall_match"] else "❌"
            diffs = ", ".join(result["diffs"]) or "—"
            print(f"  {status} {result['id']}: {diffs}", file=sys.stderr)
            if result["overall_match"]:
                ok += 1
            else:
                fail += 1

    print(f"\n📊 Итого: {ok} ✅ / {fail} ❌  → {output_path}", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description="Верификация корпуса адресов против CIAN URL")
    parser.add_argument(
        "--corpus",
        default="tests/fixtures/mo_address_corpus.yaml",
        help="Путь к YAML-корпусу",
    )
    parser.add_argument("--limit", type=int, default=0, help="Сколько адресов прогнать (0=все)")
    parser.add_argument("--group", default="all", help="Фильтр по группе")
    parser.add_argument("--id", default="", help="Конкретный ID из корпуса")
    parser.add_argument(
        "--output",
        default="data/address_verification.jsonl",
        help="Путь к JSONL-отчёту",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Только нормализация, без live-поиска",
    )
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        logging.basicConfig(level=logging.DEBUG, stream=sys.stderr)
    else:
        logging.basicConfig(level=logging.WARNING, stream=sys.stderr)

    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
