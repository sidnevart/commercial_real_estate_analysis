#!/usr/bin/env python3
"""
Probe-runner для диагностики MAP API CIAN.

Прогоняет CianMapSearcher.probe() на 5 эталонных точках и выводит таблицу:
  - попадание XHR (yes/no)
  - число пинов
  - JSON-paths, в которых нашлись данные
  - вес ответа

Использование:
    python scripts/probe_map_urls.py [--segment office|retail] [--deal rent|sale]
    python scripts/probe_map_urls.py > docs/map_probe_baseline.md

Требования: Chrome запущен (ChromeSingleton), env переменные настроены.
"""
import argparse
import sys
import os
import time
from pathlib import Path

# Добавляем корень проекта в PYTHONPATH
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

# Эталонные точки
PROBE_POINTS = [
    {
        "name": "URL пользователя (Южное Бутово)",
        "lat": 55.64996,
        "lon": 37.50726,
        "segment": "office",
        "deal": "rent",
    },
    {
        "name": "Высокая плотность (Садовое кольцо)",
        "lat": 55.7558,
        "lon": 37.6173,
        "segment": "office",
        "deal": "rent",
    },
    {
        "name": "МО (Балашиха)",
        "lat": 55.7969,
        "lon": 37.9383,
        "segment": "office",
        "deal": "sale",
    },
    {
        "name": "Retail сегмент (центр)",
        "lat": 55.7558,
        "lon": 37.6173,
        "segment": "retail",
        "deal": "sale",
    },
    {
        "name": "Дальние пригороды (Домодедово)",
        "lat": 55.4297,
        "lon": 37.7617,
        "segment": "office",
        "deal": "rent",
    },
]


def main():
    parser = argparse.ArgumentParser(description="Probe CIAN Map API")
    parser.add_argument("--segment", default=None, help="Фильтр по сегменту")
    parser.add_argument("--deal", default=None, help="Фильтр по типу сделки")
    parser.add_argument("--timeout", type=int, default=15, help="Секунд ожидания XHR")
    args = parser.parse_args()

    try:
        from parser.chrome_singleton import ChromeSingleton
        from parser.cian_map_search import CianMapSearcher, MOSCOW_REGION_ID, MOSCOW_OBLAST_REGION_ID
    except ImportError as e:
        print(f"❌ Ошибка импорта: {e}", file=sys.stderr)
        print("Запустите скрипт из корня проекта.", file=sys.stderr)
        sys.exit(1)

    print("# Map API Probe Baseline")
    print(f"\nДата: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"zoom: 15 (fixed)")
    print()

    # Инициализация Chrome
    print("🔧 Инициализация Chrome...", file=sys.stderr)
    chrome = ChromeSingleton()
    driver = chrome.get_driver()
    searcher = CianMapSearcher(driver)
    print("✅ Chrome готов", file=sys.stderr)

    print("| # | Точка | Сегмент/Deal | XHR | Пинов | JSON-path | Ответ KB |")
    print("|---|-------|-------------|-----|-------|-----------|----------|")

    mo_cities = {"балашиха", "люберцы", "мытищи", "подольск", "красногорск",
                 "домодедово", "одинцово", "щёлково", "серпухов", "ногинск"}

    for i, point in enumerate(PROBE_POINTS, 1):
        if args.segment and point["segment"] != args.segment:
            continue
        if args.deal and point["deal"] != args.deal:
            continue

        city_norm = point.get("city", "").lower()
        region_id = MOSCOW_OBLAST_REGION_ID if city_norm in mo_cities else MOSCOW_REGION_ID

        try:
            result = searcher.probe(
                lat=point["lat"],
                lon=point["lon"],
                deal_type=point["deal"],
                segment_key=point["segment"],
                region_id=region_id,
                wait_sec=args.timeout,
            )
        except Exception as e:
            print(f"| {i} | {point['name']} | {point['segment']}/{point['deal']} | ❌ | ERR | {e} | - |")
            continue

        xhrs = result.get("intercepted_urls", [])
        pins = result.get("pins", [])
        json_paths = result.get("json_paths_found", [])
        response_kb = result.get("response_bytes", 0) / 1024

        xhr_ok = "✅" if xhrs else "❌"
        paths_str = ", ".join(json_paths[:3]) if json_paths else "—"

        print(f"| {i} | {point['name']} | {point['segment']}/{point['deal']} | {xhr_ok} | {len(pins)} | {paths_str} | {response_kb:.1f} |")

        # Небольшая пауза между запросами
        time.sleep(3)

    print()
    print("## Метрика решения Phase 2/3")
    print("- zero_response_rate < 15% → Phase 3 (map_first_mode) возможна")
    print("- zero_response_rate ≥ 15% → Phase 2 full (CDP injection, retry) обязателен")
    print()
    print(f"Сгенерировано: {time.strftime('%Y-%m-%d %H:%M:%S')}")


if __name__ == "__main__":
    main()
