#!/usr/bin/env python3
"""
MAP Hit Report — агрегатор production-метрик Map API.

Парсит логи сервиса cre-bot.service (journalctl или файл) по строкам
    📡 MAP_HIT offer_type=... map=N list=M coords=yes/no deal=... segment=...
и выводит статистику:
  - map_calls / total_search_calls
  - avg map_offers per call
  - zero_response_rate (доля вызовов с map=0)
  - разбивка по deal_type, segment_key, coords

Использование:
    # На проде:
    python scripts/map_hit_report.py --since 7d
    python scripts/map_hit_report.py --logfile /var/log/cre-bot.log --since 24h

    # Локально (если есть файл логов):
    python scripts/map_hit_report.py --logfile logs/bot.log
"""
import argparse
import re
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timedelta


MAP_HIT_RE = re.compile(
    r"📡 MAP_HIT offer_type=(\S+) map=(\d+) list=(\d+) coords=(\S+) deal=(\S+) segment=(\S+)"
)


def parse_since(since_str: str) -> datetime:
    """Парсит строку типа '7d', '24h', '30m' в datetime."""
    now = datetime.now()
    m = re.match(r"^(\d+)([dhm])$", since_str.strip())
    if not m:
        raise ValueError(f"Неверный формат --since: {since_str}. Используйте 7d, 24h, 30m.")
    value, unit = int(m.group(1)), m.group(2)
    if unit == "d":
        return now - timedelta(days=value)
    if unit == "h":
        return now - timedelta(hours=value)
    if unit == "m":
        return now - timedelta(minutes=value)


def read_lines_journalctl(since: str) -> list:
    """Читает логи из journalctl."""
    try:
        result = subprocess.run(
            ["journalctl", "-u", "cre-bot.service", "--since", since, "--no-pager", "-o", "cat"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return result.stdout.splitlines()
    except FileNotFoundError:
        print("⚠️  journalctl не найден — используйте --logfile", file=sys.stderr)
        return []
    except Exception as e:
        print(f"⚠️  Ошибка journalctl: {e}", file=sys.stderr)
        return []


def read_lines_file(path: str) -> list:
    """Читает логи из файла."""
    try:
        with open(path, encoding="utf-8", errors="ignore") as f:
            return f.readlines()
    except Exception as e:
        print(f"❌ Не удалось открыть файл {path}: {e}", file=sys.stderr)
        sys.exit(1)


def analyze(lines: list) -> dict:
    """Парсит строки логов и возвращает статистику."""
    total_calls = 0
    zero_responses = 0
    total_map_offers = 0

    by_deal = defaultdict(lambda: {"calls": 0, "zero": 0, "map_total": 0})
    by_segment = defaultdict(lambda: {"calls": 0, "zero": 0, "map_total": 0})
    by_coords = defaultdict(lambda: {"calls": 0, "zero": 0, "map_total": 0})

    for line in lines:
        m = MAP_HIT_RE.search(line)
        if not m:
            continue

        offer_type, map_n, list_n, coords, deal, segment = m.groups()
        map_n = int(map_n)

        total_calls += 1
        total_map_offers += map_n
        if map_n == 0:
            zero_responses += 1

        by_deal[deal]["calls"] += 1
        by_deal[deal]["map_total"] += map_n
        if map_n == 0:
            by_deal[deal]["zero"] += 1

        by_segment[segment]["calls"] += 1
        by_segment[segment]["map_total"] += map_n
        if map_n == 0:
            by_segment[segment]["zero"] += 1

        by_coords[coords]["calls"] += 1
        by_coords[coords]["map_total"] += map_n
        if map_n == 0:
            by_coords[coords]["zero"] += 1

    return {
        "total_calls": total_calls,
        "zero_responses": zero_responses,
        "total_map_offers": total_map_offers,
        "by_deal": dict(by_deal),
        "by_segment": dict(by_segment),
        "by_coords": dict(by_coords),
    }


def print_report(stats: dict, since_str: str):
    """Выводит форматированный отчёт."""
    total = stats["total_calls"]
    zero = stats["zero_responses"]

    print(f"\n{'='*60}")
    print(f"  MAP API Hit Report  |  период: последние {since_str}")
    print(f"{'='*60}\n")

    if total == 0:
        print("⚠️  Не найдено строк MAP_HIT в логах за указанный период.")
        print("   Убедитесь что бот запущен и лог содержит строки '📡 MAP_HIT'")
        return

    zero_rate = zero / total * 100
    avg_pins = stats["total_map_offers"] / total

    print(f"  Всего вызовов MAP API:  {total}")
    print(f"  Вызовов с 0 пинов:      {zero}  ({zero_rate:.1f}%)")
    print(f"  Среднее пинов/вызов:    {avg_pins:.1f}")
    print()

    # Оценка
    if zero_rate < 15:
        verdict = "✅ zero_response_rate < 15% → Phase 3 (map_first_mode) возможна"
    elif zero_rate < 30:
        verdict = "⚠️  zero_response_rate 15-30% → Phase 2 full рекомендуется"
    else:
        verdict = "❌ zero_response_rate > 30% → Phase 2 full ОБЯЗАТЕЛЕН перед Phase 3"
    print(f"  Вердикт: {verdict}")
    print()

    # По deal_type
    print("  По deal_type:")
    for deal, s in sorted(stats["by_deal"].items()):
        zr = s["zero"] / s["calls"] * 100 if s["calls"] else 0
        avg = s["map_total"] / s["calls"] if s["calls"] else 0
        print(f"    {deal:8s}: {s['calls']:4d} вызовов, zero={s['zero']:3d} ({zr:.0f}%), avg_pins={avg:.1f}")

    print()
    # По segment
    print("  По segment:")
    for seg, s in sorted(stats["by_segment"].items()):
        zr = s["zero"] / s["calls"] * 100 if s["calls"] else 0
        avg = s["map_total"] / s["calls"] if s["calls"] else 0
        print(f"    {seg:12s}: {s['calls']:4d} вызовов, zero={s['zero']:3d} ({zr:.0f}%), avg_pins={avg:.1f}")

    print()
    # По coords
    print("  По наличию координат:")
    for coords, s in sorted(stats["by_coords"].items()):
        zr = s["zero"] / s["calls"] * 100 if s["calls"] else 0
        print(f"    coords={coords}: {s['calls']:4d} вызовов, zero={s['zero']:3d} ({zr:.0f}%)")

    print(f"\n{'='*60}\n")


def main():
    parser = argparse.ArgumentParser(description="MAP API Hit Report")
    parser.add_argument("--since", default="7d",
                        help="Период: 7d / 24h / 30m (default: 7d)")
    parser.add_argument("--logfile", default=None,
                        help="Путь к файлу логов (если не journalctl)")
    args = parser.parse_args()

    if args.logfile:
        lines = read_lines_file(args.logfile)
    else:
        # journalctl ожидает формат --since "7 days ago" или "2025-01-01"
        m = re.match(r"^(\d+)([dhm])$", args.since.strip())
        if m:
            value, unit = int(m.group(1)), m.group(2)
            unit_map = {"d": "days", "h": "hours", "m": "minutes"}
            since_jctl = f"{value} {unit_map[unit]} ago"
        else:
            since_jctl = args.since
        lines = read_lines_journalctl(since_jctl)

    stats = analyze(lines)
    print_report(stats, args.since)


if __name__ == "__main__":
    main()
