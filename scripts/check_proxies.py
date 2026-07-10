#!/usr/bin/env python3
"""Проверка живости прокси из proxies.txt.

Прокси в этом проекте используются для ``parser/torgi_async.py`` (aiohttp,
загрузка лотов с torgi.gov.ru) и теперь — для Chrome (``USE_PROXIES`` в
``parser/chrome_singleton.py``, работа в другой сессии). Этот скрипт проверяет
сами прокси (входы), не запуская Chrome/CIAN.

Форматы ``proxies.txt`` поддерживаются все, что умеет ``parser.proxy_pool``:
``ip:port``, ``ip:port:user:pass``, ``ip:port@user:pass``, ``http://user:pass@ip:port``.
Парсинг делегируется в ``parser.proxy_pool.list_proxies()`` (единственный источник
правды о формате — синхрон с парсером).

На каждый прокси:
  1. TCP-коннект к host:port (timeout 5s).
  2. HTTP-запрос через прокси к api.ipify.org (liveness) — подтверждает маршрутизацию
     и даёт exit IP. ВАЖНО: httpbin.org многие провайдеры блокируют (403 на CONNECT),
     поэтому он НЕ подходит как тест-цель — живой прокси выглядит мёртвым.
  3. Геолокация выходного IP (http://ip-api.com/json/<ip>) — страна/город.
  4. ``--targets``: доп. проверка реальных целей проекта (cian.ru,
     torgi.gov.ru). Для CIAN антибот/WAF-страница считается непригодным
     маршрутом, даже если HTTP-статус равен 200.

ВНИМАНИЕ: провайдеры часто душат параллельные соединения с одного аккаунта
(5 concurrent → все отваливаются). Default ``--jobs 2``. Если видите «все
мёртвые» при живом TCP — снижайте ``--jobs`` до 1.

Отчёт: терминальная таблица + ``reports/proxy_<ts>.md``. Не падает на мёртвых,
``Ctrl+C`` → частичный отчёт. Exit 1 если ни один прокси не жив.
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import ssl
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

PROJ = Path(__file__).resolve().parent.parent
os.chdir(PROJ)
sys.path.insert(0, str(PROJ))
REPORTS_DIR = PROJ / "reports"

from parser.proxy_pool import ProxyPool  # noqa: E402


def tcp_check(host: str, port: int, timeout: float = 5.0) -> tuple[bool, float]:
    t0 = time.monotonic()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, time.monotonic() - t0
    except Exception:  # noqa: BLE001
        return False, time.monotonic() - t0


# Тест-цель для liveness. НЕ httpbin.org — многие провайдеры прокси блокируют
# echo/IP-сервисы (httpbin, ifconfig) и отдают 403 на CONNECT, из-за чего живой
# прокси выглядит «мёртвым». ipify.org провайдеры обычно не блокируют.
LIVENESS_URL = "https://api.ipify.org?format=json"

# Реальные цели проекта (для отчёта по reachability, --targets).
TARGET_URLS = {
    "cian": "https://www.cian.ru/",
    "torgi": (
        "https://torgi.gov.ru/new/api/public/lotcards/search"
        "?dynSubjRF=78,53&biddType=178FZ,1041PP,229FZ,701PP,ZKPT,KGU"
        "&catCode=7&lotStatus=PUBLISHED,APPLICATIONS_SUBMISSION"
        "&ownForm=12,13,14&withFacets=false&page=0"
        "&sort=firstVersionPublicationDate,desc"
    ),
}

# Флаг: проверять ли reachability реальных целей (cian/torgi). Ставится в main.
CHECK_TARGETS = False


def http_check(proxy_url: str, timeout: float = 12.0) -> tuple[bool, Optional[str], float]:
    """GET LIVENESS_URL через прокси. Возвращает (ok, exit_ip, latency)."""
    t0 = time.monotonic()
    handler = urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})
    opener = urllib.request.build_opener(handler)
    try:
        req = urllib.request.Request(LIVENESS_URL, headers={"User-Agent": "Mozilla/5.0"})
        with opener.open(req, timeout=timeout) as resp:
            data = json.load(resp)
        ip = (data or {}).get("ip", "").strip() or None
        return True, ip, time.monotonic() - t0
    except Exception:  # noqa: BLE001
        return False, None, time.monotonic() - t0


def target_check(proxy_url: str, url: str, timeout: float = 10.0) -> bool:
    """Доступна ли целевая URL через прокси и не вернула ли CIAN WAF-страницу."""
    ok, _ = target_check_result(proxy_url, url, timeout)
    return ok


def target_check_result(proxy_url: str, url: str, timeout: float = 10.0) -> tuple[bool, str]:
    """Return target status plus a short diagnostic reason."""
    handler = urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})
    # Runtime Torgi transport uses aiohttp ssl=False and Chrome ignores proxy
    # certificate errors. Mirror that behavior so the gate does not reject a
    # route only because an authenticated proxy terminates TLS.
    https_handler = urllib.request.HTTPSHandler(context=ssl._create_unverified_context())
    opener = urllib.request.build_opener(handler, https_handler)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with opener.open(req, timeout=timeout) as resp:
            body = resp.read(100_000).decode("utf-8", "replace").lower()
            if "cian.ru" in url:
                cian_block_markers = (
                    "cian_waf_block",
                    "подозрительный трафик",
                    "вы не робот",
                    "подтвердите, что вы не робот",
                    "cian-captcha",
                    "smartcaptcha",
                    "доступ ограничен",
                    "<title>captcha",
                )
                if any(marker in body for marker in cian_block_markers):
                    return False, "CIAN WAF/captcha page"
            if "torgi.gov.ru" in url:
                try:
                    payload = json.loads(body)
                except json.JSONDecodeError:
                    return False, "Torgi non-JSON response"
                if not isinstance(payload, dict):
                    return False, "Torgi JSON root is not an object"
            if 200 <= resp.status < 500:
                return True, ""
            return False, f"HTTP {resp.status}"
    except urllib.error.HTTPError as e:
        return False, f"HTTP {e.code}"
    except Exception as exc:  # noqa: BLE001
        return False, type(exc).__name__


def geolocate(ip: str, timeout: float = 8.0) -> str:
    if not ip:
        return ""
    try:
        with urllib.request.urlopen(f"http://ip-api.com/json/{ip}?lang=ru", timeout=timeout) as r:
            d = json.load(r)
        if d.get("status") == "success":
            return f"{d.get('country', '')} / {d.get('city', '')}"
    except Exception:  # noqa: BLE001
        pass
    return ""


def check_one(px: Dict[str, Any]) -> Dict[str, Any]:
    host = px.get("host", "")
    port = int(px.get("port", 0) or 0)
    rec: Dict[str, Any] = {
        "raw": px.get("key", f"{host}:{port}"),
        "host": host,
        "port": port,
        "proxy_url": px.get("url", ""),
        "tcp": False,
        "http": False,
    }
    if not host or port <= 0:
        rec["error"] = "bad format"
        return rec
    tcp_ok, tcp_lat = tcp_check(host, port)
    rec["tcp"] = tcp_ok
    rec["tcp_latency"] = tcp_lat
    if not tcp_ok:
        rec["error"] = "tcp connect failed"
        return rec
    http_ok, exit_ip, http_lat = http_check(px.get("url", ""))
    rec["http"] = http_ok
    rec["http_latency"] = http_lat
    rec["exit_ip"] = exit_ip
    if http_ok and exit_ip:
        rec["geo"] = geolocate(exit_ip)
    if not http_ok:
        rec["error"] = "http via proxy failed (liveness)"
    # Опциональная проверка реальных целей проекта (cian/torgi).
    if CHECK_TARGETS and http_ok:
        rec["targets"] = {}
        rec["target_errors"] = {}
        for name, url in TARGET_URLS.items():
            ok, reason = target_check_result(px.get("url", ""), url)
            rec["targets"][name] = ok
            if reason:
                rec["target_errors"][name] = reason
    return rec


def render_markdown(records: List[Dict[str, Any]], ts: str) -> str:
    alive = sum(1 for r in records if r.get("http"))
    has_targets = any(r.get("targets") for r in records)
    lines = [
        f"# Проверка прокси — {ts}",
        "",
        f"Всего: {len(records)}  |  TCP OK: {sum(1 for r in records if r.get('tcp'))}  "
        f"|  живых (liveness): {alive}",
    ]
    if has_targets:
        for name in TARGET_URLS:
            n = sum(1 for r in records if r.get("targets", {}).get(name))
            lines.append(f"|  {name} reach: {n}/{len(records)}")
    lines += ["",
              "| # | прокси | TCP | live | exit IP | geo | lat | "
              + (" | ".join(TARGET_URLS) + " | " if has_targets else "")
              + "ошибка |",
              "|---|---|---|---|---|---|---|"
              + ("|---" * len(TARGET_URLS) if has_targets else "") + "|---|"]
    for i, r in enumerate(records, 1):
        tcp = "✅" if r.get("tcp") else "❌"
        http = "✅" if r.get("http") else "❌"
        lat = f"{r.get('http_latency', r.get('tcp_latency', 0)):.2f}s" if r.get("http") or r.get("tcp") else "—"
        tcols = ""
        if has_targets:
            tg = r.get("targets", {})
            tcols = "".join(f"{'✅' if tg.get(n) else '❌'} | " for n in TARGET_URLS)
        target_error = "; ".join(
            f"{name}: {reason}"
            for name, reason in (r.get("target_errors") or {}).items()
            if not r.get("targets", {}).get(name)
        )
        error = "; ".join(filter(None, (r.get("error", ""), target_error)))
        lines.append(
            f"| {i} | `{r.get('raw','')}` | {tcp} | {http} | "
            f"{r.get('exit_ip') or '—'} | {r.get('geo') or '—'} | {lat} | "
            f"{tcols}{error} |"
        )
    return "\n".join(lines)


def target_gate_ok(records: List[Dict[str, Any]]) -> bool:
    """Require at least one usable proxy for every requested target."""
    return all(
        any(record.get("targets", {}).get(name) for record in records)
        for name in TARGET_URLS
    )


def main() -> int:
    global CHECK_TARGETS
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--timeout", type=float, default=12.0)
    ap.add_argument("--jobs", type=int, default=2)
    ap.add_argument("--no-report", action="store_true")
    ap.add_argument("--targets", action="store_true",
                    help="Также проверить reachability реальных целей (cian.ru, torgi.gov.ru)")
    ap.add_argument("--proxy-file", help="Проверить конкретный файл, не меняя PROXY_FILE")
    args = ap.parse_args()
    CHECK_TARGETS = args.targets

    try:
        proxies = ProxyPool(path=args.proxy_file, name="check").list_proxies()
    except Exception as e:  # noqa: BLE001
        print(f"❌ Не удалось загрузить прокси: {e}")
        return 1
    if not proxies:
        print("❌ Нет прокси в proxies.txt (или все строки нераспарсены)")
        return 1

    ts = datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d_%H-%M-%S")
    tgt_hdr = "".join(f" {n:<5}" for n in TARGET_URLS) if args.targets else ""
    print(f"🔍 Проверка {len(proxies)} прокси — {ts}  (jobs={args.jobs})  targets={args.targets}")
    print("-" * (100 + len(tgt_hdr)))
    print(f"{'#':>2}  {'прокси':<28}  {'TCP':<4} {'live':<5} {'exit IP':<16} {'geo':<22} {'lat':<7}{tgt_hdr}")
    print("-" * (100 + len(tgt_hdr)))

    records: List[Dict[str, Any]] = [{}] * len(proxies)
    ex = ThreadPoolExecutor(max_workers=args.jobs)
    fut = {ex.submit(check_one, px): i for i, px in enumerate(proxies)}
    try:
        for f in as_completed(fut):
            i = fut[f]
            try:
                rec = f.result()
            except Exception as e:  # noqa: BLE001
                rec = {"raw": proxies[i].get("key", str(i)), "tcp": False, "http": False, "error": str(e)}
            records[i] = rec
            tcp = "✅" if rec.get("tcp") else "❌"
            http = "✅" if rec.get("http") else "❌"
            lat = f"{rec.get('http_latency', rec.get('tcp_latency',0)):.2f}s" if (rec.get("http") or rec.get("tcp")) else "—"
            tg = rec.get("targets", {}) if args.targets else {}
            tcols = "".join(f" {'✅' if tg.get(n) else '❌':<5}" for n in TARGET_URLS) if args.targets else ""
            print(f"{i+1:>2}  {rec.get('raw',''):<28}  {tcp:<4} {http:<5} "
                  f"{str(rec.get('exit_ip') or '—'):<16} {str(rec.get('geo') or '—'):<22} {lat:<7}{tcols}")
    except KeyboardInterrupt:
        ex.shutdown(wait=False, cancel_futures=True)
        print("\n⏹️ Прервано — частичный отчёт")
    else:
        ex.shutdown(wait=True)

    records = [r if r else {"raw": proxies[i].get("key", str(i)), "tcp": False, "http": False, "error": "not checked"}
               for i, r in enumerate(records)]

    alive = sum(1 for r in records if r.get("http"))
    print("-" * (100 + len(tgt_hdr)))
    print(f"Итого: {alive}/{len(records)} живых (liveness)")
    if args.targets:
        target_counts = {
            name: sum(1 for r in records if r.get("targets", {}).get(name))
            for name in TARGET_URLS
        }
        for name in TARGET_URLS:
            print(f"   {name}: {target_counts[name]}/{len(records)} достижимо")
        if not target_gate_ok(records):
            print("❌ Target gate не пройден: минимум одна целевая система недоступна")
            targets_ok = False
        else:
            targets_ok = True
    else:
        targets_ok = True

    if not args.no_report:
        REPORTS_DIR.mkdir(exist_ok=True)
        p = REPORTS_DIR / f"proxy_{ts}.md"
        p.write_text(render_markdown(records, ts), encoding="utf-8")
        print(f"📄 Отчёт: {p.name}")

    return 0 if alive > 0 and targets_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
