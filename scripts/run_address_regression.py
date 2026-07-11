#!/usr/bin/env python3
"""Видимый regression-прогон поиска аналогов по конкретным адресам.

Гоняет адреса через реальный ``AnalogSearchService.find_analogs_for_address``
(тот же путь, что и команда ``/analogs`` бота) со включённой трассировкой
``SearchTrace`` — и показывает пользователю результат тремя способами:

  1. Подробный живой вывод в терминал (воронка пайплайна на каждый адрес).
  2. Markdown + HTML отчёт в ``reports/analog_regression_<ts>.md/.html``
     (формат таблицы как в ПЕРЕТЕСТ_RUN2_СРАВНЕНИЕ.md + развёрнутый trace).
  3. ``--telegram`` — краткая сводка + спойлер-трассировка в личку admin
     через прямой Telegram Bot API (бот запускать не нужно).

Адреса по умолчанию — 3 регрессионных адреса пользователя (2 уже в
``data/analog_regressions.jsonl``, 3-й добавлен). Можно передать свои через
``--addresses "addr1||addr2||addr3"`` или грузить из реестра ``--registry``.

Долгий режим: live-поиск CIAN может занимать до ``live_search_timeout_sec``
(config = 420с) на адрес. Пер-адресный ``--timeout``, прогресс-вывод, при
``Ctrl+C`` сохраняется частичный отчёт. ``--clean-cache`` удаляет только кэш
аналогов ``data/offers_cache.db`` (per AGENTS.md «targeted reset of analog
cache only»).

Exit code 1, если хотя бы один адрес дал 0 аналогов (для Deploy Gate).
"""
from __future__ import annotations

import argparse
import asyncio
import html
import json
import logging
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

PROJ = Path(__file__).resolve().parent.parent
os.chdir(PROJ)
sys.path.insert(0, str(PROJ))
sys.path.insert(0, str(PROJ / "scripts"))

from dotenv import load_dotenv  # type: ignore
load_dotenv(PROJ / ".env")

logger = logging.getLogger(__name__)

# ── Параметры по умолчанию ───────────────────────────────────────────────────
DEFAULT_ADDRESSES = [
    "Россия, Московская область, Балашиха, шоссе Энтузиастов, 9/2",
    "Россия, Московская область, городской округ Люберцы, пгт Мирный, улица Академика Северина",
    "Россия, Московская область, Балашиха, микрорайон Салтыковка, Разинское шоссе, 69",
]
DEFAULT_RADIUS_KM = 10.0
DEFAULT_AREA = 100.0
ADMIN_CHAT_ID = int(os.environ.get("TG_CHAT_ID", "764315256"))
REPORTS_DIR = PROJ / "reports"
CACHE_DB = PROJ / "data" / "offers_cache.db"
REGISTRY_DEFAULT = PROJ / "data" / "analog_regressions.jsonl"
TG_LIMIT = 4096


# ── Перехват лог-ошибок во время прогона адреса ─────────────────────────────
# Live-поиск CIAN «глотает» внутренние исключения (напр. ImportError USE_PROXIES)
# и возвращает пустой список — без перехвата логов root-cause не виден в отчёте.
class _LogCapture(logging.Handler):
    def __init__(self, level: int = logging.WARNING):
        super().__init__(level)
        self.records: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self.records.append(f"{record.levelname} {record.name}: {record.getMessage()}")
        except Exception:  # noqa: BLE001
            pass

    def top(self, n: int = 8) -> List[str]:
        return self.records[-n:]


# ── Загрузка кейсов из реестра — переиспользуем существующий хелпер ──────────
# (избегаем дубля с scripts/run_analog_regression_smoke._load_cases)
from run_analog_regression_smoke import _load_cases as load_registry_cases  # noqa: E402


def find_registry_case(registry: List[Dict[str, Any]], address: str) -> Optional[Dict[str, Any]]:
    """Найти кейс в реестре по точному или частичному совпадению адреса."""
    norm = address.strip().lower()
    exact = [c for c in registry if c.get("address", "").strip().lower() == norm]
    partial = [
        c for c in registry
        if norm in c.get("address", "").strip().lower()
        or c.get("address", "").strip().lower() in norm
    ]
    candidates = exact or partial
    if not candidates:
        return None

    def contract_score(item: Dict[str, Any]) -> tuple[int, int, int]:
        extra = item.get("extra", {}) if isinstance(item.get("extra", {}), dict) else {}
        has_segment = bool(item.get("segment_key") or extra.get("segment_key"))
        has_flow = str(item.get("flow", "analogs")) != "analogs"
        return int(has_segment), int(has_flow), registry.index(item)

    return max(candidates, key=contract_score)


def build_case(registry: List[Dict[str, Any]], address: str,
               radius_km: float, area: float) -> Dict[str, Any]:
    rc = find_registry_case(registry, address) or {}
    flow = str(rc.get("flow", "analogs"))
    extra = rc.get("extra", {}) if isinstance(rc.get("extra", {}), dict) else {}
    segment_key = str(rc.get("segment_key") or extra.get("segment_key") or "office")
    required_offer_types = (
        ("rent",) if flow.endswith("_rent")
        else ("sale",) if flow.endswith("_sale")
        else ("sale", "rent")
    )
    return {
        "address": address,
        "reason": rc.get("reason", "cli_argument"),
        "flow": flow,
        "district": rc.get("district", ""),
        "street": rc.get("street", ""),
        "city": rc.get("city", ""),
        "area": float(rc.get("area", 0.0) or area),
        "radius_km": float(rc.get("radius_km", 0.0) or radius_km),
        "sale_count": rc.get("sale_count", 0),
        "rent_count": rc.get("rent_count", 0),
        "source_case": "registry" if rc else "cli",
        "segment_key": segment_key,
        "required_offer_types": required_offer_types,
    }


# ── Геокодер (для отчёта: coords + какой источник) ──────────────────────────
async def geocode_for_report(address: str) -> Dict[str, Any]:
    try:
        from core.geocoder import geocode_address
        res = await geocode_address(address)
        if res.success:
            return {
                "ok": True,
                "lat": res.latitude,
                "lon": res.longitude,
                "source": res.source,
                "city": res.city,
                "district": res.district,
                "normalized": res.normalized_address,
                "warning": res.quality_warning,
            }
        return {"ok": False, "error": res.error_message or "no coords"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e)}


def is_live_derived_offer(offer: Any) -> bool:
    """Return true only for data fetched from CIAN, including its SQLite cache."""
    source = str(getattr(offer, "source", "") or "").strip().lower()
    original_source = str(
        getattr(offer, "original_source", "") or ""
    ).strip().lower()
    live_sources = {"live", "map_api", "cian_direct"}
    return source in live_sources or (
        source == "offers_cache" and original_source in live_sources
    )


# ── Прогон одного адреса ─────────────────────────────────────────────────────
async def run_one(case: Dict[str, Any], timeout_s: float) -> Dict[str, Any]:
    from bot.analog_search import AnalogSearchService
    from bot.search_trace import SearchTrace

    address = case["address"]
    radius = case["radius_km"] or DEFAULT_RADIUS_KM
    trace = SearchTrace()
    started = time.monotonic()

    # Геокод для отчёта (параллельно не запускаем — геокодер имеет свой кэш)
    geo = await geocode_for_report(address)

    sale_n = rent_n = live_n = historical_n = 0
    error: Optional[str] = None
    timed_out = False
    # Ловим только логи поиска аналогов/парсера (не root) — иначе urllib/asyncio
    # WARNING зашумляют раздел «root cause». parser.* покрывает cian_parser_v2,
    # chrome_singleton, live_analog_search, proxy_pool.
    log_capture = _LogCapture()
    capture_loggers = ["bot.analog_search", "parser"]
    for _ln in capture_loggers:
        logging.getLogger(_ln).addHandler(log_capture)

    try:
        offers = await asyncio.wait_for(
            AnalogSearchService.find_analogs_for_address(
                address=address,
                radius_km=radius,
                district=case.get("district", ""),
                street=case.get("street", ""),
                city=case.get("city", ""),
                area=case.get("area", DEFAULT_AREA),
                segment_key=case.get("segment_key", "office"),
                required_offer_types=case.get("required_offer_types", ("sale", "rent")),
                search_trace=trace,
                search_mode="both",
            ),
            timeout=timeout_s,
        )
        trace.final_offers = offers or []
        sale_n = sum(1 for o in offers if getattr(o, "type", "") == "sale")
        rent_n = sum(1 for o in offers if getattr(o, "type", "") == "rent")
        live_n = sum(1 for offer in offers if is_live_derived_offer(offer))
        historical_n = sum(
            1
            for offer in offers
            if (getattr(offer, "source", "") or "") == "historical_csv"
        )
    except asyncio.TimeoutError:
        timed_out = True
        error = f"timeout after {timeout_s:.0f}s (live CIAN search too slow)"
        # wait_for не останавливает Selenium worker. Прерываем только текущую
        # managed generation; новый Chrome не создаём конкурентно с worker.
        try:
            from parser.chrome_singleton import get_chrome

            chrome = get_chrome()
            chrome.abort_current(
                reason=f"regression timeout {timeout_s:.0f}s",
                expected_generation=chrome.generation,
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("Не удалось остановить Chrome после timeout: %s", e)
    except Exception as e:  # noqa: BLE001
        error = f"{type(e).__name__}: {e}"
    finally:
        for _ln in capture_loggers:
            logging.getLogger(_ln).removeHandler(log_capture)

    elapsed = time.monotonic() - started
    log_errors = log_capture.top(8)
    # Если аналогов 0, но явной ошибки нет — root cause, скорее всего, в логах
    # (live-поиск проглотил исключение). Поднимаем первую ERROR-строку как error.
    if not error and sale_n + rent_n == 0 and log_errors:
        err_lines = [l for l in log_errors if l.startswith("ERROR") or l.startswith("CRITICAL")]
        if err_lines:
            error = "live search returned 0 (see log_errors): " + err_lines[-1]
    return {
        "case": case,
        "geo": geo,
        "sale": sale_n,
        "rent": rent_n,
        "total": sale_n + rent_n,
        "live_total": live_n,
        "historical_total": historical_n,
        "elapsed": elapsed,
        "error": error,
        "timed_out": timed_out,
        "log_errors": log_errors,
        "trace": trace,
        "success": (sale_n + rent_n) > 0 and not error,
    }


# ── Терминальный вывод ──────────────────────────────────────────────────────
def fmt_funnel(trace) -> List[str]:
    lines: List[str] = []
    for ev in trace.events:
        if ev.count_in > 0 and ev.count_out > 0 and ev.count_in != ev.count_out:
            counter = f"  {ev.count_in}→{ev.count_out}"
        elif ev.count_out > 0:
            counter = f"  {ev.count_out}"
        elif ev.count_in > 0:
            counter = f"  {ev.count_in}"
        else:
            counter = ""
        detail = f"  ({ev.detail})" if ev.detail else ""
        lines.append(f"   {ev.emoji} {ev.label}{counter}{detail}")
    return lines


def print_result(r: Dict[str, Any], idx: int, total: int) -> None:
    c = r["case"]
    geo = r["geo"]
    status = "✅ OK" if r["success"] else ("⏱️ TIMEOUT" if r["timed_out"] else "❌ 0/ERROR")
    print()
    print("=" * 92)
    print(f"[{idx}/{total}] {status}  ({r['elapsed']:.1f}s)  sale={r['sale']} rent={r['rent']} total={r['total']}")
    print(
        f"     sources: live={r.get('live_total', 0)} "
        f"historical={r.get('historical_total', 0)}"
    )
    print(f"     📍 {c['address']}")
    if geo.get("ok"):
        print(f"     🧭 geocode: ({geo['lat']:.5f}, {geo['lon']:.5f}) via {geo['source']}  "
              f"city={geo.get('city','')} district={geo.get('district','')}")
        if geo.get("warning"):
            print(f"        ⚠️ {geo['warning']}")
    else:
        print(f"     🧭 geocode: FAILED — {geo.get('error')}")
    if r["error"]:
        print(f"     ⚠️ {r['error']}")
    if r.get("log_errors"):
        print("     📜 лог-ошибки (root cause):")
        for ln in r["log_errors"]:
            print(f"        • {ln[:140]}")
    funnel = fmt_funnel(r["trace"])
    if funnel:
        print("     🔍 trace:")
        for ln in funnel:
            print(ln)
    else:
        print("     🔍 trace: (пусто)")
    offers = r["trace"].final_offers[:5]
    if offers:
        print("     📋 первые аналоги:")
        for o in offers:
            dist = getattr(o, "distance_to_lot", 0.0) or 0.0
            print(f"        • {getattr(o,'address','')[:60]}  "
                  f"{getattr(o,'area',0):.0f}м²  {dist:.1f}км  {getattr(o,'url','')}")


# ── Отчёт Markdown + HTML ───────────────────────────────────────────────────
def esc_md(s: str) -> str:
    return (s or "").replace("|", "\\|").replace("\n", " ")


def render_markdown(results: List[Dict[str, Any]], ts: str) -> str:
    lines: List[str] = []
    lines.append(f"# Regression-прогон аналогов — {ts}")
    lines.append("")
    lines.append(f"Адресов: {len(results)}  |  успех: "
                 f"{sum(1 for r in results if r['success'])}/{len(results)}")
    lines.append("")
    lines.append("| # | Адрес | reason | sale | rent | total | время | статус |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for i, r in enumerate(results, 1):
        c = r["case"]
        st = "✅" if r["success"] else ("⏱️" if r["timed_out"] else "❌")
        lines.append(
            f"| {i} | {esc_md(c['address'])} | {esc_md(c.get('reason',''))} | "
            f"{r['sale']} | {r['rent']} | {r['total']} | {r['elapsed']:.1f}s | {st} |"
        )
    lines.append("")
    for i, r in enumerate(results, 1):
        c = r["case"]
        geo = r["geo"]
        lines.append(f"## {i}. {c['address']}")
        lines.append("")
        lines.append(f"- **reason:** {c.get('reason','')}  |  **source:** {c.get('source_case','')}")
        lines.append(f"- **area:** {c.get('area',0)} м²  |  **radius:** {c.get('radius_km',0)} км")
        if geo.get("ok"):
            lines.append(f"- **geocode:** ({geo['lat']:.5f}, {geo['lon']:.5f}) via `{geo['source']}`  "
                         f"city=`{geo.get('city','')}` district=`{geo.get('district','')}`")
            if geo.get("warning"):
                lines.append(f"- ⚠️ {geo['warning']}")
        else:
            lines.append(f"- **geocode:** FAILED — {geo.get('error')}")
        lines.append(f"- **result:** sale={r['sale']} rent={r['rent']} total={r['total']}  "
                     f"({r['elapsed']:.1f}s)")
        if r["error"]:
            lines.append(f"- **error:** {r['error']}")
        if r.get("log_errors"):
            lines.append("- **лог-ошибки (root cause):**")
            for ln in r["log_errors"]:
                lines.append(f"  - `{ln[:200]}`")
        lines.append("")
        lines.append("**Воронка поиска:**")
        lines.append("")
        lines.append("| stage | label | in→out | detail |")
        lines.append("|---|---|---|---|")
        for ev in r["trace"].events:
            cnt = ""
            if ev.count_in and ev.count_out and ev.count_in != ev.count_out:
                cnt = f"{ev.count_in}→{ev.count_out}"
            elif ev.count_out:
                cnt = str(ev.count_out)
            elif ev.count_in:
                cnt = str(ev.count_in)
            lines.append(f"| {ev.emoji} {ev.stage} | {esc_md(ev.label)} | {cnt} | {esc_md(ev.detail)} |")
        lines.append("")
        offers = r["trace"].final_offers[:10]
        if offers:
            lines.append("**Аналоги (первые 10):**")
            lines.append("")
            for o in offers:
                dist = getattr(o, "distance_to_lot", 0.0) or 0.0
                url = getattr(o, "url", "") or ""
                link = f"[№{getattr(o,'id','')}]({url})" if url else f"№{getattr(o,'id','')}"
                lines.append(f"- {link}  {getattr(o,'address','')[:70]}  "
                             f"{getattr(o,'area',0):.0f}м²  {dist:.1f}км")
            lines.append("")
    return "\n".join(lines)


def render_html(results: List[Dict[str, Any]], ts: str) -> str:
    rows = []
    for i, r in enumerate(results, 1):
        c = r["case"]
        st = "✅" if r["success"] else ("⏱️" if r["timed_out"] else "❌")
        rows.append(
            f"<tr><td>{i}</td><td>{c['address']}</td><td>{c.get('reason','')}</td>"
            f"<td>{r['sale']}</td><td>{r['rent']}</td><td>{r['total']}</td>"
            f"<td>{r['elapsed']:.1f}s</td><td>{st}</td></tr>"
        )
    detail = []
    for i, r in enumerate(results, 1):
        c = r["case"]
        geo = r["geo"]
        funnel = "".join(
            f"<li>{ev.emoji} {ev.label} "
            f"{(str(ev.count_in)+'→'+str(ev.count_out)) if ev.count_in and ev.count_out and ev.count_in!=ev.count_out else (ev.count_out or ev.count_in or '')}"
            f" <i>{ev.detail}</i></li>" for ev in r["trace"].events
        )
        geo_html = (f"({geo['lat']:.5f}, {geo['lon']:.5f}) via {geo['source']}"
                    if geo.get("ok") else f"FAILED — {geo.get('error')}")
        err = f"<p><b>Error:</b> {r['error']}</p>" if r["error"] else ""
        logerr = ""
        if r.get("log_errors"):
            items = "".join(f"<li><code>{l[:200]}</code></li>" for l in r["log_errors"])
            logerr = f"<p><b>Лог-ошибки (root cause):</b></p><ul>{items}</ul>"
        detail.append(
            f"<h3>{i}. {c['address']}</h3>"
            f"<p>reason={c.get('reason','')} · area={c.get('area',0)}м² · radius={c.get('radius_km',0)}км</p>"
            f"<p><b>geocode:</b> {geo_html}</p>"
            f"<p><b>result:</b> sale={r['sale']} rent={r['rent']} total={r['total']} ({r['elapsed']:.1f}s)</p>"
            f"{err}{logerr}<p><b>Воронка:</b></p><ul>{funnel}</ul>"
        )
    return (
        "<html><head><meta charset='utf-8'><style>"
        "body{font-family:-apple-system,sans-serif;margin:2em}"
        "table{border-collapse:collapse}td,th{border:1px solid #ccc;padding:6px 10px}"
        "</style></head><body>"
        f"<h1>Regression-прогон аналогов — {ts}</h1>"
        f"<p>Адресов: {len(results)} | успех: "
        f"{sum(1 for r in results if r['success'])}/{len(results)}</p>"
        "<table><tr><th>#</th><th>Адрес</th><th>reason</th><th>sale</th>"
        "<th>rent</th><th>total</th><th>время</th><th>статус</th></tr>"
        + "".join(rows) +
        "</table>" + "".join(detail) + "</body></html>"
    )


# ── Отправка в Telegram ─────────────────────────────────────────────────────
def tg_send(text: str, parse_mode: str = "", attempt: int = 0) -> bool:
    token = os.getenv("TEST_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        print("   ℹ️ no TG token in env — skip Telegram send")
        return False
    data: Dict[str, str] = {
        "chat_id": str(ADMIN_CHAT_ID),
        "text": text[:TG_LIMIT],
        "disable_web_page_preview": "true",
    }
    if parse_mode:
        data["parse_mode"] = parse_mode
    payload = urllib.parse.urlencode(data).encode()
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=payload), timeout=20) as resp:
            return json.load(resp).get("ok", False)
    except urllib.error.HTTPError as e:
        try:
            body = json.load(e)
        except Exception:  # noqa: BLE001
            body = {}
        retry_after = (body.get("parameters") or {}).get("retry_after")
        if e.code == 429 and retry_after and attempt < 3:
            time.sleep(float(retry_after) + 0.5)
            return tg_send(text, parse_mode, attempt + 1)
        print(f"   ⚠️ TG send failed: {body or str(e)}")
        return False
    except Exception as e:  # noqa: BLE001
        print(f"   ⚠️ TG send error: {e}")
        return False


def send_to_telegram(results: List[Dict[str, Any]], ts: str) -> None:
    ok = sum(1 for r in results if r["success"])
    intro = (f"📋 Regression-прогон аналогов ({ts})\n"
             f"Адресов: {len(results)}  |  успех: {ok}/{len(results)}")
    print(f"\n→ Telegram chat={ADMIN_CHAT_ID}")
    tg_send(intro)
    time.sleep(0.4)
    for i, r in enumerate(results, 1):
        c = r["case"]
        st = "✅" if r["success"] else ("⏱️" if r["timed_out"] else "❌")
        head = (f"\n📍 <b>Адрес {i}/{len(results)}</b> {st}\n"
                f"{html.escape(c['address'])}\n"
                f"sale={r['sale']} rent={r['rent']} total={r['total']} ({r['elapsed']:.1f}s)")
        spoiler = r["trace"].render_telegram()
        msg = head + "\n" + spoiler
        ok_send = tg_send(msg, parse_mode="HTML")
        print(f"   [{i}] {'sent' if ok_send else 'FAIL'}")
        time.sleep(0.8)


# ── main ─────────────────────────────────────────────────────────────────────
async def amain() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--addresses", default=None,
                    help="Адреса через '||' (default: 3 регрессионных адреса пользователя)")
    ap.add_argument("--registry", default=str(REGISTRY_DEFAULT),
                    help="Путь к JSONL-реестру (для --from-registry и для метаданных кейсов)")
    ap.add_argument("--from-registry", action="store_true",
                    help="Гонять кейсы из реестра (--limit) вместо --addresses")
    ap.add_argument("--limit", type=int, default=10, help="Лимит кейсов из реестра")
    ap.add_argument("--radius", type=float, default=DEFAULT_RADIUS_KM)
    ap.add_argument("--area", type=float, default=DEFAULT_AREA)
    ap.add_argument("--timeout", type=float, default=420.0,
                    help="Per-address таймаут, сек (live CIAN может быть долгим)")
    ap.add_argument("--clean-cache", action="store_true",
                    help="Удалить data/offers_cache.db перед прогоном (targeted reset)")
    ap.add_argument(
        "--require-live",
        action="store_true",
        help="Требовать хотя бы один реально полученный из CIAN аналог",
    )
    ap.add_argument("--telegram", action="store_true", help="Слать сводку + trace в личку admin")
    ap.add_argument("--no-reports", action="store_true", help="Не писать reports/")
    args = ap.parse_args()

    # clean cache
    if args.clean_cache and CACHE_DB.exists():
        try:
            CACHE_DB.unlink()
            print(f"🧼 Удалён кэш аналогов: {CACHE_DB}")
        except Exception as e:  # noqa: BLE001
            print(f"⚠️ Не удалось удалить кэш: {e}")

    registry = load_registry_cases(Path(args.registry), args.limit if args.from_registry else 1000)

    if args.from_registry:
        cases = registry
        if not cases:
            print("no_cases in registry")
            return 0
    else:
        addrs = (args.addresses.split("||") if args.addresses else DEFAULT_ADDRESSES)
        cases = [build_case(registry, a.strip(), args.radius, args.area) for a in addrs if a.strip()]

    ts = datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d_%H-%M-%S")
    print(f"🚀 Regression-прогон аналогов — {ts}")
    print(f"   адресов: {len(cases)}  |  timeout: {args.timeout:.0f}s/addr  |  telegram: {args.telegram}")
    print(f"   live_only={os.environ.get('ANALOG_SEARCH_LIVE_ONLY','')} (config analog_search_live_only)")

    def write_outputs() -> None:
        if results and not args.no_reports:
            REPORTS_DIR.mkdir(exist_ok=True)
            md = REPORTS_DIR / f"analog_regression_{ts}.md"
            hp = REPORTS_DIR / f"analog_regression_{ts}.html"
            md.write_text(render_markdown(results, ts), encoding="utf-8")
            hp.write_text(render_html(results, ts), encoding="utf-8")
            print(f"\n📄 Отчёты: {md.name}  +  {hp.name}")
        if results and args.telegram:
            send_to_telegram(results, ts)

    results: List[Dict[str, Any]] = []
    try:
        for i, case in enumerate(cases, 1):
            print(f"\n▶ [{i}/{len(cases)}] {case['address']}")
            r = await run_one(case, args.timeout)
            results.append(r)
            print_result(r, i, len(cases))
    except KeyboardInterrupt:
        print(f"\n⏹️ Прервано — сохраняю частичный отчёт по {len(results)} адрес(ам)...")
        write_outputs()
        return 130

    write_outputs()

    failures = [r for r in results if not r["success"]]
    has_live_proof = any(r.get("live_total", 0) > 0 for r in results)
    if args.require_live and not has_live_proof:
        print("\n❌ Deploy gate: ни один адрес не вернул live-derived CIAN аналоги")
    else:
        print(
            f"\n{'✅ ALL OK' if not failures else '❌ ' + str(len(failures)) + ' address(es) with 0 analogs/errors'}"
        )
    return 1 if failures or (args.require_live and not has_live_proof) else 0


def main() -> int:
    try:
        rc = asyncio.run(amain())
    except KeyboardInterrupt:
        print("\n⏹️ Прервано пользователем до начала прогона.")
        rc = 130
    finally:
        try:
            from parser.chrome_singleton import get_chrome

            get_chrome().quit()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось штатно закрыть Chrome: %s", exc)
        try:
            from parser.live_analog_search import shutdown_live_search_executor

            shutdown_live_search_executor(wait=True)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось закрыть live-search executor: %s", exc)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
