#!/usr/bin/env python3
"""
Отправляет результаты анализа рынка (run1) в личный чат через бота.

Берёт verbatim-тексты сообщений из logs/market_batch_results.ndjson и шлёт их
по одному в чат CHAT_ID через Telegram Bot API (sendMessage). Бота запускать
не нужно — это прямой HTTP-вызов.

DRY_RUN=1 — ничего не отправляет, только печатает что и куда.
"""
import os
import sys
import json
import time
import urllib.request
import urllib.parse
import urllib.error

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJ)
sys.path.insert(0, PROJ)
sys.path.insert(0, os.path.join(PROJ, "scripts"))

from dotenv import load_dotenv
load_dotenv(os.path.join(PROJ, ".env"))

from market_flow_batch_test import build_cases  # порядок кейсов A1..A6

NDJSON = os.path.join(PROJ, "logs", "market_batch_results.ndjson")
CHAT_ID = int(os.environ.get("TG_CHAT_ID", "764315256"))  # @sidnevart (admin)
TOKEN = os.getenv("TEST_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN")
DRY = os.environ.get("DRY_RUN", "0") == "1"
TG_LIMIT = 4096


def load_records():
    d = {}
    for l in open(NDJSON, encoding="utf-8"):
        l = l.strip()
        if l:
            r = json.loads(l)
            d[r["case_id"]] = r
    return d


def plain_no_reason(text):
    t = (text or "").lower()
    if "типа сделки «аренда" in t:
        return "в этом месте такие объекты выставлены только на продажу — предложений в аренду нет."
    if "типа сделки «покупка" in t:
        return "в этом месте такие объекты сдаются только в аренду — предложений на продажу нет."
    return "подходящих предложений рядом не нашлось (ни по площади, ни в радиусе поиска)."


def offer_links(rec):
    seen, out = set(), []
    for u in (rec.get("urls") or []):
        url = u.get("url", "")
        if "cian.ru" in url and "cat.php" not in url and "/map" not in url and url not in seen:
            seen.add(url)
            out.append(url)
    return out[:10]


def build_message(rec):
    if rec["status"] == "success":
        body = rec.get("final_text") or ""
        # Убираем технический спойлер-трассировку (кэш/cat.php/map_api) — он не для клиента.
        body = body.split("🔍 Трассировка поиска")[0].rstrip()
        # Убираем debug-строки «• raw source: …» (включались только для теста; в проде их нет).
        body = "\n".join(ln for ln in body.splitlines() if "raw source:" not in ln).rstrip()
        links = offer_links(rec)
        if links:
            body = body + "\n\n🔗 Объявления:\n" + "\n".join(links)
        if len(body) > TG_LIMIT:  # подстрахуемся под лимит Telegram
            body = body[:TG_LIMIT - 20].rstrip() + "\n…"
        return body
    # no_analogs / прочее — делаем самодостаточное контекстное сообщение
    addr = rec.get("normalized_address") or rec.get("address") or ""
    area = f"{rec['area']:,}".replace(",", " ")
    head = (
        "📊 АНАЛИЗ РЫНКА\n\n"
        f"📍 {addr}\n"
        f"🏗️ {rec['segment']}  |  📐 {area} м²  |  💼 {rec['deal']}\n\n"
    )
    return head + "ℹ️ Подходящих аналогов на рынке не найдено.\n" + \
        "Причина: " + plain_no_reason(rec.get("final_text"))


def send(text, _attempt=0):
    if DRY:
        return True, "dry"
    data = urllib.parse.urlencode({
        "chat_id": CHAT_ID,
        "text": text,
        "disable_web_page_preview": "true",
    }).encode()
    url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=20) as r:
            j = json.load(r)
            return j.get("ok", False), j
    except urllib.error.HTTPError as e:
        # flood control: 429 → ждём retry_after и повторяем (до 3 раз)
        try:
            body = json.load(e)
        except Exception:
            body = {}
        retry_after = (body.get("parameters") or {}).get("retry_after")
        if e.code == 429 and retry_after and _attempt < 3:
            time.sleep(float(retry_after) + 0.5)
            return send(text, _attempt + 1)
        return False, body or str(e)
    except Exception as e:
        return False, str(e)


def main():
    if not TOKEN:
        print("NO TOKEN"); return
    recs = load_records()
    cases = build_cases()  # без SEGMENT_FILTER → все 42 в порядке A1..A6
    ordered = [c["case_id"] for c in cases if c["case_id"] in recs]

    n_ok = sum(1 for c in ordered if recs[c]["status"] == "success")
    intro = (
        "📋 Результаты анализа рынка (CIAN)\n"
        f"Адресов: 6  |  запросов: {len(ordered)}  ({n_ok} с оценкой, "
        f"{len(ordered) - n_ok} без аналогов)\n"
        "Ниже — по одному сообщению на запрос (адрес × площадь × тип сделки)."
    )
    print(f"{'DRY-RUN: ' if DRY else ''}chat={CHAT_ID}, messages={len(ordered) + 1}")
    ok, res = send(intro)
    print("intro:", "OK" if ok else f"FAIL {res}")
    time.sleep(0.4)

    sent = 0
    for i, cid in enumerate(ordered, 1):
        msg = build_message(recs[cid])
        if DRY:
            print(f"\n--- [{i}] {cid} (status={recs[cid]['status']}, len={len(msg)}) ---")
            print(msg[:500] + ("…" if len(msg) > 500 else ""))
        else:
            ok, res = send(msg)
            sent += 1 if ok else 0
            print(f"[{i}/{len(ordered)}] {cid} -> {'OK' if ok else 'FAIL ' + str(res)[:120]}")
            time.sleep(0.8)
    if not DRY:
        print(f"\nDONE: sent {sent}/{len(ordered)} (+intro)")


if __name__ == "__main__":
    main()
