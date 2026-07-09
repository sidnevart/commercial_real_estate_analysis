#!/usr/bin/env python3
"""
Batch E2E driver for the /market flow over a fixed list of MO addresses.

Drives the REAL bot through Telegram (Telethon userbot session), exactly like a
human: /market -> address -> confirm -> segment -> area -> deal type -> result.

Key behaviour:
- Waits for the final analysis WITHOUT an artificial timeout: after the deal-type
  click the bot edits the "⏳ Анализирую рынок..." message in place; every
  in-progress state contains "⏳", the final state (📊/❌) does not. We poll that
  message by id until "⏳" disappears. A large backstop (BACKSTOP_SEC) only guards
  against a truly hung script; it sits far above the bot's own internal
  live_search_timeout (~7 min), so in practice it never fires.
- Resumable: each finished case is appended to logs/market_batch_results.ndjson;
  re-running skips already-completed case_ids.

Run AFTER the local bot is up (run_bot_local.py).
"""
import os
import sys
import json
import asyncio
import time

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJ)
sys.path.insert(0, PROJ)

from dotenv import load_dotenv
load_dotenv(os.path.join(PROJ, ".env"))

from telethon import TelegramClient
from telethon.tl.types import MessageEntityTextUrl, MessageEntityUrl

from core.config import CONFIG

BOT = "@nedvizhka_analys_with_ai_bot"
SESSION = os.path.join(PROJ, "bot_data", "telegram_e2e_session")
RESULTS_NDJSON = os.path.join(PROJ, "logs", "market_batch_results.ndjson")
SUMMARY_JSON = os.path.join(PROJ, "logs", "market_batch_summary.json")

BACKSTOP_SEC = 1800        # max wait for the final analysis (safety only)
POLL_SEC = 5               # poll interval for the final analysis
STEP_WAIT_GEOCODE = 150    # wait for address-confirm screen
STEP_WAIT_UI = 60          # wait for fast FSM UI transitions
PROCESSING_START_WAIT = 45  # wait for "⏳" to appear after deal click

DEALS = ["Покупка", "Аренда"]

GROUP1 = [
    {"key": "A1", "address": "Балашиха, Шоссе Энтузиастов, 9/2",
     "areas": [100, 200], "segments": ["Склад", "Производство", "Стрит-ритейл"]},
    {"key": "A2", "address": "Академика Северина, 4 (Томилино)",
     "areas": [100], "segments": ["Склад", "Производство", "Стрит-ритейл"]},
]
GROUP2 = [
    {"key": "A3", "address": "Балашиха, деревня Полтево",
     "areas": [500, 1000, 2000], "segments": ["Склад"]},
    {"key": "A4", "address": "Балашиха, деревня Пуршево",
     "areas": [500, 1000, 2000], "segments": ["Склад"]},
    {"key": "A5", "address": "Балашиха, Разинское шоссе, 69",
     "areas": [500, 1000, 2000], "segments": ["Склад"]},
    {"key": "A6", "address": "Балашиха, микрорайон Николо- Архангельский, "
                             "территория производственно-складская зона, вл. 2А",
     "areas": [500, 1000, 2000], "segments": ["Склад"]},
]


def build_cases():
    # Опциональный фильтр по сегменту (через env SEGMENT_FILTER, напр. "Стрит-ритейл").
    # По умолчанию пусто → вся матрица.
    seg_filter = {s.strip() for s in os.environ.get("SEGMENT_FILTER", "").split(",") if s.strip()}
    cases = []
    # Order: address -> segment -> area -> deal  (maximises live-search cache reuse)
    for grp in (GROUP1 + GROUP2):
        for seg in grp["segments"]:
            if seg_filter and seg not in seg_filter:
                continue
            for area in grp["areas"]:
                for deal in DEALS:
                    cid = f'{grp["key"]}|{seg}|{int(area)}|{deal}'
                    cases.append({
                        "case_id": cid, "key": grp["key"], "address": grp["address"],
                        "segment": seg, "area": int(area), "deal": deal,
                    })
    return cases


def load_done_ids():
    done = set()
    if os.path.exists(RESULTS_NDJSON):
        with open(RESULTS_NDJSON, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                    if rec.get("status"):
                        done.add(rec.get("case_id"))
                except Exception:
                    pass
    return done


def append_record(rec):
    with open(RESULTS_NDJSON, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def extract_urls(msg):
    out = []
    try:
        for ent, txt in (msg.get_entities_text() or []):
            if isinstance(ent, MessageEntityTextUrl):
                out.append({"text": txt, "url": ent.url})
            elif isinstance(ent, MessageEntityUrl):
                out.append({"text": txt, "url": txt})
    except Exception:
        pass
    return out


class Driver:
    def __init__(self, client, bot):
        self.c = client
        self.bot = bot

    async def latest(self):
        async for m in self.c.iter_messages(self.bot, limit=1):
            if not m.out:
                return m
        return None

    async def send(self, text):
        return await self.c.send_message(self.bot, text)

    async def wait_text(self, contains_any, max_wait, exclude_any=()):
        """Poll latest incoming msg until its text contains any token (and none of exclude)."""
        start = time.time()
        last = None
        while time.time() - start < max_wait:
            m = await self.latest()
            if m and m.text:
                t = m.text.lower()
                if any(x.lower() in t for x in exclude_any):
                    last = m
                    await asyncio.sleep(1.0)
                    continue
                if any(x.lower() in t for x in contains_any):
                    return m
                last = m
            await asyncio.sleep(1.0)
        return last  # may be None or last-seen (caller decides)

    async def click(self, msg, substr):
        """Click inline button whose text contains substr. Re-fetches markup if needed."""
        m = msg
        if not (m and m.reply_markup):
            await asyncio.sleep(1.0)
            m = await self.latest()
        if not (m and m.reply_markup and getattr(m.reply_markup, "rows", None)):
            return False
        for row in m.reply_markup.rows:
            for btn in row.buttons:
                if substr.lower() in (btn.text or "").lower():
                    data = getattr(btn, "data", None)
                    if data is not None:
                        await m.click(data=data)
                        return True
        return False

    async def get_by_id(self, mid):
        msgs = await self.c.get_messages(self.bot, ids=[mid])
        return msgs[0] if msgs else None

    async def run_case(self, case):
        rec = {**case, "status": None, "normalized_address": None,
               "geocode_warning": None, "final_text": None, "urls": [],
               "error_detail": None, "started_ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
               "duration_s": None}
        t0 = time.time()
        try:
            # reset any lingering FSM state
            await self.send("/cancel")
            await asyncio.sleep(1.5)

            await self.send("/market")
            m = await self.wait_text(["введите адрес", "анализ рынка"], STEP_WAIT_UI)
            if not m:
                rec["status"] = "error"; rec["error_detail"] = "no /market prompt"
                return rec

            # address
            await self.send(case["address"])
            m = await self.wait_text(
                ["верный адрес", "найден адрес", "не найден", "ошибка геокод", "слишком короткий"],
                STEP_WAIT_GEOCODE, exclude_any=["определяю координаты"])
            txt = (m.text or "") if m else ""
            tl = txt.lower()
            if not m:
                rec["status"] = "error"; rec["error_detail"] = "no geocode response"
                return rec
            if "не найден" in tl or "ошибка геокод" in tl or "слишком короткий" in tl:
                rec["status"] = "geocode_failed"; rec["final_text"] = txt
                return rec
            # capture normalized address line
            for line in txt.splitlines():
                ln = line.strip()
                if ln and ("обл" in ln.lower() or "россия" in ln.lower() or "," in ln) \
                        and "найден адрес" not in ln.lower() and "верный" not in ln.lower():
                    rec["normalized_address"] = ln
                    break

            # confirm address
            if not await self.click(m, "Да, верно"):
                rec["status"] = "error"; rec["error_detail"] = "confirm button not found"
                return rec
            m = await self.wait_text(["сегмент"], STEP_WAIT_UI)
            if not m:
                rec["status"] = "error"; rec["error_detail"] = "no segment prompt"
                return rec

            # segment
            if not await self.click(m, case["segment"]):
                rec["status"] = "error"; rec["error_detail"] = f'segment btn missing: {case["segment"]}'
                return rec
            m = await self.wait_text(["площад"], STEP_WAIT_UI)
            if not m:
                rec["status"] = "error"; rec["error_detail"] = "no area prompt"
                return rec

            # area
            await self.send(str(case["area"]))
            m = await self.wait_text(["тип сделки", "выберите тип"], STEP_WAIT_UI)
            if not m or not m.reply_markup:
                rec["status"] = "error"; rec["error_detail"] = "no deal-type buttons"
                return rec
            deal_msg_id = m.id

            # deal type
            if not await self.click(m, case["deal"]):
                rec["status"] = "error"; rec["error_detail"] = f'deal btn missing: {case["deal"]}'
                return rec

            # defensive: optional search-mode step (disabled in config, handle anyway)
            await asyncio.sleep(2.0)
            cur = await self.get_by_id(deal_msg_id)
            if cur and cur.text and ("источник поиска" in cur.text.lower() or "оба источника" in cur.text.lower()):
                await self.click(cur, "Оба источника")
                await asyncio.sleep(1.5)

            # wait for "⏳" to appear (processing started)
            started = False
            ws = time.time()
            while time.time() - ws < PROCESSING_START_WAIT:
                cur = await self.get_by_id(deal_msg_id)
                ct = (cur.text or "") if cur else ""
                if "⏳" in ct:
                    started = True
                    break
                # rare: bot jumped straight to a final state
                if cur and ("анализ рынка" in ct.lower() or "не удался" in ct.lower()
                            or "ошибка анализа" in ct.lower() or "не найдено аналог" in ct.lower()):
                    started = True
                    break
                await asyncio.sleep(2.0)

            # poll until "⏳" disappears -> final result/error (no real timeout)
            final = None
            wf = time.time()
            last_log = 0
            while time.time() - wf < BACKSTOP_SEC:
                cur = await self.get_by_id(deal_msg_id)
                ct = (cur.text or "") if cur else ""
                if cur and ct and "⏳" not in ct:
                    final = cur
                    break
                el = int(time.time() - wf)
                if el - last_log >= 30:
                    last_log = el
                    print(f"    … waiting analysis {el}s  [{case['case_id']}]", flush=True)
                await asyncio.sleep(POLL_SEC)

            if not final:
                rec["status"] = "timeout"
                cur = await self.get_by_id(deal_msg_id)
                rec["final_text"] = (cur.text or "") if cur else ""
                rec["error_detail"] = f"no final within backstop {BACKSTOP_SEC}s (started={started})"
                return rec

            ftxt = final.text or ""
            rec["final_text"] = ftxt
            rec["urls"] = extract_urls(final)
            ftl = ftxt.lower()
            if "анализ рынка" in ftl and ("медиан" in ftl or "₽" in ftxt):
                rec["status"] = "success"
            elif "не найдено аналог" in ftl or "анализ не удался" in ftl:
                rec["status"] = "no_analogs"
            elif "ошибка анализа" in ftl or "ошибка" in ftl:
                rec["status"] = "error"
            else:
                rec["status"] = "unknown"
            return rec
        except Exception as e:
            rec["status"] = "exception"
            rec["error_detail"] = f"{type(e).__name__}: {e}"
            return rec
        finally:
            rec["duration_s"] = round(time.time() - t0, 1)


async def main():
    cases = build_cases()
    done = load_done_ids()
    todo = [c for c in cases if c["case_id"] not in done]
    limit = int(os.environ.get("CASE_LIMIT", "0") or "0")
    if limit > 0:
        todo = todo[:limit]
    print(f"Total cases: {len(cases)} | already done: {len(done)} | to run: {len(todo)}", flush=True)

    client = TelegramClient(SESSION, CONFIG.get("telegram_api_id"), CONFIG.get("telegram_api_hash"))
    client.parse_mode = None  # keep raw text; URLs come from entities
    await client.start()
    bot = await client.get_entity(BOT)
    drv = Driver(client, bot)

    try:
        for i, case in enumerate(todo, 1):
            print(f"[{i}/{len(todo)}] ▶ {case['case_id']}", flush=True)
            rec = await drv.run_case(case)
            append_record(rec)
            print(f"[{i}/{len(todo)}] ■ {case['case_id']} -> {rec['status']} "
                  f"({rec['duration_s']}s)", flush=True)
            await asyncio.sleep(2.0)
    finally:
        await client.disconnect()

    # consolidated summary
    recs = []
    with open(RESULTS_NDJSON, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                recs.append(json.loads(line))
    with open(SUMMARY_JSON, "w", encoding="utf-8") as f:
        json.dump(recs, f, ensure_ascii=False, indent=2)
    print(f"DONE. {len(recs)} records -> {SUMMARY_JSON}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
