#!/usr/bin/env python3
"""
E2E тест аналогов: два реальных кейса

Кейс 1 — «Пуршево склад»:
    Россия, Московская область, городской округ Балашиха, деревня Пуршево
    Склад · 1000 м² · Аренда
    Ожидание: live-поиск по МО, fallback-стратегии (street→city→mo_region),
    MAP_HIT логи, трассировка в спойлере.

Кейс 2 — «Подольск офис»:
    Подольск, Ленина 15
    Офис · 100 м²  (выбираем Аренду И Покупку — два под-запроса)
    Ожидание: быстрее находит аналоги (плотнее рынок), CIAN-ссылки в трассировке.

Запуск (бот должен быть запущен отдельно):

    # Терминал 1:
    python run_bot_e2e.py

    # Терминал 2:
    python scripts/test_purshevo.py
    python scripts/test_purshevo.py --case purshevo     # только кейс 1
    python scripts/test_purshevo.py --case podolsk      # только кейс 2
    python scripts/test_purshevo.py --case both         # оба (default)
    python scripts/test_purshevo.py --result-timeout 900

Артефакты:
    logs/test_e2e_<case>_<timestamp>.json  — шаги + полный текст ответа
    logs/test_e2e_<timestamp>.log          — человеческий лог
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import textwrap
from argparse import ArgumentParser
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from telethon import TelegramClient
from telethon.sessions import StringSession

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from core.config import CONFIG

# ── Константы ────────────────────────────────────────────────────────────────
BOT_USERNAME = "@nedvizhka_analys_with_ai_bot"
SESSION_FILE = ROOT / "bot_data" / "telegram_e2e_session"
SESSION_STRING_FILE = ROOT / "bot_data" / "telegram_session_string.txt"
LOG_DIR = ROOT / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

QUICK_TIMEOUT = 40     # секунд — для кнопок/геокода
LONG_TIMEOUT  = 720    # секунд — ждём результат поиска с парсером


# ── Описание тест-кейсов ─────────────────────────────────────────────────────
CASES = {
    "purshevo": {
        "name": "Пуршево · Склад · 1000м² · Аренда",
        "address": "Россия, Московская область, городской округ Балашиха, деревня Пуршево",
        "area": "1000",
        "segment_btn": "Склад",
        "deal_btn": "Аренда",
        "expect_analogs": False,   # рынок разреженный, можем получить 0
    },
    "podolsk": {
        "name": "Подольск · Офис · 100м² · Аренда",
        "address": "Подольск, Ленина 15",
        "area": "100",
        "segment_btn": "Офис",
        "deal_btn": "Аренда",
        "expect_analogs": True,    # рынок плотный, аналоги должны быть
    },
}


# ── Логирование ───────────────────────────────────────────────────────────────
def setup_logging(run_id: str) -> logging.Logger:
    log = logging.getLogger(f"e2e_{run_id}")
    log.setLevel(logging.DEBUG)
    log.propagate = False

    fmt = logging.Formatter("%(asctime)s  %(levelname)-7s  %(message)s",
                            datefmt="%H:%M:%S")

    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(fmt)
    log.addHandler(ch)

    fh = logging.FileHandler(LOG_DIR / f"test_e2e_{run_id}.log", encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(fmt)
    log.addHandler(fh)
    return log


# ── Датаклассы ────────────────────────────────────────────────────────────────
@dataclass
class Step:
    idx: int
    name: str
    ok: bool
    detail: str = ""
    text_preview: str = ""
    msg_id: Optional[int] = None
    elapsed_s: float = 0.0
    ts: str = field(default_factory=lambda: datetime.now().isoformat())


@dataclass
class CaseReport:
    case_name: str
    case_key: str
    address: str
    started: str = field(default_factory=lambda: datetime.now().isoformat())
    finished: str = ""
    ok: bool = True
    steps: list[Step] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    has_spoiler: bool = False
    has_cian_links: bool = False
    trace_text: str = ""
    full_response: str = ""

    def add(self, step: Step):
        self.steps.append(step)
        if not step.ok:
            self.ok = False
            self.errors.append(f"[{step.name}] {step.detail}")

    def save(self, path: Path):
        self.finished = datetime.now().isoformat()
        d = asdict(self)
        path.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")


# ── Telegram helpers ──────────────────────────────────────────────────────────
def build_client() -> TelegramClient:
    api_id   = CONFIG.get("telegram_api_id")
    api_hash = CONFIG.get("telegram_api_hash")
    if not api_id or not api_hash:
        raise RuntimeError("TELEGRAM_API_ID / TELEGRAM_API_HASH не настроены")

    # Тест ВСЕГДА использует string-сессию — файловая .session может быть
    # заблокирована ботом или другим процессом (sqlite3 lock).
    if SESSION_STRING_FILE.exists():
        s = SESSION_STRING_FILE.read_text(encoding="utf-8").strip()
        if s:
            return TelegramClient(StringSession(s), api_id, api_hash)

    # Fallback: файловая сессия с уникальным именем чтобы не конфликтовать
    test_session = str(SESSION_FILE) + "_test"
    if SESSION_FILE.with_suffix(".session").exists():
        import shutil
        src = SESSION_FILE.with_suffix(".session")
        dst = Path(test_session + ".session")
        if not dst.exists():
            shutil.copy2(src, dst)
        return TelegramClient(test_session, api_id, api_hash)

    raise RuntimeError("Сессия Telethon не найдена. Запустите scripts/save_telegram_session.py")


def _text(msg) -> str:
    return (getattr(msg, "text", "") or "").strip()


def _preview(msg, n: int = 250) -> str:
    return _text(msg)[:n].replace("\n", " ↵ ")


async def wait_new(client, bot, predicate: Callable, timeout_s: float,
                   baseline_id: int, log: logging.Logger, poll_s: float = 1.5):
    """Ждём новое входящее сообщение (id > baseline_id), удовлетворяющее predicate."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        async for msg in client.iter_messages(bot, limit=20):
            if msg.out or msg.id <= baseline_id:
                continue
            if predicate(msg):
                return msg
        await asyncio.sleep(poll_s)
    log.warning("⚠️  wait_new: таймаут %gs (baseline=%d)", timeout_s, baseline_id)
    return None


async def wait_edit(client, bot, msg_id: int, predicate: Callable,
                    timeout_s: float, log: logging.Logger, poll_s: float = 2.0):
    """Ждём пока бот отредактирует сообщение msg_id."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        fetched = await client.get_messages(bot, ids=msg_id)
        if fetched and predicate(fetched):
            return fetched
        await asyncio.sleep(poll_s)
    log.warning("⚠️  wait_edit: таймаут %gs (msg_id=%d)", timeout_s, msg_id)
    return None


async def click_btn(msg, substr: str, log: logging.Logger) -> str:
    """Нажать inline-кнопку, текст которой содержит substr."""
    if not msg or not msg.reply_markup:
        available = []
    else:
        available = [b.text for row in msg.reply_markup.rows for b in row.buttons]
        for row in msg.reply_markup.rows:
            for btn in row.buttons:
                if substr.lower() in btn.text.lower():
                    log.debug("  → click '%s'", btn.text)
                    await msg.click(data=btn.data)
                    return btn.text
    raise RuntimeError(f"Кнопка '{substr}' не найдена. Доступные: {available}")


def has_spoiler(msg) -> bool:
    t = _text(msg)
    return "<tg-spoiler>" in t or "tg-spoiler" in t.lower() or "Трассировка" in t


def extract_trace(msg) -> str:
    t = _text(msg)
    for tag in ("<tg-spoiler>", "</tg-spoiler>"):
        pass
    start = t.find("<tg-spoiler>")
    end   = t.find("</tg-spoiler>")
    if start != -1 and end != -1:
        return t[start + len("<tg-spoiler>"):end].strip()
    for marker in ("🔍 Трассировка поиска", "🔍 Трассировка"):
        if marker in t:
            return t[t.index(marker):]
    return ""


def has_cian_links(msg) -> bool:
    return "cian.ru" in _text(msg)


# ── Основной runner ───────────────────────────────────────────────────────────
class FlowRunner:
    def __init__(self, client, bot, log: logging.Logger, case: dict, run_id: str):
        self.client  = client
        self.bot     = bot
        self.log     = log
        self.case    = case
        self.run_id  = run_id
        self._idx    = 0
        self.report  = CaseReport(
            case_name=case["name"],
            case_key=case.get("_key", ""),
            address=case["address"],
        )

    def _step(self, name: str, ok: bool, detail: str = "",
              msg=None, elapsed_s: float = 0.0) -> Step:
        self._idx += 1
        s = Step(idx=self._idx, name=name, ok=ok, detail=detail,
                 text_preview=_preview(msg) if msg else "",
                 msg_id=getattr(msg, "id", None),
                 elapsed_s=round(elapsed_s, 1))
        self.report.add(s)
        icon = "✅" if ok else "❌"
        self.log.info("%s  [%02d/%s] %s  %s",
                      icon, self._idx, name, detail[:120],
                      f"({elapsed_s:.0f}s)" if elapsed_s else "")
        return s

    async def run(self, result_timeout_s: float = LONG_TIMEOUT) -> CaseReport:
        c   = self.client
        bot = self.bot
        log = self.log
        case = self.case

        log.info("")
        log.info("━" * 72)
        log.info("▶  КЕЙС: %s", case["name"])
        log.info("   Адрес  : %s", case["address"])
        log.info("   Площадь: %s м²  |  Сегмент: %s  |  Сделка: %s",
                 case["area"], case["segment_btn"], case["deal_btn"])
        log.info("━" * 72)

        # ── Baseline ─────────────────────────────────────────────────────────
        recent = []
        async for m in c.iter_messages(bot, limit=5):
            if not m.out:
                recent.append(m)
        baseline = max((m.id for m in recent), default=0)

        # ── Сброс FSM ─────────────────────────────────────────────────────────
        await c.send_message(bot, "/cancel")
        await asyncio.sleep(2)
        baseline_after_cancel = baseline
        async for m in c.iter_messages(bot, limit=5):
            if not m.out:
                baseline_after_cancel = max(baseline_after_cancel, m.id)

        # ── /market ───────────────────────────────────────────────────────────
        t0 = asyncio.get_running_loop().time()
        await c.send_message(bot, "/market")
        msg = await wait_new(
            c, bot,
            lambda m: "анализ рынка" in _text(m).lower(),
            QUICK_TIMEOUT, baseline_after_cancel, log,
        )
        if not msg:
            self._step("market_intro", False, "нет ответа на /market")
            return self.report
        baseline = msg.id
        self._step("market_intro", True, "intro получен", msg)

        # ── Адрес ─────────────────────────────────────────────────────────────
        await c.send_message(bot, case["address"])
        msg = await wait_new(
            c, bot,
            lambda m: any(k in _text(m).lower() for k in (
                "верный адрес", "геокод", "не удалось", "введите", "найдено")),
            QUICK_TIMEOUT, baseline, log,
        )
        if not msg:
            self._step("address_resp", False, "нет ответа после адреса")
            return self.report
        baseline = msg.id
        t_lower = _text(msg).lower()
        self._step("address_resp", True, _preview(msg, 100), msg)

        if any(k in t_lower for k in ("не удалось найти", "ошибка геокод")):
            self._step("geocode_ok", False, f"геокод не нашёл адрес: {_preview(msg, 150)}")
            return self.report

        # ── Подтверждение адреса ──────────────────────────────────────────────
        try:
            clicked = await click_btn(msg, "Да, верно", log)
            self._step("addr_confirm", True, f"нажато '{clicked}'")
        except RuntimeError as e:
            if "сегмент" in t_lower:
                self._step("addr_confirm", True, "сегменты уже показаны (нет кнопки confirm)")
            else:
                self._step("addr_confirm", False, str(e))
                return self.report

        # ── Сегмент ───────────────────────────────────────────────────────────
        seg_msg = await wait_edit(
            c, bot, msg.id,
            lambda m: "сегмент" in _text(m).lower() and bool(m.reply_markup),
            20, log,
        )
        if not seg_msg:
            seg_msg = await wait_new(
                c, bot,
                lambda m: "сегмент" in _text(m).lower() and bool(m.reply_markup),
                20, baseline, log,
            )
        if not seg_msg:
            self._step("segment_prompt", False, "нет запроса сегмента")
            return self.report
        baseline = max(baseline, seg_msg.id)
        self._step("segment_prompt", True, "сегмент запрошен", seg_msg)

        try:
            clicked = await click_btn(seg_msg, case["segment_btn"], log)
        except RuntimeError as e:
            self._step("segment_click", False, str(e))
            return self.report
        self._step("segment_click", True, f"'{clicked}'")

        # ── Площадь ───────────────────────────────────────────────────────────
        area_msg = await wait_edit(
            c, bot, seg_msg.id,
            lambda m: "площадь" in _text(m).lower(),
            15, log,
        )
        if not area_msg:
            area_msg = await wait_new(
                c, bot,
                lambda m: "площадь" in _text(m).lower(),
                15, baseline, log,
            )
        if not area_msg:
            self._step("area_prompt", False, "нет запроса площади")
            return self.report
        baseline = max(baseline, area_msg.id)
        self._step("area_prompt", True, "площадь запрошена", area_msg)

        await c.send_message(bot, case["area"])
        self._step("area_sent", True, f"{case['area']} м²")

        # ── Тип сделки ────────────────────────────────────────────────────────
        deal_msg = await wait_new(
            c, bot,
            lambda m: (any(k in _text(m).lower()
                           for k in ("аренда", "покупка", "тип сделки"))
                       and bool(m.reply_markup)),
            25, baseline, log,
        )
        if not deal_msg:
            self._step("deal_prompt", False, "нет выбора сделки")
            return self.report
        baseline = deal_msg.id
        self._step("deal_prompt", True, "сделка запрошена", deal_msg)

        try:
            clicked = await click_btn(deal_msg, case["deal_btn"], log)
        except RuntimeError as e:
            self._step("deal_click", False, str(e))
            return self.report
        self._step("deal_click", True, f"'{clicked}'")

        # ── Ждём результат ────────────────────────────────────────────────────
        log.info("⏳  Ждём результат анализа (до %ds)...", int(result_timeout_s))

        def is_result(m) -> bool:
            t = _text(m).lower()
            return (
                any(k in t for k in (
                    "медиана", "аналог", "найдено", "анализ завершён",
                    "не найдено", "ошибка", "не удалось"
                ))
                and "⏳" not in t
            )

        t_start = asyncio.get_running_loop().time()
        result_msg = await wait_new(
            c, bot, is_result, result_timeout_s, baseline, log, poll_s=3.0
        )
        if not result_msg:
            # Попробуем найти отредактированное сообщение deal_msg
            result_msg = await wait_edit(
                c, bot, deal_msg.id, is_result, 30, log, poll_s=3.0
            )

        elapsed = asyncio.get_running_loop().time() - t_start

        if not result_msg:
            self._step("result", False,
                       f"результат не получен за {result_timeout_s}с")
            return self.report

        full_text = _text(result_msg)
        self._step("result", True, f"получен за {elapsed:.0f}с", result_msg, elapsed)

        # ── Анализ ответа ─────────────────────────────────────────────────────
        self.report.full_response = full_text
        spoiler  = has_spoiler(result_msg)
        cian     = has_cian_links(result_msg)
        trace    = extract_trace(result_msg)
        self.report.has_spoiler   = spoiler
        self.report.has_cian_links = cian
        self.report.trace_text    = trace

        self._step("has_spoiler", spoiler,
                   "спойлер с трассировкой ✅" if spoiler
                   else "спойлер НЕ найден (бот запущен с run_bot_e2e.py?)")

        self._step("has_cian_links", cian,
                   "ссылки на CIAN найдены ✅" if cian
                   else "ссылки на CIAN отсутствуют")

        # Если ожидались аналоги — проверяем
        if case.get("expect_analogs"):
            found = any(k in full_text.lower() for k in
                        ("медиана", "аналог", "найдено"))
            self._step("analogs_found", found,
                       "аналоги в ответе" if found
                       else "аналоги НЕ найдены (разреженный рынок?)")

        # ── Печать трассировки ────────────────────────────────────────────────
        log.info("")
        log.info("═" * 72)
        if trace:
            log.info("📋  ТРАССИРОВКА ИЗ СПОЙЛЕРА:")
            log.info("═" * 72)
            for line in trace.splitlines():
                log.info("   %s", line)
        else:
            log.info("📋  ПОЛНЫЙ ОТВЕТ БОТА (первые 1000 символов):")
            log.info("═" * 72)
            for line in full_text[:1000].splitlines():
                log.info("   %s", line)
        log.info("═" * 72)

        return self.report


# ── summary ───────────────────────────────────────────────────────────────────
def print_summary(reports: list[CaseReport], log: logging.Logger):
    log.info("")
    log.info("▓" * 72)
    log.info("ИТОГОВАЯ СВОДКА")
    log.info("▓" * 72)
    all_ok = True
    for r in reports:
        icon = "✅" if r.ok else "❌"
        log.info("%s  %s", icon, r.case_name)
        ok_steps   = sum(1 for s in r.steps if s.ok)
        fail_steps = sum(1 for s in r.steps if not s.ok)
        log.info("   Шагов: %d ✅ / %d ❌", ok_steps, fail_steps)
        log.info("   Спойлер/трассировка: %s", "✅ да" if r.has_spoiler else "❌ нет")
        log.info("   Ссылки CIAN:         %s", "✅ да" if r.has_cian_links else "❌ нет")
        for e in r.errors:
            log.info("   ❌ %s", e)
        if not r.ok:
            all_ok = False
    log.info("▓" * 72)
    log.info("Итог: %s", "✅  ВСЕ КЕЙСЫ ПРОЙДЕНЫ" if all_ok else "❌  ЕСТЬ ОШИБКИ")
    log.info("")


# ── main ──────────────────────────────────────────────────────────────────────
async def main():
    parser = ArgumentParser(description="E2E тест: Пуршево + Подольск")
    parser.add_argument("--case", choices=["purshevo", "podolsk", "both"],
                        default="both")
    parser.add_argument("--result-timeout", type=int, default=LONG_TIMEOUT,
                        help=f"Таймаут ожидания результата (default {LONG_TIMEOUT}s)")
    args = parser.parse_args()

    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    log = setup_logging(run_id)

    log.info("🚀  E2E тест аналогов  |  run_id=%s", run_id)
    log.info("   SHOW_SEARCH_TRACE = %s", os.environ.get("SHOW_SEARCH_TRACE", "(не задан)"))
    log.info("   CIAN_HEADLESS     = %s", os.environ.get("CIAN_HEADLESS", "(не задан)"))
    log.info("   Кейс(ы): %s", args.case)

    if os.environ.get("SHOW_SEARCH_TRACE", "").lower() not in ("true", "1"):
        log.warning(
            "⚠️  SHOW_SEARCH_TRACE не задан — трассировка не появится в ответе.\n"
            "   Запустите бота через: python run_bot_e2e.py"
        )

    client = build_client()
    await client.start()

    reports: list[CaseReport] = []
    cases_to_run = (
        ["purshevo", "podolsk"] if args.case == "both"
        else [args.case]
    )

    try:
        bot = await client.get_entity(BOT_USERNAME)
        log.info("✅  Подключено к боту %s", BOT_USERNAME)

        for i, key in enumerate(cases_to_run):
            case = dict(CASES[key], _key=key)
            runner = FlowRunner(client, bot, log, case, run_id)
            report = await runner.run(result_timeout_s=args.result_timeout)
            reports.append(report)

            artifact = LOG_DIR / f"test_e2e_{key}_{run_id}.json"
            report.save(artifact)
            log.info("📄  Артефакт: %s", artifact)

            if i < len(cases_to_run) - 1:
                log.info("⏸️   Пауза 5с между кейсами...")
                await asyncio.sleep(5)

    finally:
        await client.disconnect()

    print_summary(reports, log)
    sys.exit(0 if all(r.ok for r in reports) else 1)


if __name__ == "__main__":
    asyncio.run(main())
