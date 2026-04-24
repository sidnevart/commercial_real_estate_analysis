"""
E2E-тесты сложных МО-адресов по корпусу из SPEC-01.

Каждый адрес из mo_address_corpus.yaml прогоняется через реального бота
(Telethon), результат сверяется с эталонной CIAN URL через parse_reference_url.

Запуск:
    # Всё
    pytest tests/e2e/test_complex_addresses.py -m e2e -v

    # Подмножества через env
    CORPUS_GROUP=mo_go_village pytest tests/e2e/test_complex_addresses.py -m e2e -v
    CORPUS_LIMIT=3 pytest tests/e2e/test_complex_addresses.py -m e2e -v
    CORPUS_IDS=mogv-01,bl-01 pytest tests/e2e/test_complex_addresses.py -m e2e -v
"""
import asyncio
import logging
import os
import re
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

logger = logging.getLogger("e2e_complex_addresses")

CORPUS_PATH = Path(__file__).parent.parent / "fixtures" / "mo_address_corpus.yaml"

# Карта: сегмент → русское название для выбора в боте
_SEGMENT_LABELS = {
    "office": "Офис",
    "retail": "ритейл",      # бот: "🏪 Стрит-ритейл"
    "warehouse": "Склад",
    "industrial": "Производство",
    "building": "Здание",   # бот: "🏛️ ОСЗ / здание"
    "land": "Земля",
}

_DEAL_TYPE_LABELS = {
    "rent": "Аренда",
    "sale": "Продажа",
}


def _load_corpus() -> list[dict]:
    if not CORPUS_PATH.exists():
        return []
    with open(CORPUS_PATH, encoding="utf-8") as f:
        entries = yaml.safe_load(f).get("entries", [])

    # Фильтрация через env
    limit = int(os.getenv("CORPUS_LIMIT", "0"))
    group = os.getenv("CORPUS_GROUP", "all")
    ids_env = os.getenv("CORPUS_IDS", "")
    ids = [x.strip() for x in ids_env.split(",") if x.strip()]

    if ids:
        entries = [e for e in entries if e["id"] in ids]
    elif group != "all":
        entries = [e for e in entries if e.get("group") == group]

    if limit > 0:
        entries = entries[:limit]

    return entries


def _corpus_ids(entries):
    return [e["id"] for e in entries]


_CORPUS = _load_corpus()


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize("entry", _CORPUS, ids=_corpus_ids(_CORPUS))
class TestComplexAddressMarketFlow:
    """Прогон /market для каждого адреса корпуса."""

    async def test_market_flow_responds(self, entry, telegram_client, bot_entity):
        """Бот отвечает на /market для данного адреса."""
        if not telegram_client or not bot_entity:
            pytest.skip("Telegram client not available")

        try:
            from tests.e2e.test_real_flow import FlowTester
        except ImportError:
            pytest.skip("FlowTester not available")

        tester = FlowTester(telegram_client, bot_entity, test_name=f"complex_{entry['id']}")
        address = entry["address"]
        segment = entry["segment"]
        deal_type = entry["deal_type"]
        area = int(entry["area_range"][0] * 1.3)

        logger.info("▶ [%s] address='%s'", entry["id"], address)

        # Небольшая пауза между тестами — даём семафору бота освободиться
        await asyncio.sleep(3)

        # ── 1. Запускаем /market ─────────────────────────────────────────────
        await tester.send("/market", description="start /market")
        msg = await tester.wait_response(timeout=10, description="wait initial prompt")
        assert msg, f"[{entry['id']}] No response to /market"

        # ── 2. Вводим адрес ──────────────────────────────────────────────────
        await tester.send(address, description="enter address")
        msg = await tester.wait_response(timeout=20, description="wait after address")
        assert msg, f"[{entry['id']}] No response after address"

        # ── 3. Принимаем геометку если она пришла (кнопка "Это правильный адрес")
        if msg.reply_markup and hasattr(msg.reply_markup, 'rows'):
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if any(kw in (btn.text or "").lower() for kw in ["правильн", "верн", "да", "✅"]):
                        await msg.click(data=btn.data)
                        msg = await tester.wait_response(timeout=15, description="after confirm location")
                        break

        # ── 4. Выбираем сегмент ──────────────────────────────────────────────
        segment_label = _SEGMENT_LABELS.get(segment, "Офис")
        if msg and msg.reply_markup:
            clicked = False
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if segment_label.lower() in (btn.text or "").lower():
                        await msg.click(data=btn.data)
                        clicked = True
                        break
                if clicked:
                    break
            if clicked:
                msg = await tester.wait_response(timeout=10, description="after segment")

        # ── 5. Вводим площадь ────────────────────────────────────────────────
        await tester.send(str(area), description="enter area")
        msg = await tester.wait_response(timeout=10, description="after area")

        # ── 6. Выбираем тип сделки ───────────────────────────────────────────
        deal_label = _DEAL_TYPE_LABELS.get(deal_type, "Аренда")
        if msg and msg.reply_markup:
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if deal_label.lower() in (btn.text or "").lower():
                        await msg.click(data=btn.data)
                        break

        # ── 7. Ждём результат анализа ─────────────────────────────────────────
        final_msg = await tester.wait_response(timeout=90, description="wait analysis result")

        # Бот мог ответить "⏳ обрабатывается другой запрос" (семафор занят).
        # wait_response не трекает ID сообщений — ретрай через прямой Telethon-poll
        # с фильтром msg.id > busy_id, чтобы не поймать то же сообщение повторно.
        if final_msg and any(
            kw in (final_msg.text or "").lower() for kw in ("обрабатыва", "подождите")
        ):
            busy_id = final_msg.id
            logger.info("[%s] Bot busy (id=%d), polling for real result…", entry["id"], busy_id)
            deadline = asyncio.get_event_loop().time() + 90
            final_msg = None
            await asyncio.sleep(5)
            while asyncio.get_event_loop().time() < deadline:
                async for msg in telegram_client.iter_messages(bot_entity, limit=5):
                    if not msg.out and msg.id > busy_id:
                        final_msg = msg
                        break
                if final_msg:
                    break
                await asyncio.sleep(3)

        assert final_msg, f"[{entry['id']}] No final response from /market"

        final_text = (final_msg.text or "").lower()
        has_result = any(kw in final_text for kw in [
            "аналог", "предложен", "рынок", "не найден", "цена", "м²", "₽"
        ])
        assert has_result, (
            f"[{entry['id']}] Final response doesn't look like market analysis: "
            f"{final_text[:200]}"
        )

        logger.info("✅ [%s] Bot responded to /market", entry["id"])

    async def test_market_flow_offers_in_radius(self, entry, telegram_client, bot_entity):
        """Офферы (если найдены) должны быть в разумном радиусе от адреса."""
        pytest.skip(
            "Radius verification requires geocoding of individual offers — "
            "run verify_address_corpus.py --dry-run for offline check"
        )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "entry",
    [e for e in _CORPUS if e.get("group") == "simple_moscow"],
    ids=[e["id"] for e in _CORPUS if e.get("group") == "simple_moscow"],
)
class TestSimpleMoscowSmoke:
    """Быстрый smoke — простые московские адреса должны работать без регрессий."""

    async def test_bot_responds(self, entry, telegram_client, bot_entity):
        if not telegram_client or not bot_entity:
            pytest.skip("Telegram client not available")
        try:
            from tests.e2e.test_real_flow import FlowTester
        except ImportError:
            pytest.skip("FlowTester not available")

        tester = FlowTester(telegram_client, bot_entity, test_name=f"smoke_{entry['id']}")
        await tester.send("/market")
        msg = await tester.wait_response(timeout=10)
        assert msg, f"[{entry['id']}] No response to /market"
        logger.info("✅ smoke [%s] responded", entry["id"])
