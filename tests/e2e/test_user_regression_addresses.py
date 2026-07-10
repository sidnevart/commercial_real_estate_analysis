"""
E2E-тесты 3 регрессионных адресов пользователя через реального бота (Telethon).

Гоняет ``/market`` flow для каждого адреса (адрес → подтверждение геометки →
сегмент → площадь → тип сделки → результат). Пользователь видит ответы бота
прямо в чате с @nedvizhka_analys_with_ai_bot.

Требует:
  1. Бот запущен: ``python run_bot_local.py``
  2. Сессия Telethon: ``bot_data/telegram_e2e_session.session``
     (иначе ``python scripts/save_telegram_session.py``)
  3. Креды в .env: TELEGRAM_API_ID, TELEGRAM_API_HASH, TEST_BOT_TOKEN

Запуск:
    ./ci-venv/bin/python -m pytest tests/e2e/test_user_regression_addresses.py -m e2e -v -s

Сегмент/тип сделки можно переопределить через env:
    USER_REG_SEGMENT=office USER_REG_DEAL=sale
"""
import asyncio
import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

logger = logging.getLogger("e2e_user_regression")

REGISTRY = Path(__file__).parent.parent.parent / "data" / "analog_regressions.jsonl"

# 3 регрессионных адреса пользователя. (address, area_fallback_m2)
# area берётся из реестра (см. _area_from_registry) — единый источник правды,
# synced с scripts/run_address_regression.py. Fallback — если адреса нет в реестре.
USER_ADDRESSES = [
    ("Россия, Московская область, Балашиха, шоссе Энтузиастов, 9/2", 100),
    ("Россия, Московская область, городской округ Люберцы, пгт Мирный, улица Академика Северина", 100),
    ("Россия, Московская область, Балашиха, микрорайон Салтыковка, Разинское шоссе, 69", 1000),
]


def _area_from_registry(address: str, default: int) -> int:
    """area из самой свежей записи реестра для этого адреса, иначе default."""
    if not REGISTRY.exists():
        return default
    norm = address.strip().lower()
    match = None
    for line in REGISTRY.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            c = json.loads(line)
        except Exception:  # noqa: BLE001
            continue
        if c.get("address", "").strip().lower() == norm:
            match = c  # последняя точная запись (реестр append-only) = самая свежая
    if match and match.get("area"):
        try:
            return int(float(match["area"]))
        except Exception:  # noqa: BLE001
            return default
    return default

_SEGMENT_LABELS = {
    "office": "Офис",
    "retail": "ритейл",
    "warehouse": "Склад",
    "industrial": "Производство",
    "building": "Здание",
    "land": "Земля",
}
_DEAL_LABELS = {"rent": "Аренда", "sale": "Продажа"}


def _ids(cases):
    return [f"addr{i+1}" for i, _ in enumerate(cases)]


@pytest.mark.e2e
@pytest.mark.slow
@pytest.mark.asyncio
@pytest.mark.parametrize("case", USER_ADDRESSES, ids=_ids(USER_ADDRESSES))
class TestUserRegressionAddresses:
    """Прогон /market для 3 адресов пользователя."""

    async def test_market_flow_responds(self, case, telegram_client, bot_entity):
        if not telegram_client or not bot_entity:
            pytest.skip("Telegram client not available")
        try:
            from tests.e2e.test_real_flow import FlowTester
        except ImportError:
            pytest.skip("FlowTester not available")

        address, area = case
        # Берём area из реестра тем же путём, что и scripts/run_address_regression.py
        # (build_case) — единый источник правды, без расхождений. Lazy import —
        # чтобы не тащить тяжёлую цепочку bot/parser на этапе collection.
        try:
            sys.path.insert(0, str(Path(__file__).parent.parent.parent / "scripts"))
            from run_address_regression import load_registry_cases, build_case  # type: ignore
            _registry = load_registry_cases(REGISTRY, 1000)
            area = int(build_case(_registry, address, 10.0, area)["area"])
        except Exception:  # noqa: BLE001
            area = _area_from_registry(address, area)
        segment = os.getenv("USER_REG_SEGMENT", "retail")
        deal = os.getenv("USER_REG_DEAL", "sale")
        seg_label = _SEGMENT_LABELS.get(segment, "Офис")
        deal_label = _DEAL_LABELS.get(deal, "Продажа")

        tester = FlowTester(telegram_client, bot_entity, test_name=f"user_reg_{address[:20]}")
        logger.info("▶ address='%s' segment=%s deal=%s area=%s", address, segment, deal, area)

        # Пауза между тестами (семафор бота + возможный предыдущий анализ).
        await asyncio.sleep(20)

        # 1. /market
        await tester.send("/market", description="start /market")
        msg = await tester.wait_response(timeout=10, description="wait prompt")
        assert msg, "No response to /market"

        # 2. Адрес
        await tester.send(address, description="enter address")
        msg = await tester.wait_response(timeout=20, description="after address")
        assert msg, "No response after address"

        # 3. Подтверждение геометки
        if msg.reply_markup and hasattr(msg.reply_markup, "rows"):
            clicked = False
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if any(kw in (btn.text or "").lower() for kw in ["правильн", "верн", "да", "✅"]):
                        await msg.click(data=btn.data)
                        msg = await tester.wait_response(timeout=15, description="after confirm location")
                        clicked = True
                        break
                if clicked:
                    break

        # 4. Сегмент
        if msg and msg.reply_markup:
            clicked = False
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if seg_label.lower() in (btn.text or "").lower():
                        await msg.click(data=btn.data)
                        clicked = True
                        break
                if clicked:
                    break
            if clicked:
                msg = await tester.wait_response(timeout=10, description="after segment")

        # 5. Площадь
        await tester.send(str(area), description="enter area")
        msg = await tester.wait_response(timeout=10, description="after area")

        # 6. Тип сделки
        if msg and msg.reply_markup:
            clicked = False
            for row in msg.reply_markup.rows:
                for btn in row.buttons:
                    if deal_label.lower() in (btn.text or "").lower():
                        await msg.click(data=btn.data)
                        clicked = True
                        break
                if clicked:
                    break

        # 7. Результат (live CIAN — долго, до live_search_timeout_sec=420).
        # Финальный таймаут ≥ 420 (env USER_REG_FINAL_TIMEOUT), иначе false-negative
        # на медленном CIAN-поиске, который бот ещё обрабатывает.
        final_timeout = max(120, int(os.getenv("USER_REG_FINAL_TIMEOUT", "420")))
        final_msg = await tester.wait_response(timeout=final_timeout, description="wait analysis result")
        assert final_msg, "No final response from /market"

        final_text = (final_msg.text or "").lower()
        has_result = any(kw in final_text for kw in [
            "аналог", "предложен", "рынок", "не найден", "цена", "м²", "₽", "трассировк"
        ])
        assert has_result, (
            f"Final response doesn't look like market analysis: {final_text[:300]}"
        )
        logger.info("✅ Bot responded for '%s'", address[:50])