#!/usr/bin/env python3
"""
Smoke: /market -> result -> "Оценить лот"

Проверяет, что кнопка после завершения анализа рынка
переводит пользователя в сценарий оценки лота.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable

from telethon import TelegramClient
from telethon.sessions import StringSession

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from core.config import CONFIG


BOT_USERNAME = "@nedvizhka_analys_with_ai_bot"
SESSION_FILE = ROOT / "bot_data" / "telegram_e2e_session"
SESSION_STRING_FILE = ROOT / "bot_data" / "telegram_session_string.txt"


@dataclass
class Step:
    name: str
    ok: bool
    details: str
    message_id: int | None = None
    text_preview: str | None = None
    at: str = datetime.now().isoformat()


def build_client() -> TelegramClient:
    api_id = CONFIG.get("telegram_api_id")
    api_hash = CONFIG.get("telegram_api_hash")
    if not api_id or not api_hash:
        raise RuntimeError("TELEGRAM_API_ID / TELEGRAM_API_HASH are not configured")

    if SESSION_FILE.with_suffix(".session").exists():
        return TelegramClient(str(SESSION_FILE), api_id, api_hash)

    if SESSION_STRING_FILE.exists():
        session_string = SESSION_STRING_FILE.read_text(encoding="utf-8").strip()
        return TelegramClient(StringSession(session_string), api_id, api_hash)

    raise RuntimeError("Telegram session is missing in bot_data/")


async def get_recent_incoming(client: TelegramClient, bot) -> list:
    messages = []
    async for msg in client.iter_messages(bot, limit=15):
        if not msg.out:
            messages.append(msg)
    return messages


async def wait_for_message(
    client: TelegramClient,
    bot,
    predicate: Callable,
    timeout_sec: float,
    baseline_id: int,
):
    deadline = asyncio.get_running_loop().time() + timeout_sec
    while asyncio.get_running_loop().time() < deadline:
        async for msg in client.iter_messages(bot, limit=15):
            if msg.out or msg.id <= baseline_id:
                continue
            if predicate(msg):
                return msg
        await asyncio.sleep(1.5)
    return None


async def wait_for_message_edit(
    client: TelegramClient,
    bot,
    message_id: int,
    predicate: Callable,
    timeout_sec: float,
):
    deadline = asyncio.get_running_loop().time() + timeout_sec
    while asyncio.get_running_loop().time() < deadline:
        msg = await client.get_messages(bot, ids=message_id)
        if msg and predicate(msg):
            return msg
        await asyncio.sleep(1.0)
    return None


async def wait_for_evaluate_start(
    client: TelegramClient,
    bot,
    *,
    message_id: int,
    baseline_id: int,
    timeout_sec: float,
):
    def is_evaluate_prompt(msg) -> bool:
        text = (getattr(msg, "text", "") or "").lower()
        return "оценка лота" in text and "введите адрес" in text

    deadline = asyncio.get_running_loop().time() + timeout_sec
    while asyncio.get_running_loop().time() < deadline:
        edited = await client.get_messages(bot, ids=message_id)
        if edited and is_evaluate_prompt(edited):
            return edited

        async for msg in client.iter_messages(bot, limit=15):
            if msg.out or msg.id <= baseline_id:
                continue
            if is_evaluate_prompt(msg):
                return msg

        await asyncio.sleep(1.0)
    return None


async def click_button(message, button_substring: str):
    if not message or not message.reply_markup:
        raise RuntimeError(f"Message has no buttons: {button_substring}")
    for row in message.reply_markup.rows:
        for button in row.buttons:
            if button_substring.lower() in button.text.lower():
                await message.click(data=button.data)
                return
    raise RuntimeError(f"Button not found: {button_substring}")


def preview(msg) -> str:
    text = getattr(msg, "text", "") or ""
    return text.replace("\n", " ")[:220]


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--address", default="Москва, Ленинский пр-т 42")
    parser.add_argument("--area", default="42")
    parser.add_argument("--segment-button", default="Офис")
    parser.add_argument("--deal-button", default="Покупка")
    parser.add_argument("--result-timeout-sec", type=int, default=900)
    parser.add_argument("--expect-evaluate", default="true")
    parser.add_argument("--expected-final-substring", default="")
    parser.add_argument("--artifact", default=str(ROOT / "logs" / "smoke_market_to_evaluate.json"))
    args = parser.parse_args()
    expect_evaluate = str(args.expect_evaluate).strip().lower() not in {"0", "false", "no"}

    artifact_path = Path(args.artifact)
    artifact_path.parent.mkdir(parents=True, exist_ok=True)

    steps: list[Step] = []

    client = build_client()
    await client.start()
    try:
        bot = await client.get_entity(BOT_USERNAME)
        recent = await get_recent_incoming(client, bot)
        baseline_id = max((msg.id for msg in recent), default=0)

        await client.send_message(bot, "/market")
        msg = await wait_for_message(
            client,
            bot,
            lambda m: "анализ рынка" in ((m.text or "").lower()),
            timeout_sec=30,
            baseline_id=baseline_id,
        )
        if not msg:
            raise RuntimeError("No /market intro response")
        steps.append(Step("market_intro", True, "received intro", msg.id, preview(msg)))
        baseline_id = msg.id

        await client.send_message(bot, args.address)
        msg = await wait_for_message(
            client,
            bot,
            lambda m: "это верный адрес" in ((m.text or "").lower()),
            timeout_sec=60,
            baseline_id=baseline_id,
        )
        if not msg:
            raise RuntimeError("No address confirmation")
        steps.append(Step("address_confirm", True, "received address confirm", msg.id, preview(msg)))
        baseline_id = msg.id

        await click_button(msg, "Да, верно")
        msg = await wait_for_message_edit(
            client,
            bot,
            message_id=msg.id,
            predicate=lambda m: "выберите" in ((m.text or "").lower()) and "сегмент" in ((m.text or "").lower()),
            timeout_sec=20,
        )
        if not msg:
            raise RuntimeError("No segment selection after address confirm")
        steps.append(Step("segment_prompt", True, "segment prompt shown", msg.id, preview(msg)))

        await click_button(msg, args.segment_button)
        msg = await wait_for_message_edit(
            client,
            bot,
            message_id=msg.id,
            predicate=lambda m: "введите площадь" in ((m.text or "").lower()),
            timeout_sec=20,
        )
        if not msg:
            raise RuntimeError("No area prompt after segment selection")
        steps.append(Step("area_prompt", True, "area prompt shown", msg.id, preview(msg)))
        baseline_id = msg.id

        await client.send_message(bot, args.area)
        msg = await wait_for_message(
            client,
            bot,
            lambda m: "тип сделки" in ((m.text or "").lower()),
            timeout_sec=20,
            baseline_id=baseline_id,
        )
        if not msg:
            raise RuntimeError("No deal type prompt after area")
        steps.append(Step("deal_prompt", True, "deal prompt shown", msg.id, preview(msg)))

        await click_button(msg, args.deal_button)
        result_msg = await wait_for_message_edit(
            client,
            bot,
            message_id=msg.id,
            predicate=lambda m: bool(m.reply_markup) and "оценить лот" in json.dumps(
                [[btn.text for btn in row.buttons] for row in m.reply_markup.rows],
                ensure_ascii=False,
            ).lower(),
            timeout_sec=args.result_timeout_sec,
        )
        if not result_msg:
            raise RuntimeError("No final /market result with 'Оценить лот' button")
        steps.append(Step("market_result", True, "market result shown", result_msg.id, preview(result_msg)))

        final_text = result_msg.text or ""
        if args.expected_final_substring and args.expected_final_substring.lower() not in final_text.lower():
            raise RuntimeError(
                f"Final market text does not contain expected substring: {args.expected_final_substring}"
            )

        if not expect_evaluate:
            payload = {
                "success": True,
                "address": args.address,
                "area": args.area,
                "segment_button": args.segment_button,
                "deal_button": args.deal_button,
                "result_timeout_sec": args.result_timeout_sec,
                "expect_evaluate": expect_evaluate,
                "finished_at": datetime.now().isoformat(),
                "steps": [asdict(step) for step in steps],
                "final_text": final_text,
            }
            artifact_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            print(json.dumps(payload, ensure_ascii=False, indent=2))
            return

        await click_button(result_msg, "Оценить лот")
        evaluate_msg = await wait_for_evaluate_start(
            client,
            bot,
            message_id=result_msg.id,
            baseline_id=result_msg.id,
            timeout_sec=25,
        )
        if not evaluate_msg:
            raise RuntimeError("Button click did not switch to evaluation flow")
        steps.append(Step("evaluate_started", True, "evaluation flow started", evaluate_msg.id, preview(evaluate_msg)))

        payload = {
            "success": True,
            "address": args.address,
            "area": args.area,
            "segment_button": args.segment_button,
            "deal_button": args.deal_button,
            "result_timeout_sec": args.result_timeout_sec,
            "expect_evaluate": expect_evaluate,
            "finished_at": datetime.now().isoformat(),
            "steps": [asdict(step) for step in steps],
            "final_text": evaluate_msg.text,
        }
        artifact_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    except Exception as exc:
        steps.append(Step("failure", False, str(exc)))
        payload = {
            "success": False,
            "error": str(exc),
            "finished_at": datetime.now().isoformat(),
            "steps": [asdict(step) for step in steps],
        }
        artifact_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        raise
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
