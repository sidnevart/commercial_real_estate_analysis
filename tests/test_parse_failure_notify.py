"""
Тесты Stage 3: уведомления админам при провале/успехе парсинга.
- bot.bot_service.BotService.send_admin_alert (unit)
- parser.scheduler_v2.daily_production_run_v2 — алерт при ошибке и при успехе
"""
import asyncio
import pytest
from unittest.mock import patch, MagicMock, AsyncMock


class TestSendAdminAlert:
    @pytest.mark.asyncio
    async def test_sends_to_all_admins_plain_text(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock()
        with patch("bot.bot_service.CONFIG", {"admin_user_ids": [10, 20]}), \
             patch("bot.bot_service.asyncio.sleep", new=AsyncMock()):
            await svc.send_admin_alert("hello <world>")
        assert svc.bot.send_message.call_count == 2
        chats = {c.kwargs.get("chat_id") for c in svc.bot.send_message.call_args_list}
        assert chats == {10, 20}
        # parse_mode=None → plain text (символы < > не ломают разметку)
        assert all(c.kwargs.get("parse_mode") is None for c in svc.bot.send_message.call_args_list)

    @pytest.mark.asyncio
    async def test_no_send_when_not_initialized(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = False
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock()
        with patch("bot.bot_service.CONFIG", {"admin_user_ids": [10]}):
            await svc.send_admin_alert("hi")
        svc.bot.send_message.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_send_when_no_admins(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock()
        with patch("bot.bot_service.CONFIG", {"admin_user_ids": []}):
            await svc.send_admin_alert("hi")
        svc.bot.send_message.assert_not_called()

    @pytest.mark.asyncio
    async def test_send_failure_does_not_raise(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock(side_effect=RuntimeError("telegram down"))
        with patch("bot.bot_service.CONFIG", {"admin_user_ids": [10]}), \
             patch("bot.bot_service.asyncio.sleep", new=AsyncMock()):
            # не должно пробросить
            await svc.send_admin_alert("hi")


class TestDailyProductionRunNotify:
    @pytest.mark.asyncio
    async def test_failure_sends_admin_alert(self):
        from parser import scheduler_v2 as sched
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("cian down"))) as mock_run, \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()) as mock_alert:
            await sched.daily_production_run_v2()
        mock_run.assert_awaited_once()
        mock_alert.assert_awaited_once()
        text = mock_alert.call_args.args[0]
        assert "Ошибка парсинга" in text and "cian down" in text

    @pytest.mark.asyncio
    async def test_success_sends_summary(self):
        from parser import scheduler_v2 as sched
        with patch.object(sched, "parser_main_v2", new=AsyncMock(return_value=None)), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 5, "total_offers": 30}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()) as mock_alert:
            await sched.daily_production_run_v2()
        mock_alert.assert_awaited_once()
        text = mock_alert.call_args.args[0]
        assert "Парсинг завершён" in text