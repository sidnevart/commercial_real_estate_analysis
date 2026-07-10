"""
Тесты Stage 4: broadcast_to_subscribers (unit) + триггер в daily_production_run_v2
(N подряд провалов → «не работает», восстановление → «восстановлен», с конфиг-гейтом).
"""
import pytest
from unittest.mock import patch, MagicMock, AsyncMock


class TestBroadcastToSubscribers:
    @pytest.mark.asyncio
    async def test_sends_to_all(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock()
        with patch("bot.subscribers.load_subscribers", return_value=[10, 20, 30]), \
             patch("bot.bot_service.asyncio.sleep", new=AsyncMock()):
            sent = await svc.broadcast_to_subscribers("привет")
        assert sent == 3
        assert svc.bot.send_message.call_count == 3
        chats = {c.kwargs.get("chat_id") for c in svc.bot.send_message.call_args_list}
        assert chats == {10, 20, 30}

    @pytest.mark.asyncio
    async def test_per_subscriber_error_isolation(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        # первому подписчику — ошибка, второму — ок
        svc.bot.send_message = AsyncMock(side_effect=[RuntimeError("blocked"), None])
        with patch("bot.subscribers.load_subscribers", return_value=[1, 2]), \
             patch("bot.bot_service.asyncio.sleep", new=AsyncMock()):
            sent = await svc.broadcast_to_subscribers("x")
        assert sent == 1  # только второй получил

    @pytest.mark.asyncio
    async def test_no_subscribers_returns_zero(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = True
        svc.bot = MagicMock()
        svc.bot.send_message = AsyncMock()
        with patch("bot.subscribers.load_subscribers", return_value=[]):
            sent = await svc.broadcast_to_subscribers("x")
        assert sent == 0
        svc.bot.send_message.assert_not_called()

    @pytest.mark.asyncio
    async def test_not_initialized_returns_zero(self):
        from bot.bot_service import BotService
        svc = BotService()
        svc._initialized = False
        with patch("bot.subscribers.load_subscribers", return_value=[1]):
            sent = await svc.broadcast_to_subscribers("x")
        assert sent == 0


class TestDailyProductionRunSubscriberAlert:
    """Триггер Stage 4 в daily_production_run_v2."""

    def _reset(self, sched):
        sched._consecutive_parse_failures = 0
        sched._subscribers_alerted = False

    @pytest.mark.asyncio
    async def test_no_broadcast_below_threshold(self):
        from parser import scheduler_v2 as sched
        self._reset(sched)
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("boom"))), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc, \
             patch.object(sched, "CONFIG", {"subscriber_failure_alerts_enabled": True, "parse_failure_alert_threshold": 2}):
            await sched.daily_production_run_v2()
        # 1 провал (< порога 2) — подписчикам не шлём
        mock_bc.assert_not_awaited()
        assert sched._consecutive_parse_failures == 1

    @pytest.mark.asyncio
    async def test_broadcast_after_threshold_failures(self):
        from parser import scheduler_v2 as sched
        self._reset(sched)
        cfg = {"subscriber_failure_alerts_enabled": True, "parse_failure_alert_threshold": 2}
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("boom"))), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc, \
             patch.object(sched, "CONFIG", cfg):
            await sched.daily_production_run_v2()  # 1-й провал
            await sched.daily_production_run_v2()  # 2-й провал → порог
        mock_bc.assert_awaited_once()
        assert "не работает" in mock_bc.call_args.args[0]
        assert sched._subscribers_alerted is True
        # 3-й провал — повторной рассылки НЕ должно быть (уже оповещены)
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("boom"))), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc2, \
             patch.object(sched, "CONFIG", cfg):
            await sched.daily_production_run_v2()
        mock_bc2.assert_not_awaited()
        self._reset(sched)

    @pytest.mark.asyncio
    async def test_disabled_flag_no_broadcast(self):
        from parser import scheduler_v2 as sched
        self._reset(sched)
        cfg = {"subscriber_failure_alerts_enabled": False, "parse_failure_alert_threshold": 1}
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("boom"))), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc, \
             patch.object(sched, "CONFIG", cfg):
            await sched.daily_production_run_v2()
            await sched.daily_production_run_v2()
        mock_bc.assert_not_awaited()
        self._reset(sched)

    @pytest.mark.asyncio
    async def test_recovery_broadcasts_restored(self):
        from parser import scheduler_v2 as sched
        self._reset(sched)
        cfg = {"subscriber_failure_alerts_enabled": True, "parse_failure_alert_threshold": 1}
        # сначала доводим до оповещения
        with patch.object(sched, "parser_main_v2", new=AsyncMock(side_effect=RuntimeError("boom"))), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 0, "total_offers": 0}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc_fail, \
             patch.object(sched, "CONFIG", cfg):
            await sched.daily_production_run_v2()
        assert sched._subscribers_alerted is True
        # затем успех → «восстановлен»
        with patch.object(sched, "parser_main_v2", new=AsyncMock(return_value=None)), \
             patch.object(sched.dedup_db, "get_stats", return_value={"total_lots": 1, "total_offers": 5}), \
             patch.object(sched.bot_service, "send_admin_alert", new=AsyncMock()), \
             patch.object(sched.bot_service, "broadcast_to_subscribers", new=AsyncMock()) as mock_bc_ok, \
             patch.object(sched, "CONFIG", cfg):
            await sched.daily_production_run_v2()
        mock_bc_ok.assert_awaited_once()
        assert "восстановлен" in mock_bc_ok.call_args.args[0]
        assert sched._subscribers_alerted is False
        assert sched._consecutive_parse_failures == 0
        self._reset(sched)