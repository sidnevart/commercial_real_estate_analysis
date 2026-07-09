"""
Тесты Stage 2: core/schedule_utils.py + bot/handlers/parse_control.py
(конфигурируемое расписание, слэш-команды управления парсингом).
"""
import pytest
from unittest.mock import patch, MagicMock, AsyncMock


# ----------------- schedule_utils -----------------

class TestComputeParseTime:
    def test_basic_offset(self):
        from core.schedule_utils import compute_parse_time
        assert compute_parse_time("10:00", 7) == "03:00"

    def test_midnight_wrap(self):
        from core.schedule_utils import compute_parse_time
        # 03:00 - 7ч = 20:00 (предыдущий день)
        assert compute_parse_time("03:00", 7) == "20:00"

    def test_zero_offset(self):
        from core.schedule_utils import compute_parse_time
        assert compute_parse_time("12:00", 0) == "12:00"

    def test_full_day_wrap(self):
        from core.schedule_utils import compute_parse_time
        # 00:00 - 7ч = 17:00
        assert compute_parse_time("00:00", 7) == "17:00"

    def test_old_production_values(self):
        from core.schedule_utils import compute_parse_time
        # прежнее прод: send 12:00, offset 8 → parse 04:00
        assert compute_parse_time("12:00", 8) == "04:00"


class TestValidateTimeStr:
    def test_valid(self):
        from core.schedule_utils import validate_time_str
        assert validate_time_str("10:00") is True
        assert validate_time_str("00:00") is True
        assert validate_time_str("23:59") is True

    def test_invalid_hour(self):
        from core.schedule_utils import validate_time_str
        assert validate_time_str("24:00") is False
        assert validate_time_str("25:00") is False

    def test_invalid_minute(self):
        from core.schedule_utils import validate_time_str
        assert validate_time_str("10:60") is False

    def test_bad_format(self):
        from core.schedule_utils import validate_time_str
        assert validate_time_str("9:00") is False      # нужны 2 цифры часа
        assert validate_time_str("10:0") is False       # 2 цифры минут
        assert validate_time_str("abc") is False
        assert validate_time_str("10:00:00") is False


class TestGetScheduleTimes:
    def test_reads_from_config(self):
        from core import schedule_utils
        with patch("core.schedule_utils.load_config", return_value={
            "send_time": "10:00", "parse_send_offset_hours": 7,
        }):
            parse_t, send_t, offset = schedule_utils.get_schedule_times()
        assert (parse_t, send_t, offset) == ("03:00", "10:00", 7)

    def test_defaults_when_missing(self):
        from core import schedule_utils
        with patch("core.schedule_utils.load_config", return_value={}):
            parse_t, send_t, offset = schedule_utils.get_schedule_times()
        # дефолты: send 10:00, offset 7 → 03:00
        assert send_t == "10:00" and offset == 7 and parse_t == "03:00"

    def test_bad_offset_falls_back(self):
        from core import schedule_utils
        with patch("core.schedule_utils.load_config", return_value={
            "send_time": "10:00", "parse_send_offset_hours": "notanint",
        }):
            _, _, offset = schedule_utils.get_schedule_times()
        assert offset == 7  # DEFAULT_PARSE_SEND_OFFSET_HOURS


# ----------------- parse_control handlers -----------------

def _msg(text, user_id=764315256):
    m = MagicMock()
    m.text = text
    m.from_user.id = user_id
    m.answer = AsyncMock()
    return m


def _ff_mock(parser_enabled=True, scheduler_enabled=True, local_mode=False):
    ff = MagicMock()
    ff.parser_enabled = parser_enabled
    ff.scheduler_enabled = scheduler_enabled
    ff.local_mode = local_mode
    ff.set_flag = MagicMock(return_value=True)
    return ff


class TestParseStartStop:
    @pytest.mark.asyncio
    async def test_parse_start_admin(self):
        from bot.handlers import parse_control as pc
        ff = _ff_mock(parser_enabled=False, scheduler_enabled=True)
        msg = _msg("/parse_start")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", ff), \
             patch.object(pc, "get_schedule_times", return_value=("03:00", "10:00", 7)):
            await pc.cmd_parse_start(msg)
        ff.set_flag.assert_called_once_with("parser_enabled", True)
        assert msg.answer.called

    @pytest.mark.asyncio
    async def test_parse_start_non_admin(self):
        from bot.handlers import parse_control as pc
        ff = _ff_mock()
        msg = _msg("/parse_start", user_id=111)
        with patch.object(pc, "is_admin", return_value=False), \
             patch.object(pc, "feature_flags", ff):
            await pc.cmd_parse_start(msg)
        ff.set_flag.assert_not_called()
        assert "Нет доступа" in msg.answer.call_args.args[0]

    @pytest.mark.asyncio
    async def test_parse_stop_admin(self):
        from bot.handlers import parse_control as pc
        ff = _ff_mock(parser_enabled=True)
        msg = _msg("/parse_stop")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", ff):
            await pc.cmd_parse_stop(msg)
        ff.set_flag.assert_called_once_with("parser_enabled", False)

    @pytest.mark.asyncio
    async def test_parse_stop_non_admin(self):
        from bot.handlers import parse_control as pc
        ff = _ff_mock()
        msg = _msg("/parse_stop", user_id=111)
        with patch.object(pc, "is_admin", return_value=False), \
             patch.object(pc, "feature_flags", ff):
            await pc.cmd_parse_stop(msg)
        ff.set_flag.assert_not_called()
        assert "Нет доступа" in msg.answer.call_args.args[0]


class TestParseNow:
    @pytest.mark.asyncio
    async def test_starts_when_idle(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_now")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", _ff_mock(local_mode=False)), \
             patch("bot.parser_runner.is_parser_running", return_value=False), \
             patch("bot.parser_runner.run_parser_now", return_value=True) as mock_run:
            await pc.cmd_parse_now(msg)
        mock_run.assert_called_once_with(max_pages=5, production_mode=True)
        assert msg.answer.called

    @pytest.mark.asyncio
    async def test_rejects_when_already_running(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_now")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", _ff_mock(local_mode=False)), \
             patch("bot.parser_runner.is_parser_running", return_value=True), \
             patch("bot.parser_runner.run_parser_now", return_value=True) as mock_run:
            await pc.cmd_parse_now(msg)
        mock_run.assert_not_called()
        assert "уже запущен" in msg.answer.call_args.args[0]

    @pytest.mark.asyncio
    async def test_local_mode_blocked(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_now")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", _ff_mock(local_mode=True)), \
             patch("bot.parser_runner.run_parser_now") as mock_run:
            await pc.cmd_parse_now(msg)
        mock_run.assert_not_called()

    @pytest.mark.asyncio
    async def test_parse_now_non_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_now", user_id=111)
        with patch.object(pc, "is_admin", return_value=False), \
             patch("bot.parser_runner.run_parser_now") as mock_run:
            await pc.cmd_parse_now(msg)
        mock_run.assert_not_called()
        assert "Нет доступа" in msg.answer.call_args.args[0]


class TestParseStatus:
    @pytest.mark.asyncio
    async def test_status_text_contains_schedule(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_status")
        last = {"status": "ok", "started_at": "03:00:00", "finished_at": "03:42:10",
                "error": None, "max_pages": 5}
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "feature_flags", _ff_mock(parser_enabled=True, scheduler_enabled=True)), \
             patch.object(pc, "get_schedule_times", return_value=("03:00", "10:00", 7)), \
             patch("bot.parser_runner.is_parser_running", return_value=False), \
             patch("bot.parser_runner.get_last_parse_result", return_value=last):
            await pc.cmd_parse_status(msg)
        text = msg.answer.call_args.args[0]
        assert "03:00" in text and "10:00" in text and "Статус парсинга" in text

    @pytest.mark.asyncio
    async def test_status_non_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/parse_status", user_id=111)
        with patch.object(pc, "is_admin", return_value=False):
            await pc.cmd_parse_status(msg)
        assert "Нет доступа" in msg.answer.call_args.args[0]


class TestSetSendTime:
    @pytest.mark.asyncio
    async def test_valid_time(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/set_send_time 10:00")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "update_config") as mock_update, \
             patch.object(pc, "get_schedule_times", return_value=("03:00", "10:00", 7)):
            await pc.cmd_set_send_time(msg)
        mock_update.assert_called_once_with("send_time", "10:00")
        text = msg.answer.call_args.args[0]
        assert "03:00" in text  # показывает новый parse_time

    @pytest.mark.asyncio
    async def test_invalid_time(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/set_send_time 25:00")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_set_send_time(msg)
        mock_update.assert_not_called()
        assert "Неверный формат" in msg.answer.call_args.args[0]

    @pytest.mark.asyncio
    async def test_no_arg(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/set_send_time")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_set_send_time(msg)
        mock_update.assert_not_called()
        assert "HH:MM" in msg.answer.call_args.args[0]

    @pytest.mark.asyncio
    async def test_non_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/set_send_time 10:00", user_id=111)
        with patch.object(pc, "is_admin", return_value=False), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_set_send_time(msg)
        mock_update.assert_not_called()


class TestParserRunner:
    """Дым: bot/parser_runner.py — run_parser_now отклоняет повторный запуск."""

    @pytest.mark.asyncio
    async def test_rejects_double_run(self):
        import asyncio
        from bot import parser_runner as pr

        # имитируем "идущий" таск
        async def _long():
            await asyncio.sleep(10)
        pr._current_task = asyncio.create_task(_long())
        try:
            assert pr.is_parser_running() is True
            with patch("parser.main_v2.main_v2", new=AsyncMock()):
                started = pr.run_parser_now(max_pages=1)
            assert started is False  # повторный запуск отклонён
        finally:
            pr._current_task.cancel()
            try:
                await pr._current_task
            except (asyncio.CancelledError, Exception):
                pass
            pr._current_task = None
            pr._last_result.update(status="never", started_at=None, finished_at=None,
                                   error=None, max_pages=None)


class TestAlertsToggle:
    @pytest.mark.asyncio
    async def test_alerts_on_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/alerts_on")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_alerts_on(msg)
        mock_update.assert_called_once_with("subscriber_failure_alerts_enabled", True)

    @pytest.mark.asyncio
    async def test_alerts_off_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/alerts_off")
        with patch.object(pc, "is_admin", return_value=True), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_alerts_off(msg)
        mock_update.assert_called_once_with("subscriber_failure_alerts_enabled", False)

    @pytest.mark.asyncio
    async def test_alerts_on_non_admin(self):
        from bot.handlers import parse_control as pc
        msg = _msg("/alerts_on", user_id=111)
        with patch.object(pc, "is_admin", return_value=False), \
             patch.object(pc, "update_config") as mock_update:
            await pc.cmd_alerts_on(msg)
        mock_update.assert_not_called()
        assert "Нет доступа" in msg.answer.call_args.args[0]