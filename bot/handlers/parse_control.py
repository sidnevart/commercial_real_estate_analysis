"""
Команды управления парсингом (админские).

  /parse_start    — включить плановый парсинг (parser_enabled=True)
  /parse_stop     — выключить плановый парсинг (parser_enabled=False)
  /parse_now      — запустить парсинг немедленно в фоне
  /parse_status   — статус: флаги, идёт ли парсинг, время парсинга/отправки, последний результат
  /set_send_time HH:MM — установить время отправки лотов (парсинг = send - parse_send_offset_hours)

Все команды только для админов (is_admin). Флаги и send_time пишутся в config.yaml
(core.config.update_config), планировщик подхватывает изменения без рестарта
(перечитывает конфиг каждый тик).
"""
import logging

from aiogram import Router, types, F
from aiogram.filters import Command

from core.config import update_config
from core.feature_flags import feature_flags
from core.schedule_utils import compute_parse_time, validate_time_str, get_schedule_times
from bot.handlers.admin import is_admin

logger = logging.getLogger(__name__)

parse_router = Router(name="parse_control")


def _no_access() -> str:
    return "⛔ Нет доступа. Управление парсингом доступно только администраторам."


@parse_router.message(Command("parse_start"))
async def cmd_parse_start(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    feature_flags.set_flag("parser_enabled", True)
    parse_time, send_time, offset = get_schedule_times()
    sched = "✅ включён" if feature_flags.scheduler_enabled else "⚠️ выключен (scheduler_enabled=False)"
    await message.answer(
        f"✅ Парсинг <b>включён</b>.\n\n"
        f"Плановый запуск: <b>{parse_time} МСК</b> ежедневно\n"
        f"Отправка лотов: <b>{send_time} МСК</b> (offset −{offset}ч)\n"
        f"Планировщик: {sched}\n\n"
        f"Запустить прямо сейчас: /parse_now"
    )


@parse_router.message(Command("parse_stop"))
async def cmd_parse_stop(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    feature_flags.set_flag("parser_enabled", False)
    await message.answer(
        "⏸️ Парсинг <b>выключен</b>.\n\n"
        "Плановые запуски будут пропускаться. Текущий запущенный прогон (если есть) "
        "не прерывается — он завершится сам. Включить обратно: /parse_start"
    )


@parse_router.message(Command("parse_now"))
async def cmd_parse_now(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    if feature_flags.local_mode:
        await message.answer("⚠️ В локальном режиме парсер недоступен.")
        return
    from bot.parser_runner import run_parser_now, is_parser_running
    if is_parser_running():
        await message.answer("⏳ Парсер уже запущен, дождитесь завершения. Статус: /parse_status")
        return
    started = run_parser_now(max_pages=5, production_mode=True)
    if started:
        await message.answer("🚀 Парсер запущен в фоне. Это может занять несколько минут.\nСтатус: /parse_status")
    else:
        await message.answer("⏳ Не удалось запустить (возможно, уже идёт). Статус: /parse_status")


@parse_router.message(Command("parse_status"))
async def cmd_parse_status(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    from bot.parser_runner import is_parser_running, get_last_parse_result
    parse_time, send_time, offset = get_schedule_times()
    running = is_parser_running()
    last = get_last_parse_result()

    status_emoji = {"never": "—", "running": "⏳ выполняется", "ok": "✅ успех", "error": "❌ ошибка"}
    last_line = f"{status_emoji.get(last.get('status'), last.get('status'))}"
    if last.get("started_at"):
        last_line += f" (старт {last['started_at']}"
        if last.get("finished_at"):
            last_line += f", финиш {last['finished_at']}"
        last_line += ")"
    if last.get("error"):
        last_line += f"\n   ⚠️ {last['error'][:200]}"

    await message.answer(
        "📊 <b>Статус парсинга</b>\n\n"
        f"• Парсер CIAN: {'✅ включён' if feature_flags.parser_enabled else '❌ выключен'}\n"
        f"• Планировщик: {'✅ включён' if feature_flags.scheduler_enabled else '❌ выключен'}\n"
        f"• Текущий прогон: {'⏳ идёт' if running else 'не активен'}\n\n"
        f"📅 <b>Расписание</b>\n"
        f"• Парсинг: <b>{parse_time} МСК</b> ежедневно\n"
        f"• Отправка лотов: <b>{send_time} МСК</b>\n"
        f"• Offset: −{offset}ч (parse = send − {offset}ч)\n\n"
        f"🔁 <b>Последний прогон</b>: {last_line}\n\n"
        f"Управление: /parse_start /parse_stop /parse_now /set_send_time"
    )


@parse_router.message(Command("set_send_time"))
async def cmd_set_send_time(message: types.Message):
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await message.answer(
            "Укажите время в формате HH:MM.\nПример: <code>/set_send_time 10:00</code>\n\n"
            "Парсинг начнётся в send − parse_send_offset_hours (по умолчанию 7ч)."
        )
        return
    value = parts[1].strip()
    if not validate_time_str(value):
        await message.answer("❌ Неверный формат. Используйте HH:MM, например <code>/set_send_time 10:00</code>")
        return
    update_config("send_time", value)
    # offset берём из текущего конфига
    _, send_time, offset = get_schedule_times()
    # после update_config send_time уже новый; пересчитаем parse_time
    parse_time = compute_parse_time(value, offset)
    await message.answer(
        f"✅ Время отправки установлено: <b>{value}</b>\n\n"
        f"Парсинг будет стартовать в <b>{parse_time} МСК</b> (send − {offset}ч).\n"
        f"Планировщик подхватит изменение в течение минуты (без рестарта)."
    )


@parse_router.message(Command("alerts_on"))
async def cmd_alerts_on(message: types.Message):
    """Включить рассылку подписчикам «парсинг не работает» (Stage 4).

    По умолчанию ВЫКЛЮЧЕНО — включать только после стабилизации парсинга.
    """
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    update_config("subscriber_failure_alerts_enabled", True)
    threshold = 2
    try:
        from core.config import load_config
        threshold = int(load_config().get("parse_failure_alert_threshold", 2))
    except Exception:
        pass
    await message.answer(
        f"✅ Рассылка «парсинг не работает» подписчикам <b>включена</b>.\n\n"
        f"Подписчики получат уведомление после {threshold} подряд провалов парсинга, "
        f"и сообщение «восстановлен» при восстановлении.\n"
        f"Подписаться: /subscribe. Выключить: /alerts_off"
    )


@parse_router.message(Command("alerts_off"))
async def cmd_alerts_off(message: types.Message):
    """Выключить рассылку подписчикам «парсинг не работает»."""
    if not is_admin(message.from_user.id):
        await message.answer(_no_access())
        return
    update_config("subscriber_failure_alerts_enabled", False)
    await message.answer("⏸️ Рассылка «парсинг не работает» подписчикам <b>выключена</b>.")