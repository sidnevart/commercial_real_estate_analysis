"""
Общий запускатель парсера main_v2 в процессе бота.

Используется командой /parse_now (bot/handlers/parse_control.py) и кнопкой
"Запустить сейчас" в /admin (bot/handlers/admin.py), чтобы не дублировать логику.

main_v2 использует Selenium (блокирующие вызовы) — запуск через asyncio.create_task
повторяет уже принятый в проекте паттерн (раньше был в admin.handle_run_parser).
На 5 пользователей / ~15 запросов в день это допустимо.

Состояние (идёт ли парсинг, последний результат) хранится в модуле — нужно для
команды /parse_status.
"""
import asyncio
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

_current_task = None
_last_result = {
    "status": "never",          # never | running | ok | error
    "started_at": None,         # 'HH:MM:SS'
    "finished_at": None,        # 'HH:MM:SS'
    "error": None,              # str
    "max_pages": None,          # int
}


def is_parser_running() -> bool:
    """Идёт ли парсинг прямо сейчас."""
    global _current_task
    return _current_task is not None and not _current_task.done()


def get_last_parse_result() -> dict:
    """Копия последнего результата парсинга (для /parse_status)."""
    return dict(_last_result)


def run_parser_now(max_pages: int = 5, production_mode: bool = True) -> bool:
    """Запустить main_v2 в фоне. Возвращает True если запущен, False если уже идёт.

    Повторный запуск пока предыдущий не завершён — отклоняется (защита от двойного
    Selenium/Chrome и двойной записи в таблицу).
    """
    global _current_task
    if is_parser_running():
        logger.warning("Парсер уже запущен — повторный запуск отменён")
        return False
    try:
        from parser.main_v2 import main_v2
    except Exception as e:
        logger.error("Не удалось импортировать main_v2: %s", e)
        _last_result.update(status="error", finished_at=datetime.now().strftime("%H:%M:%S"),
                            error=f"import: {e}")
        return False

    async def _wrapped():
        _last_result.update(
            status="running",
            started_at=datetime.now().strftime("%H:%M:%S"),
            finished_at=None, error=None, max_pages=max_pages,
        )
        try:
            await main_v2(max_pages=max_pages, production_mode=production_mode)
            _last_result.update(status="ok", finished_at=datetime.now().strftime("%H:%M:%S"))
            logger.info("Фоновый парсинг завершён успешно (max_pages=%s)", max_pages)
        except Exception as e:
            logger.exception("Фоновый парсинг завершился с ошибкой")
            _last_result.update(status="error", finished_at=datetime.now().strftime("%H:%M:%S"),
                                error=str(e))
            try:
                from bot.bot_service import bot_service
                await bot_service.send_admin_alert(f"❌ Ошибка парсинга (/parse_now): {e}")
            except Exception:
                pass

    _current_task = asyncio.create_task(_wrapped())
    logger.info("Парсер запущен в фоне (max_pages=%s, production=%s)", max_pages, production_mode)
    return True