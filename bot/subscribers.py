"""
Хранилище подписчиков бота (для рассылки уведомлений о работе парсинга).

Хранит список chat_id в bot_data/subscribers.json. Используется:
  - /subscribe, /unsubscribe (bot/telegram_bot.py) — добавление/удаление chat_id.
  - bot_service.broadcast_to_subscribers(text) — массовая рассылка (Stage 4:
    уведомление «парсинг не работает» / «восстановлен»).

Все функции устойчивы: ошибки чтения/записи логируются и не пробрасываются.
"""
import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

SUBSCRIBERS_FILE = Path("bot_data/subscribers.json")


def load_subscribers() -> list:
    """Возвращает список chat_id (int) подписчиков. При ошибке — пустой список."""
    try:
        if SUBSCRIBERS_FILE.exists():
            data = json.loads(SUBSCRIBERS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                ids = []
                for x in data:
                    try:
                        ids.append(int(x))
                    except (TypeError, ValueError):
                        continue
                return ids
    except Exception as e:
        logger.error(f"load_subscribers failed: {e}")
    return []


def save_subscribers(ids: list) -> None:
    """Сохраняет список chat_id (уникальные) на диск."""
    try:
        SUBSCRIBERS_FILE.parent.mkdir(parents=True, exist_ok=True)
        unique = sorted(set(int(i) for i in ids))
        SUBSCRIBERS_FILE.write_text(json.dumps(unique), encoding="utf-8")
    except Exception as e:
        logger.error(f"save_subscribers failed: {e}")


def add_subscriber(chat_id) -> bool:
    """Добавляет chat_id. True если добавлен, False если уже был."""
    cid = int(chat_id)
    ids = load_subscribers()
    if cid in ids:
        return False
    ids.append(cid)
    save_subscribers(ids)
    return True


def remove_subscriber(chat_id) -> bool:
    """Удаляет chat_id. True если удалён, False если не был подписан."""
    cid = int(chat_id)
    ids = load_subscribers()
    if cid not in ids:
        return False
    ids.remove(cid)
    save_subscribers(ids)
    return True