"""
Расчёт времени парсинга и отправки лотов.

Логика (по требованию пользователя):
  send_time      — время ежедневной отправки лотов подписчикам/в группу
  parse_time     = send_time - parse_send_offset_hours  (парсинг стартует за N часов до отправки,
                   чтобы к моменту отправки свежие данные были готовы)
  Пример: send_time=10:00, offset=7  →  parse_time=03:00

Используется и планировщиком (parser/scheduler_v2.py), и командами управления
парсингом (bot/handlers/parse_control.py). Чтение конфига — свежее с диска
(load_config), чтобы изменения через /set_send_time подхватывались без рестарта.
"""
from __future__ import annotations

from core.config import load_config

DEFAULT_SEND_TIME = "10:00"
DEFAULT_PARSE_SEND_OFFSET_HOURS = 7


def compute_parse_time(send_time: str, offset_hours: int) -> str:
    """parse_time = send_time - offset_hours, с переходом через полночь.
    send_time в формате 'HH:MM'. Возвращает 'HH:MM'.
    """
    h, m = send_time.split(":")
    total_minutes = (int(h) * 60 + int(m) - int(offset_hours) * 60) % 1440
    return f"{total_minutes // 60:02d}:{total_minutes % 60:02d}"


def get_schedule_times() -> tuple:
    """Возвращает (parse_time, send_time, offset_hours) из свежего конфига с диска."""
    cfg = load_config()
    send_time = str(cfg.get("send_time") or DEFAULT_SEND_TIME)
    # запасная защита формата
    if ":" not in send_time:
        send_time = DEFAULT_SEND_TIME
    try:
        offset = int(cfg.get("parse_send_offset_hours", DEFAULT_PARSE_SEND_OFFSET_HOURS))
    except (TypeError, ValueError):
        offset = DEFAULT_PARSE_SEND_OFFSET_HOURS
    return compute_parse_time(send_time, offset), send_time, offset


def validate_time_str(value: str) -> bool:
    """True если строка вида 'HH:MM' с HH 00-23, MM 00-59."""
    try:
        h, m = value.split(":")
        h_i, m_i = int(h), int(m)
        return 0 <= h_i <= 23 and 0 <= m_i <= 59 and len(h) == 2 and len(m) == 2
    except Exception:
        return False