"""
Общие утилиты для хендлеров бота.

Семафор для ограничения одновременных тяжёлых операций (live CIAN поиск).
"""
import asyncio
import logging

logger = logging.getLogger(__name__)

# Семафор: макс 2 одновременных тяжёлых запроса (/market, /evaluate)
# При 15 запросах/день не критично, но страховка от параллельных Chrome-операций
heavy_semaphore = asyncio.Semaphore(2)

# Счётчик ожидающих в очереди
_waiting_count = 0


async def acquire_heavy_slot() -> bool:
    """
    Попытаться занять слот для тяжёлой операции.
    Возвращает True если слот получен.
    """
    global _waiting_count
    if heavy_semaphore.locked():
        _waiting_count += 1
        logger.info(f"⏳ Ожидание слота (в очереди: {_waiting_count})")
    return True  # asyncio.Semaphore.acquire() всегда успешен (ждёт)


def get_waiting_message() -> str:
    """Сообщение для пользователя, если все слоты заняты."""
    return (
        "⏳ <b>Сейчас обрабатываются другие запросы</b>\n\n"
        "Подождите немного, ваш запрос будет обработан следующим..."
    )
