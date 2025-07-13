#!/usr/bin/env python3
"""Тест подключения к Telegram API"""
import asyncio
import aiohttp
import logging
from core.config import CONFIG

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def test_telegram_connection():
    """Тестирует подключение к Telegram API"""
    token = CONFIG.get('telegram_bot_token')
    if not token:
        logger.error("❌ Токен не найден")
        return
    
    url = f"https://api.telegram.org/bot{token}/getMe"
    
    # Тест с разными таймаутами
    timeouts = [5, 10, 30, 60]
    
    for timeout in timeouts:
        try:
            logger.info(f"🧪 Тест с таймаутом {timeout}s...")
            
            async with aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=timeout)
            ) as session:
                async with session.get(url) as response:
                    if response.status == 200:
                        data = await response.json()
                        logger.info(f"✅ Успех! Бот: {data['result']['first_name']}")
                        return True
                    else:
                        logger.error(f"❌ HTTP {response.status}")
                        
        except asyncio.TimeoutError:
            logger.warning(f"⏰ Таймаут {timeout}s")
        except Exception as e:
            logger.error(f"❌ Ошибка: {e}")
    
    logger.error("❌ Все попытки неудачны")
    return False

if __name__ == "__main__":
    asyncio.run(test_telegram_connection())