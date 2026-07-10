"""
E2E Test Configuration

Фикстуры для end-to-end тестирования через Telegram API.
"""

import os
import pytest
import asyncio
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

# Пробуем импортировать Telethon, если доступен
try:
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    TELETHON_AVAILABLE = True
except ImportError:
    TELETHON_AVAILABLE = False
    TelegramClient = None
    StringSession = None

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from core.config import CONFIG


def pytest_configure(config):
    """Регистрация маркеров"""
    config.addinivalue_line("markers", "e2e: End-to-end tests (require Telegram API)")
    config.addinivalue_line("markers", "slow: Slow tests")


@pytest.fixture(scope="function")
def event_loop():
    """Event loop для async тестов"""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="function")
def e2e_config():
    """Конфигурация для E2E тестов"""
    return {
        'api_id': CONFIG.get('telegram_api_id'),
        'api_hash': CONFIG.get('telegram_api_hash'),
        'bot_token': CONFIG.get('test_bot_token'),
        'bot_username': '@nedvizhka_analys_with_ai_bot',
        'admin_id': CONFIG.get('admin_user_ids', [764315256])[0] if CONFIG.get('admin_user_ids') else None,
    }


# Путь к файлу сессии
SESSION_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "bot_data",
    "telegram_e2e_session"
)

SESSION_STRING_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "bot_data",
    "telegram_session_string.txt"
)


@pytest.fixture(scope="function")
async def telegram_client(e2e_config) -> AsyncGenerator:
    """
    Telethon клиент для E2E тестов
    
    Использует сохранённую сессию из bot_data/telegram_e2e_session.session
    
    Если сессии нет - запустите: python scripts/save_telegram_session.py
    """
    if not TELETHON_AVAILABLE:
        pytest.skip("Telethon not installed. Run: pip install telethon")
    
    api_id = e2e_config['api_id']
    api_hash = e2e_config['api_hash']
    
    if not api_id or not api_hash:
        pytest.skip("Telegram API credentials not configured in config.yaml")
    
    # Приоритет: файловая сессия > string из файла > env variable
    client = None
    
    # 1. Пробуем файловую сессию (самый удобный вариант)
    if os.path.exists(SESSION_FILE + ".session"):
        client = TelegramClient(SESSION_FILE, api_id, api_hash)
    
    # 2. Пробуем string-сессию из файла
    elif os.path.exists(SESSION_STRING_FILE):
        with open(SESSION_STRING_FILE, 'r') as f:
            session_string = f.read().strip()
        client = TelegramClient(StringSession(session_string), api_id, api_hash)
    
    # 3. Пробуем env variable
    elif os.getenv('TELEGRAM_SESSION_STRING'):
        session_string = os.getenv('TELEGRAM_SESSION_STRING', '')
        client = TelegramClient(StringSession(session_string), api_id, api_hash)
    
    # 4. Нет сессии - нужно создать
    else:
        pytest.skip(
            "❌ Telegram session not found!\n"
            "   Запустите один раз: python scripts/save_telegram_session.py"
        )
    
    await client.start()
    await asyncio.sleep(2)
    
    yield client
    
    await client.disconnect()


@pytest.fixture
async def bot_chat(telegram_client, e2e_config):
    """Получить entity бота для отправки сообщений"""
    bot_username = e2e_config['bot_username']
    
    try:
        entity = await telegram_client.get_entity(bot_username)
        return entity
    except Exception as e:
        pytest.skip(f"Cannot get bot entity: {e}")


@pytest.fixture
async def bot_entity(telegram_client, e2e_config):
    """Алиас для bot_chat - получить entity бота"""
    bot_username = e2e_config['bot_username']
    
    try:
        entity = await telegram_client.get_entity(bot_username)
        return entity
    except Exception as e:
        pytest.skip(f"Cannot get bot entity: {e}")


@pytest.fixture
def mock_telegram_client():
    """
    Мок Telethon клиента для локального тестирования без реального API
    """
    client = AsyncMock()
    
    # Мок отправки сообщения
    async def mock_send_message(chat, text):
        response = MagicMock()
        response.text = f"Bot response to: {text}"
        response.out = False
        response.reply_markup = None
        return response
    
    # Мок получения сообщений
    async def mock_iter_messages(chat, limit=1):
        message = MagicMock()
        message.text = "Mock bot response"
        message.out = False
        message.reply_markup = MagicMock()
        message.reply_markup.rows = []
        yield message
    
    client.send_message = mock_send_message
    client.iter_messages = mock_iter_messages
    client.get_entity = AsyncMock(return_value=MagicMock())
    
    return client


# Helper functions for SPEC-03: CIAN reference verification

async def assert_offers_match_cian_reference(
    offers: list,
    reference_url: str,
    expected_min_offers: int = 0,
    radius_tolerance: float = 1.3,
) -> None:
    """
    Сверяет список офферов с эталонной CIAN URL (map или list/bbox).

    Использует parse_reference_url из SPEC-01 (scripts/lib/cian_reference.py).
    Координаты оффера берутся из поля lat/lon или пропускаются (no-coords — warn only).

    Args:
        offers: список dict с полями address, lat (optional), lon (optional)
        reference_url: эталонная CIAN URL
        expected_min_offers: минимально ожидаемое количество офферов
        radius_tolerance: множитель радиуса (default 1.3 = 30% допуск)
    """
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent.parent))

    from scripts.lib.cian_reference import parse_reference_url, _haversine_km

    target = parse_reference_url(reference_url)

    if expected_min_offers > 0:
        assert len(offers) >= expected_min_offers, (
            f"Expected ≥{expected_min_offers} offers, got {len(offers)}"
        )

    out_of_radius = []
    for o in offers:
        lat = o.get("lat") if isinstance(o, dict) else getattr(o, "lat", None)
        lon = o.get("lon") if isinstance(o, dict) else getattr(o, "lon", None)
        if lat is None or lon is None:
            continue
        dist = _haversine_km(target.center_lat, target.center_lon, float(lat), float(lon))
        if dist > target.radius_km * radius_tolerance:
            addr = o.get("address") if isinstance(o, dict) else getattr(o, "address", str(o))
            out_of_radius.append({"address": addr, "dist_km": round(dist, 2)})

    assert not out_of_radius, (
        f"{len(out_of_radius)} offers outside radius "
        f"{target.radius_km:.2f}×{radius_tolerance} km from reference center: "
        f"{out_of_radius[:3]}"
    )


async def send_and_wait(client, chat, text: str, timeout: float = 10.0):
    """
    Отправить сообщение боту и дождаться ответа
    
    Args:
        client: Telethon client
        chat: Bot entity
        text: Текст сообщения
        timeout: Таймаут ожидания ответа
        
    Returns:
        Message: Ответ бота или None
    """
    await client.send_message(chat, text)
    
    # Ждём ответ
    await asyncio.sleep(1)  # Даём боту время ответить
    
    async for message in client.iter_messages(chat, limit=1):
        if not message.out:  # Не наше исходящее сообщение
            return message
    
    return None


async def click_inline_button(client, message, button_text: str) -> bool:
    """
    Нажать inline кнопку в сообщении
    
    Args:
        client: Telethon client
        message: Сообщение с кнопками
        button_text: Текст кнопки (частичное совпадение)
        
    Returns:
        bool: Успешно ли нажата кнопка
    """
    if not message.reply_markup:
        return False
    
    for row in message.reply_markup.rows:
        for button in row.buttons:
            if button_text.lower() in button.text.lower():
                await message.click(data=button.data)
                return True
    
    return False


async def wait_for_response(client, chat, timeout: float = 5.0):
    """
    Дождаться следующего сообщения от бота
    
    Args:
        client: Telethon client
        chat: Bot entity
        timeout: Таймаут
        
    Returns:
        Message: Сообщение бота
    """
    await asyncio.sleep(timeout)
    
    async for message in client.iter_messages(chat, limit=1):
        if not message.out:
            return message
    
    return None
