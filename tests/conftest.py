"""
Pytest фикстуры для тестирования бота коммерческой недвижимости.

Фикстуры:
    - mock_bot: Mock aiogram.Bot с основными методами
    - mock_message: Mock Message с chat, from_user, text
    - mock_callback_query: Mock CallbackQuery с data, message, answer
    - mock_fsm_context: Mock FSMContext с get_data/update_data/set_state
    - mock_config: Patch для CONFIG с тестовыми значениями
    - test_db: In-memory SQLite для deduplication_db
    - mock_geocoder: Mock геокодера с предопределёнными ответами
"""

import pytest
import asyncio
import os
import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, AsyncMock, patch
from typing import Dict, Any, Optional


# =====================================================
# AIOGRAM MOCKS
# =====================================================

@pytest.fixture
def mock_bot():
    """
    Mock для aiogram.Bot.
    
    Мокает методы:
        - send_message
        - edit_message_text
        - answer_callback_query
        - delete_message
        - get_me
    
    Пример использования:
        async def test_send(mock_bot):
            await mock_bot.send_message(chat_id=123, text="Hello")
            mock_bot.send_message.assert_called_once()
    """
    from aiogram import Bot
    
    bot = MagicMock(spec=Bot)
    bot.send_message = AsyncMock(return_value=MagicMock(message_id=1))
    bot.edit_message_text = AsyncMock(return_value=True)
    bot.answer_callback_query = AsyncMock(return_value=True)
    bot.delete_message = AsyncMock(return_value=True)
    bot.get_me = AsyncMock(return_value=MagicMock(
        id=8125050363,
        username="test_bot",
        first_name="Test Bot"
    ))
    
    return bot


@pytest.fixture
def mock_message(mock_bot):
    """
    Mock для aiogram.types.Message.
    
    Атрибуты:
        - chat.id: 764315256 (тестовый user id)
        - chat.type: "private"
        - from_user.id: 764315256
        - from_user.username: "test_user"
        - text: "/start"
        - message_id: 1
    
    Методы (AsyncMock):
        - answer(text, **kwargs)
        - reply(text, **kwargs)
        - edit_text(text, **kwargs)
        - delete()
    
    Пример использования:
        async def test_command(mock_message):
            mock_message.text = "/market"
            await handler(mock_message)
            mock_message.answer.assert_called_once()
    """
    from aiogram.types import Message, Chat, User
    
    message = MagicMock(spec=Message)
    
    # Chat
    message.chat = MagicMock(spec=Chat)
    message.chat.id = 764315256
    message.chat.type = "private"
    
    # User
    message.from_user = MagicMock(spec=User)
    message.from_user.id = 764315256
    message.from_user.username = "test_user"
    message.from_user.first_name = "Test"
    message.from_user.last_name = "User"
    message.from_user.language_code = "ru"
    
    # Message content
    message.text = "/start"
    message.message_id = 1
    message.date = MagicMock()
    
    # Methods
    message.answer = AsyncMock(return_value=MagicMock(message_id=2))
    message.reply = AsyncMock(return_value=MagicMock(message_id=3))
    message.edit_text = AsyncMock(return_value=True)
    message.delete = AsyncMock(return_value=True)
    
    # Bot reference
    message.bot = mock_bot
    
    return message


@pytest.fixture
def mock_callback_query(mock_message, mock_bot):
    """
    Mock для aiogram.types.CallbackQuery.
    
    Атрибуты:
        - id: "test_callback_id"
        - data: "market_seg_office"
        - message: mock_message
        - from_user: (same as message.from_user)
    
    Методы (AsyncMock):
        - answer(text=None, show_alert=False)
    
    Пример использования:
        async def test_callback(mock_callback_query):
            mock_callback_query.data = "market_address_confirm"
            await handler(mock_callback_query, state)
            mock_callback_query.answer.assert_called()
    """
    from aiogram.types import CallbackQuery
    
    callback = MagicMock(spec=CallbackQuery)
    callback.id = "test_callback_id"
    callback.data = "market_seg_office"
    callback.message = mock_message
    callback.from_user = mock_message.from_user
    callback.chat_instance = "test_chat_instance"
    
    # Methods
    callback.answer = AsyncMock(return_value=True)
    
    # Bot reference
    callback.bot = mock_bot
    
    return callback


@pytest.fixture
def mock_fsm_context():
    """
    Mock для aiogram.fsm.context.FSMContext.
    
    Поддерживает:
        - get_state() -> Optional[str]
        - set_state(state) -> None
        - get_data() -> dict
        - update_data(**kwargs) -> dict
        - set_data(data) -> None
        - clear() -> None
    
    Внутреннее состояние:
        - _state: текущее состояние FSM
        - _data: словарь с данными контекста
    
    Пример использования:
        async def test_fsm(mock_fsm_context):
            await mock_fsm_context.set_state(MarketAnalysisStates.waiting_for_address)
            await mock_fsm_context.update_data(address="Москва")
            
            data = await mock_fsm_context.get_data()
            assert data["address"] == "Москва"
    """
    from aiogram.fsm.context import FSMContext
    
    context = MagicMock(spec=FSMContext)
    
    # Internal state storage
    context._state = None
    context._data = {}
    
    # get_state
    async def get_state():
        return context._state
    context.get_state = AsyncMock(side_effect=get_state)
    
    # set_state
    async def set_state(state):
        context._state = state
    context.set_state = AsyncMock(side_effect=set_state)
    
    # get_data
    async def get_data():
        return context._data.copy()
    context.get_data = AsyncMock(side_effect=get_data)
    
    # update_data
    async def update_data(**kwargs):
        context._data.update(kwargs)
        return context._data.copy()
    context.update_data = AsyncMock(side_effect=update_data)
    
    # set_data
    async def set_data(data):
        context._data = data.copy()
    context.set_data = AsyncMock(side_effect=set_data)
    
    # clear
    async def clear():
        context._state = None
        context._data = {}
    context.clear = AsyncMock(side_effect=clear)
    
    return context


# =====================================================
# CONFIG MOCKS
# =====================================================

@pytest.fixture
def mock_config():
    """
    Фикстура для патчинга CONFIG.
    
    Возвращает словарь с тестовыми значениями конфигурации.
    Используйте как context manager с patch.
    
    Пример использования:
        def test_with_config(mock_config):
            with patch('core.config.CONFIG', mock_config):
                # Тестируемый код
                pass
    """
    import os
    return {
        'telegram_bot_token': os.getenv('TELEGRAM_BOT_TOKEN', 'test_token'),
        'test_bot_token': os.getenv('TEST_BOT_TOKEN', 'test_bot_token'),
        'telegram_group_id': -1002863220161,
        'admin_user_ids': [764315256],
        'area_search_radius': 2,
        'advantage_price_threshold': -30,
        'market_yield_threshold': 10,
        'market_deviation_threshold': -15,
        'min_capitalization_threshold': 500000,
        'bot_max_concurrent_requests': 5,
        'bot_rate_limit_delay': 0.1,
        'bot_request_timeout': 15,
        'gpt_analysis_enabled': False,  # Отключаем для тестов
    }


@pytest.fixture
def mock_feature_flags():
    """
    Фикстура для feature flags в тестовом режиме.
    
    Все флаги включены, но:
        - parser_enabled: False
        - scheduler_enabled: False
        - private_chat_mode: True
        - test_mode: True
    """
    return {
        'parser_enabled': False,
        'scheduler_enabled': False,
        'notifications_enabled': True,
        'gpt_analysis_enabled': False,
        'local_mode': True,
        'debug_mode': True,
        'market_analysis_enabled': True,
        'lot_evaluation_enabled': True,
        'admin_panel_enabled': True,
        'private_chat_mode': True,
        'test_mode': True,
    }


# =====================================================
# DATABASE FIXTURES
# =====================================================

@pytest.fixture
def test_db(tmp_path):
    """
    In-memory SQLite база данных для тестов.
    
    Создаёт временную базу в tmp_path.
    Автоматически очищается после теста.
    
    Возвращает:
        Path к файлу базы данных
    
    Пример использования:
        def test_db_operations(test_db):
            conn = sqlite3.connect(test_db)
            # ...
    """
    db_path = tmp_path / "test_dedup.db"
    
    # Создаём схему
    conn = sqlite3.connect(str(db_path))
    cursor = conn.cursor()
    
    # Таблица лотов
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS lots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uuid TEXT UNIQUE NOT NULL,
            name TEXT,
            address TEXT,
            area REAL,
            price REAL,
            auction_url TEXT,
            hash TEXT UNIQUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    # Таблица предложений CIAN
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS offers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cian_id TEXT UNIQUE,
            address TEXT,
            area REAL,
            price REAL,
            price_per_sqm REAL,
            deal_type TEXT,
            url TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    conn.commit()
    conn.close()
    
    return db_path


# =====================================================
# SERVICE MOCKS
# =====================================================

@pytest.fixture
def mock_geocoder():
    """
    Mock для геокодера.
    
    Возвращает предопределённые координаты для известных адресов.
    Для неизвестных адресов возвращает None.
    
    Известные адреса:
        - "Москва, Тверская улица, 1" -> (55.7558, 37.6173)
        - "Москва, Красная площадь" -> (55.7539, 37.6208)
    
    Пример использования:
        def test_geocoding(mock_geocoder):
            with patch('core.geocoder.geocode_address', mock_geocoder):
                result = geocode_address("Москва, Тверская улица, 1")
                assert result is not None
    """
    known_addresses = {
        "Москва, Тверская улица, 1": {
            "lat": 55.7558,
            "lon": 37.6173,
            "formatted_address": "Москва, ул. Тверская, д. 1",
            "district": "ЦАО",
        },
        "Москва, Красная площадь": {
            "lat": 55.7539,
            "lon": 37.6208,
            "formatted_address": "Москва, Красная площадь",
            "district": "ЦАО",
        },
        "Санкт-Петербург, Невский проспект, 1": {
            "lat": 59.9386,
            "lon": 30.3141,
            "formatted_address": "Санкт-Петербург, Невский проспект, д. 1",
            "district": "Центральный",
        },
    }
    
    async def geocode(address: str) -> Optional[Dict[str, Any]]:
        # Ищем частичное совпадение
        for known_addr, result in known_addresses.items():
            if known_addr.lower() in address.lower() or address.lower() in known_addr.lower():
                return result
        return None
    
    return AsyncMock(side_effect=geocode)


@pytest.fixture
def mock_market_analyzer():
    """
    Mock для MarketAnalyzer.
    
    Возвращает предопределённый результат анализа рынка.
    """
    from core.market_analyzer import MarketAnalysisResult, Segment, DealType
    
    result = MagicMock(spec=MarketAnalysisResult)
    result.segment = Segment.OFFICE
    result.deal_type = DealType.RENT
    result.avg_price_per_sqm = 15000.0
    result.min_price_per_sqm = 10000.0
    result.max_price_per_sqm = 25000.0
    result.offers_count = 10
    result.analogs = []
    
    async def analyze(*args, **kwargs):
        return result
    
    return AsyncMock(side_effect=analyze)


@pytest.fixture
def mock_lot_evaluator():
    """
    Mock для LotEvaluator.
    
    Возвращает предопределённый результат оценки лота.
    """
    from core.lot_evaluator import LotEvaluationResult, Verdict
    
    result = MagicMock(spec=LotEvaluationResult)
    result.verdict = Verdict.RECOMMENDED
    result.price_deviation = -15.5
    result.yield_rate = 12.0
    result.capitalization = 750000.0
    result.recommendations = ["Хорошая цена", "Выгодная локация"]
    
    async def evaluate(*args, **kwargs):
        return result
    
    return AsyncMock(side_effect=evaluate)


# =====================================================
# HELPER FIXTURES
# =====================================================

@pytest.fixture
def sample_lot():
    """
    Пример лота для тестов.
    """
    from core.models import Lot
    import uuid
    
    return Lot(
        id=1,
        uuid=str(uuid.uuid4()),
        name="Тестовый лот - офисное помещение",
        address="Москва, Тверская улица, 1",
        area=150.0,
        price=15000000.0,
        auction_url="https://torgi.gov.ru/lot/123",
        district="ЦАО",
        segment="office",
    )


@pytest.fixture
def sample_offer():
    """
    Пример предложения CIAN для тестов.
    """
    from core.models import Offer
    
    return Offer(
        cian_id="123456",
        address="Москва, ул. Тверская, 5",
        area=120.0,
        price=18000000.0,
        price_per_sqm=150000.0,
        deal_type="sale",
        url="https://cian.ru/sale/123456",
    )


# =====================================================
# ENVIRONMENT FIXTURES
# =====================================================

@pytest.fixture
def test_env():
    """
    Устанавливает тестовые переменные окружения.
    Автоматически очищает после теста.
    """
    original_env = os.environ.copy()
    
    os.environ['LOCAL_MODE'] = 'true'
    os.environ['PARSER_ENABLED'] = 'false'
    os.environ['SCHEDULER_ENABLED'] = 'false'
    os.environ['PRIVATE_CHAT_MODE'] = 'true'
    os.environ['TEST_MODE'] = 'true'
    
    yield
    
    # Restore original environment
    os.environ.clear()
    os.environ.update(original_env)


# =====================================================
# ASYNC HELPERS
# =====================================================

@pytest.fixture
def event_loop():
    """
    Создаёт event loop для async тестов.
    """
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()
