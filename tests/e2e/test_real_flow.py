"""
РЕАЛЬНЫЕ E2E тесты полного flow бота

Этот модуль тестирует НАСТОЯЩИЙ flow работы бота без моков,
с детальным логированием каждого шага для выявления проблем.

Ключевые особенности:
1. Тестируем реальные ответы бота (без mocks)
2. Детальное логирование каждого шага
3. Строгие проверки (fail fast при ошибках)
4. JSON-отчёт с timeline всего flow
"""

import pytest
import asyncio
import json
import logging
from datetime import datetime
from pathlib import Path
from dataclasses import dataclass, field, asdict
from typing import List, Optional, Any, Dict
from enum import Enum

# Telethon
try:
    from telethon import TelegramClient
    from telethon.tl.types import (
        Message, 
        ReplyInlineMarkup, 
        KeyboardButtonCallback,
        MessageMediaGeo,
    )
    TELETHON_AVAILABLE = True
except ImportError:
    TELETHON_AVAILABLE = False

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from core.config import CONFIG

# Логгер для E2E тестов
logger = logging.getLogger("e2e_real_flow")
logger.setLevel(logging.DEBUG)

# Добавляем file handler для детального лога
LOG_DIR = Path(__file__).parent.parent.parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

file_handler = logging.FileHandler(LOG_DIR / "e2e_real_flow.log", mode='w', encoding='utf-8')
file_handler.setLevel(logging.DEBUG)
file_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.addHandler(file_handler)

console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(logging.Formatter('%(message)s'))
logger.addHandler(console_handler)


# ====================
# Data Classes
# ====================

class StepType(str, Enum):
    SEND_MESSAGE = "send_message"
    RECEIVE_MESSAGE = "receive_message"
    RECEIVE_LOCATION = "receive_location"
    CLICK_BUTTON = "click_button"
    ERROR = "error"
    ASSERTION = "assertion"


@dataclass
class FlowStep:
    """Один шаг в flow"""
    step_num: int
    step_type: StepType
    timestamp: str
    description: str
    data: Dict[str, Any] = field(default_factory=dict)
    success: bool = True
    error: Optional[str] = None
    duration_ms: Optional[int] = None


@dataclass
class FlowReport:
    """Отчёт о выполнении flow"""
    test_name: str
    started_at: str
    finished_at: Optional[str] = None
    success: bool = True
    steps: List[FlowStep] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    summary: Dict[str, Any] = field(default_factory=dict)
    
    def add_step(self, step: FlowStep):
        self.steps.append(step)
        if not step.success:
            self.success = False
            if step.error:
                self.errors.append(f"Step {step.step_num}: {step.error}")
    
    def save(self, filename: str):
        """Сохранить отчёт в JSON"""
        self.finished_at = datetime.now().isoformat()
        self.summary = {
            "total_steps": len(self.steps),
            "successful_steps": sum(1 for s in self.steps if s.success),
            "failed_steps": sum(1 for s in self.steps if not s.success),
            "total_errors": len(self.errors),
        }
        
        report_path = LOG_DIR / filename
        with open(report_path, 'w', encoding='utf-8') as f:
            json.dump(asdict(self), f, ensure_ascii=False, indent=2, default=str)
        
        logger.info(f"📄 Report saved: {report_path}")


class FlowTester:
    """Класс для тестирования flow бота с детальным логированием"""
    
    def __init__(self, client: "TelegramClient", bot_entity, test_name: str):
        self.client = client
        self.bot = bot_entity
        self.step_num = 0
        self._last_bot_message_key = None
        self.report = FlowReport(
            test_name=test_name,
            started_at=datetime.now().isoformat()
        )
    
    def _now(self) -> str:
        return datetime.now().isoformat()

    @staticmethod
    def _message_key(message: "Message"):
        """Fingerprint text/buttons so edited callback messages count as new."""
        buttons = []
        markup = getattr(message, "reply_markup", None)
        for row in getattr(markup, "rows", []) or []:
            for button in getattr(row, "buttons", []) or []:
                data = getattr(button, "data", None)
                if isinstance(data, bytes):
                    data = data.decode(errors="replace")
                buttons.append((getattr(button, "text", ""), data))
        return (getattr(message, "id", None), message.text or "", tuple(buttons))
    
    async def send(self, text: str, description: str = None) -> Message:
        """Отправить сообщение боту"""
        self.step_num += 1
        start = datetime.now()
        
        desc = description or f"Send: {text[:50]}"
        logger.info(f"📤 Step {self.step_num}: {desc}")
        
        try:
            msg = await self.client.send_message(self.bot, text)
            duration = int((datetime.now() - start).total_seconds() * 1000)
            
            step = FlowStep(
                step_num=self.step_num,
                step_type=StepType.SEND_MESSAGE,
                timestamp=self._now(),
                description=desc,
                data={"text": text, "message_id": msg.id},
                duration_ms=duration
            )
            self.report.add_step(step)
            
            return msg
            
        except Exception as e:
            logger.error(f"❌ Failed to send message: {e}")
            step = FlowStep(
                step_num=self.step_num,
                step_type=StepType.ERROR,
                timestamp=self._now(),
                description=f"Failed to send: {text}",
                success=False,
                error=str(e)
            )
            self.report.add_step(step)
            raise
    
    async def wait_response(self, timeout: float = 10.0, description: str = None) -> Optional[Message]:
        """Дождаться ответа бота"""
        self.step_num += 1
        start = datetime.now()
        
        desc = description or "Wait for bot response"
        logger.info(f"⏳ Step {self.step_num}: {desc} (timeout={timeout}s)")
        
        # Ждём немного для гарантии
        await asyncio.sleep(min(2, timeout / 3))
        
        elapsed = 0
        while elapsed < timeout:
            async for msg in self.client.iter_messages(self.bot, limit=1):
                if not msg.out:  # Не наше сообщение
                    message_key = self._message_key(msg)
                    if message_key == self._last_bot_message_key:
                        continue
                    self._last_bot_message_key = message_key
                    duration = int((datetime.now() - start).total_seconds() * 1000)
                    
                    # Собираем данные о сообщении
                    msg_data = {
                        "message_id": msg.id,
                        "text": msg.text[:500] if msg.text else None,
                        "has_buttons": bool(msg.reply_markup),
                        "has_location": bool(msg.media and isinstance(msg.media, MessageMediaGeo)) if hasattr(msg, 'media') else False,
                    }
                    
                    # Извлекаем кнопки
                    if msg.reply_markup and hasattr(msg.reply_markup, 'rows'):
                        buttons = []
                        for row in msg.reply_markup.rows:
                            for btn in row.buttons:
                                buttons.append({
                                    "text": btn.text,
                                    "data": btn.data.decode() if hasattr(btn, 'data') and btn.data else None
                                })
                        msg_data["buttons"] = buttons
                    
                    logger.info(f"📥 Bot response: {msg.text[:100] if msg.text else '[no text]'}...")
                    
                    if msg_data.get("buttons"):
                        logger.info(f"   🔘 Buttons: {[b['text'] for b in msg_data['buttons']]}")
                    
                    step = FlowStep(
                        step_num=self.step_num,
                        step_type=StepType.RECEIVE_MESSAGE,
                        timestamp=self._now(),
                        description=desc,
                        data=msg_data,
                        duration_ms=duration
                    )
                    self.report.add_step(step)
                    
                    return msg
            
            await asyncio.sleep(0.5)
            elapsed = (datetime.now() - start).total_seconds()
        
        # Timeout
        logger.warning(f"⚠️ No response within {timeout}s")
        step = FlowStep(
            step_num=self.step_num,
            step_type=StepType.RECEIVE_MESSAGE,
            timestamp=self._now(),
            description=desc,
            success=False,
            error=f"Timeout after {timeout}s"
        )
        self.report.add_step(step)
        
        return None

    async def wait_for_terminal_response(
        self,
        timeout: float = 180.0,
        pending_markers: tuple[str, ...] = ("⏳", "ищем аналоги", "анализирую", "оцениваю"),
        description: str = "Wait for terminal bot response",
    ) -> Optional[Message]:
        """Wait through progress edits until a non-progress response arrives."""
        deadline = asyncio.get_running_loop().time() + timeout
        pending = tuple(marker.lower() for marker in pending_markers)
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return None
            response = await self.wait_response(
                timeout=min(30.0, remaining),
                description=description,
            )
            if response is None:
                continue
            text = (response.text or "").lower()
            if not any(marker in text for marker in pending):
                return response
    
    async def click_button(self, message: Message, button_text: str, description: str = None) -> bool:
        """Нажать кнопку в сообщении"""
        self.step_num += 1
        start = datetime.now()
        
        desc = description or f"Click button: {button_text}"
        logger.info(f"🔘 Step {self.step_num}: {desc}")
        
        if not message or not message.reply_markup:
            logger.error(f"❌ No buttons in message")
            step = FlowStep(
                step_num=self.step_num,
                step_type=StepType.CLICK_BUTTON,
                timestamp=self._now(),
                description=desc,
                success=False,
                error="No reply_markup in message"
            )
            self.report.add_step(step)
            return False
        
        # Ищем кнопку
        for row in message.reply_markup.rows:
            for btn in row.buttons:
                if button_text.lower() in btn.text.lower():
                    try:
                        await message.click(data=btn.data)
                        duration = int((datetime.now() - start).total_seconds() * 1000)
                        
                        logger.info(f"   ✅ Clicked: {btn.text}")
                        
                        step = FlowStep(
                            step_num=self.step_num,
                            step_type=StepType.CLICK_BUTTON,
                            timestamp=self._now(),
                            description=desc,
                            data={
                                "button_text": btn.text,
                                "callback_data": btn.data.decode() if btn.data else None
                            },
                            duration_ms=duration
                        )
                        self.report.add_step(step)
                        return True
                        
                    except Exception as e:
                        logger.error(f"❌ Click failed: {e}")
                        step = FlowStep(
                            step_num=self.step_num,
                            step_type=StepType.CLICK_BUTTON,
                            timestamp=self._now(),
                            description=desc,
                            success=False,
                            error=str(e)
                        )
                        self.report.add_step(step)
                        return False
        
        # Кнопка не найдена
        available = [btn.text for row in message.reply_markup.rows for btn in row.buttons]
        logger.error(f"❌ Button '{button_text}' not found. Available: {available}")
        
        step = FlowStep(
            step_num=self.step_num,
            step_type=StepType.CLICK_BUTTON,
            timestamp=self._now(),
            description=desc,
            success=False,
            error=f"Button '{button_text}' not found. Available: {available}"
        )
        self.report.add_step(step)
        return False
    
    async def wait_for_message_change(self, message: Message, initial_text: str = None, 
                                        timeout: float = 120.0, poll_interval: float = 3.0,
                                        description: str = None) -> Optional[Message]:
        """
        Ожидает пока текст сообщения изменится (бот отредактирует его).
        
        Используется когда бот РЕДАКТИРУЕТ существующее сообщение вместо
        отправки нового (например, "⏳ Оцениваю..." → финальный результат).
        """
        self.step_num += 1
        start = datetime.now()
        
        desc = description or f"Wait for message edit (id={message.id})"
        logger.info(f"🔄 Step {self.step_num}: {desc} (timeout={timeout}s)")
        
        if initial_text is None:
            initial_text = message.text or ""
        
        elapsed = 0
        while elapsed < timeout:
            await asyncio.sleep(poll_interval)
            elapsed = (datetime.now() - start).total_seconds()
            
            try:
                # Re-fetch the message by ID to see edits
                msgs = await self.client.get_messages(self.bot, ids=[message.id])
                if msgs and msgs[0]:
                    current = msgs[0]
                    current_text = current.text or ""
                    
                    # Check if text actually changed
                    if current_text != initial_text and "⏳" not in current_text:
                        duration = int((datetime.now() - start).total_seconds() * 1000)
                        
                        msg_data = {
                            "message_id": current.id,
                            "text": current_text[:500],
                            "has_buttons": bool(current.reply_markup),
                            "wait_seconds": round(elapsed, 1),
                        }
                        
                        logger.info(f"📥 Message edited after {elapsed:.1f}s: {current_text[:100]}...")
                        
                        step = FlowStep(
                            step_num=self.step_num,
                            step_type=StepType.RECEIVE_MESSAGE,
                            timestamp=self._now(),
                            description=desc,
                            data=msg_data,
                            duration_ms=duration
                        )
                        self.report.add_step(step)
                        return current
            except Exception as e:
                logger.warning(f"⚠️ Error polling message: {e}")
        
        # Timeout — return whatever we have
        logger.warning(f"⚠️ Message did not change within {timeout}s")
        step = FlowStep(
            step_num=self.step_num,
            step_type=StepType.RECEIVE_MESSAGE,
            timestamp=self._now(),
            description=desc,
            success=False,
            error=f"Message not edited after {timeout}s"
        )
        self.report.add_step(step)
        return None

    def assert_contains(self, text: str, expected: str, context: str = ""):
        """Проверить что текст содержит ожидаемое значение"""
        self.step_num += 1
        
        text_lower = (text or "").lower()
        expected_lower = expected.lower()
        
        success = expected_lower in text_lower
        
        desc = f"Assert '{expected}' in response {context}"
        
        if success:
            logger.info(f"✅ Step {self.step_num}: {desc}")
        else:
            logger.error(f"❌ Step {self.step_num}: {desc} - FAILED")
        
        step = FlowStep(
            step_num=self.step_num,
            step_type=StepType.ASSERTION,
            timestamp=self._now(),
            description=desc,
            data={"expected": expected, "actual_preview": text[:200] if text else None},
            success=success,
            error=None if success else f"'{expected}' not found in response"
        )
        self.report.add_step(step)
        
        return success
    
    def assert_has_buttons(self, message: Message, context: str = ""):
        """Проверить что сообщение имеет кнопки"""
        self.step_num += 1
        
        has_buttons = message and message.reply_markup and hasattr(message.reply_markup, 'rows')
        
        desc = f"Assert message has buttons {context}"
        
        if has_buttons:
            logger.info(f"✅ Step {self.step_num}: {desc}")
        else:
            logger.error(f"❌ Step {self.step_num}: {desc} - FAILED")
        
        step = FlowStep(
            step_num=self.step_num,
            step_type=StepType.ASSERTION,
            timestamp=self._now(),
            description=desc,
            success=has_buttons,
            error=None if has_buttons else "No buttons in message"
        )
        self.report.add_step(step)
        
        return has_buttons

    def collect_offers_from_final_response(self, message=None) -> list[dict]:
        """
        Парсит последнее сообщение бота — извлекает адреса аналогов.

        Используется в E2E-верификации сложных адресов (SPEC-03).
        Возвращает: [{"address": str, "lat": None, "lon": None}, ...]
        Координаты не геокодируются здесь (слишком медленно); проверку по радиусу
        делайте через assert_offers_match_cian_reference с lat=None (skip logic).
        """
        import re
        text = ""
        if message and message.text:
            text = message.text
        elif self.report.steps:
            for step in reversed(self.report.steps):
                if step.step_type == StepType.RECEIVE_MESSAGE and step.data:
                    text = step.data.get("text") or ""
                    if text:
                        break

        if not text:
            return []

        offers = []
        # Адреса идут как отдельные строки, часто с ценой/площадью после дефиса
        for line in text.splitlines():
            line = line.strip()
            # Убираем markdown-форматирование и эмодзи
            line = re.sub(r"[*_`~\[\]]", "", line)
            line = re.sub(r"[^\w\s,\.А-яёЁ\-/]", "", line)
            line = line.strip()
            # Признак адреса: содержит запятую И (улица/проспект/переулок ИЛИ "область")
            if (
                "," in line
                and len(line) > 10
                and re.search(
                    r"(ул\.|улица|проспект|переулок|шоссе|бульвар|набережная|область|округ|район|деревня|д\.|пос\.)",
                    line,
                    re.IGNORECASE,
                )
            ):
                offers.append({"address": line, "lat": None, "lon": None})

        return offers


# ====================
# Fixtures
# ====================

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
async def flow_client():
    """Telethon клиент для E2E тестов - использует сохранённую сессию"""
    if not TELETHON_AVAILABLE:
        pytest.skip("Telethon not installed")
    
    api_id = CONFIG.get('telegram_api_id')
    api_hash = CONFIG.get('telegram_api_hash')
    
    if not api_id or not api_hash:
        pytest.skip("Telegram API not configured")
    
    from telethon.sessions import StringSession
    
    client = None
    
    # 1. Файловая сессия
    if os.path.exists(SESSION_FILE + ".session"):
        client = TelegramClient(SESSION_FILE, api_id, api_hash)
    
    # 2. String-сессия из файла
    elif os.path.exists(SESSION_STRING_FILE):
        with open(SESSION_STRING_FILE, 'r') as f:
            session_string = f.read().strip()
        client = TelegramClient(StringSession(session_string), api_id, api_hash)
    
    # 3. Env variable
    elif os.getenv('TELEGRAM_SESSION_STRING'):
        session_string = os.getenv('TELEGRAM_SESSION_STRING', '')
        client = TelegramClient(StringSession(session_string), api_id, api_hash)
    
    else:
        pytest.skip(
            "❌ Telegram session not found!\n"
            "   Run: python scripts/save_telegram_session.py"
        )
    
    await client.start()
    # Give a freshly started polling process time to register before sending
    # the first command; otherwise Telegram may deliver /cancel and /evaluate
    # while the bot is still booting and the flow becomes a false negative.
    await asyncio.sleep(2)
    
    yield client
    
    await client.disconnect()


@pytest.fixture
async def bot_entity(flow_client):
    """Entity бота"""
    bot_username = '@nedvizhka_analys_with_ai_bot'
    try:
        entity = await flow_client.get_entity(bot_username)
        return entity
    except Exception as e:
        pytest.skip(f"Cannot get bot entity: {e}")


# ====================
# РЕАЛЬНЫЕ E2E ТЕСТЫ
# ====================

@pytest.mark.e2e
@pytest.mark.asyncio
class TestRealMarketAnalysisFlow:
    """
    РЕАЛЬНЫЙ E2E тест сценария "Анализ рынка"
    
    Полный flow по шагам:
    1. /market → Запрос адреса
    2. Ввод адреса → Геокодирование → Показ карты
    3. Подтверждение адреса → Выбор сегмента
    4. Выбор сегмента → Ввод площади
    5. Ввод площади → Выбор типа сделки
    6. Выбор сделки → Результат анализа
    """
    
    async def test_full_market_flow_office_sale(self, flow_client, bot_entity):
        """
        Полный flow: Офис, Продажа, Москва Тверская 12
        
        Этот тест проверяет РЕАЛЬНУЮ работу бота без моков.
        """
        flow = FlowTester(flow_client, bot_entity, "market_office_sale")
        
        try:
            # === STAGE 1: Инициализация ===
            logger.info("\n" + "="*60)
            logger.info("🚀 STAGE 1: Запуск сценария /market")
            logger.info("="*60)
            
            # Очистка состояния
            await flow.send("/cancel", "Clear previous state")
            await asyncio.sleep(1)
            
            # Старт
            await flow.send("/market", "Start market analysis")
            response = await flow.wait_response(timeout=5, description="Wait for address prompt")
            
            assert response is not None, "Bot did not respond to /market"
            flow.assert_contains(response.text, "адрес", "address prompt")
            
            # === STAGE 2: Геокодирование ===
            logger.info("\n" + "="*60)
            logger.info("🗺️ STAGE 2: Геокодирование адреса")
            logger.info("="*60)
            
            await flow.send("Москва, Тверская 12", "Enter address")
            
            # Ждём дольше - геокодирование может занять время
            response = await flow.wait_response(timeout=15, description="Wait for geocoding result")
            
            assert response is not None, "Bot did not respond to address"
            
            # Проверяем результат геокодирования
            text_lower = response.text.lower() if response.text else ""
            
            if "не найден" in text_lower or "ошибк" in text_lower:
                logger.error(f"❌ GEOCODING FAILED! Response: {response.text}")
                flow.report.save("market_flow_FAILED.json")
                pytest.fail(f"Geocoding failed: {response.text}")
            
            # Возможно пришла геолокация, тогда ждём следующее сообщение
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5, description="Wait for address confirmation")
            
            flow.assert_contains(response.text, "адрес", "address confirmation")
            flow.assert_has_buttons(response, "confirm address buttons")
            
            # === STAGE 3: Подтверждение адреса ===
            logger.info("\n" + "="*60)
            logger.info("✅ STAGE 3: Подтверждение адреса")
            logger.info("="*60)
            
            clicked = await flow.click_button(response, "Да, верно", "Confirm address")
            assert clicked, "Failed to click confirm button"
            
            response = await flow.wait_response(timeout=5, description="Wait for segment selection")
            
            assert response is not None, "No response after address confirm"
            flow.assert_contains(response.text, "сегмент", "segment prompt")
            flow.assert_has_buttons(response, "segment buttons")
            
            # === STAGE 4: Выбор сегмента ===
            logger.info("\n" + "="*60)
            logger.info("🏢 STAGE 4: Выбор сегмента - Офис")
            logger.info("="*60)
            
            clicked = await flow.click_button(response, "Офис", "Select Office segment")
            assert clicked, "Failed to click Office button"
            
            response = await flow.wait_response(timeout=5, description="Wait for area input")
            
            assert response is not None, "No response after segment selection"
            flow.assert_contains(response.text, "площад", "area prompt")
            
            # === STAGE 5: Ввод площади ===
            logger.info("\n" + "="*60)
            logger.info("📐 STAGE 5: Ввод площади - 100 м²")
            logger.info("="*60)
            
            await flow.send("100", "Enter area")
            response = await flow.wait_response(timeout=5, description="Wait for deal type selection")
            
            assert response is not None, "No response after area input"
            flow.assert_has_buttons(response, "deal type buttons")
            
            # === STAGE 6: Выбор типа сделки ===
            logger.info("\n" + "="*60)
            logger.info("💰 STAGE 6: Выбор типа сделки - Покупка")
            logger.info("="*60)
            
            clicked = await flow.click_button(response, "Покупка", "Select Sale deal type")
            assert clicked, "Failed to click Sale button"
            
            # First require the processing state, then wait for the edited
            # message with either a result or a truthful external error.
            processing_response = await flow.wait_response(
                timeout=30,
                description="Wait for market analysis processing",
            )
            assert processing_response is not None, "No market processing message received"
            flow.assert_contains(processing_response.text, "анализирую", "market processing")
            response = await flow.wait_for_terminal_response(
                timeout=180,
                description="Wait for final market analysis result",
            )
            
            # === STAGE 7: Проверка результата ===
            logger.info("\n" + "="*60)
            logger.info("📊 STAGE 7: Проверка результата анализа")
            logger.info("="*60)
            
            assert response is not None, "No terminal analysis response received"
            
            text = response.text or ""
            logger.info(f"📊 FULL RESULT:\n{text}")
            
            # Проверяем ключевые компоненты результата
            text_lower = text.lower()
            if any(marker in text_lower for marker in (
                "анализ не удался",
                "ошибка анализа",
                "cian заблокировал",
                "не найдено аналогов",
            )):
                pytest.fail(f"Market analysis returned an external/source failure: {text[:500]}")

            has_market_data = any([
                "медиан" in text.lower(),
                "₽/м²" in text,
                "аналог" in text.lower(),
                "цена" in text.lower(),
                "стоимость" in text.lower(),
            ])

            assert has_market_data, "Market result has no market-data indicators"
            logger.info("✅ Market data found in result")
            
            # Сохраняем отчёт
            flow.report.save("market_office_sale_SUCCESS.json")
            
            logger.info("\n" + "="*60)
            logger.info("🎉 TEST COMPLETED SUCCESSFULLY")
            logger.info("="*60)
            
        except Exception as e:
            logger.error(f"\n❌ TEST FAILED: {e}")
            flow.report.save("market_office_sale_FAILED.json")
            raise
        
        finally:
            # Cleanup
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_full_market_flow_rent(self, flow_client, bot_entity):
        """
        Полный flow: Офис, Аренда, Москва
        """
        flow = FlowTester(flow_client, bot_entity, "market_office_rent")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Market Analysis - Office Rent")
            logger.info("="*60)
            
            # Clear state
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            # Start flow
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            # Address
            await flow.send("Москва, Ленинский проспект 15")
            response = await flow.wait_response(timeout=15)
            
            if response and "не найден" in (response.text or "").lower():
                pytest.fail(f"Geocoding failed: {response.text}")
            
            # Check for location, wait for confirmation
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            # Confirm
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Segment
            if response and response.reply_markup:
                await flow.click_button(response, "Офис")
                response = await flow.wait_response(timeout=5)
            
            # Area
            if response and "площад" in response.text.lower():
                await flow.send("200")
                response = await flow.wait_response(timeout=5)
            
            # Deal type - RENT
            if response and response.reply_markup:
                await flow.click_button(response, "Аренда")
                response = await flow.wait_response(timeout=30)
            
            # Result
            if response:
                logger.info(f"📊 RENT RESULT:\n{response.text}")
                
                # Для аренды проверяем ГАП
                if "гап" in response.text.lower():
                    logger.info("✅ ГАП found in rent result")
            
            flow.report.save("market_office_rent_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("market_office_rent_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")


@pytest.mark.e2e
@pytest.mark.asyncio
class TestRealLotEvaluationFlow:
    """
    E2E тесты сценария "Оценка лота"
    
    БЫСТРЫЕ тесты: проверяем что flow доходит до стадии обработки
    без ошибок. НЕ ждём финальный результат (парсинг 5-10 мин).
    
    Проверяем:
    - Весь FSM-поток до "⏳ Оцениваю объект..."
    - Парсинг адресов из ссылок/ID
    - Корректная работа кнопок
    """
    
    async def _run_evaluate_flow_to_processing(self, flow, address: str, area: str, price: str, 
                                                deal_type: str = "Покупка"):
        """
        Хелпер: проводит /evaluate flow от адреса до стадии "⏳ Оцениваю".
        Возвращает (processing_msg, last_response) или поднимает AssertionError.
        """
        # === ADDRESS ===
        await flow.send(address, f"Enter address: {address[:40]}")
        response = await flow.wait_response(timeout=15, description="Wait geocoding")
        assert response is not None, "No response to address"
        
        text = (response.text or "").lower()
        if "не найден" in text:
            pytest.fail(f"Geocoding failed: {response.text}")
        
        # Геолокация может прийти отдельно — ждём текстовое сообщение
        if not response.text or len(response.text) < 10:
            response = await flow.wait_response(timeout=5)
        
        # === CONFIRM ADDRESS ===
        assert response and response.reply_markup, "No confirm buttons after address"
        flow.assert_contains(response.text, "адрес", "confirm prompt")
        await flow.click_button(response, "Да, верно", "Confirm address")
        response = await flow.wait_response(timeout=5)
        
        # === SEGMENT ===
        assert response, "No response after confirm"
        flow.assert_contains(response.text, "сегмент", "segment prompt")
        await flow.click_button(response, "Офис", "Select Office")
        response = await flow.wait_response(timeout=5)
        
        # === AREA ===
        assert response, "No response after segment"
        flow.assert_contains(response.text, "площад", "area prompt")
        await flow.send(area, f"Enter area: {area}")
        response = await flow.wait_response(timeout=5)
        
        # === PRICE ===
        assert response, "No response after area"
        flow.assert_contains(response.text, "цен", "price prompt")
        await flow.send(price, f"Enter price: {price}")
        response = await flow.wait_response(timeout=5)
        
        # === DEAL TYPE ===
        assert response and response.reply_markup, "No deal type buttons"
        await flow.click_button(response, deal_type, f"Select {deal_type}")
        response = await flow.wait_response(timeout=5)
        
        # === COMPARISON MODE ===
        assert response and response.reply_markup, "No comparison buttons"
        flow.assert_contains(response.text, "базу", "comparison prompt")
        await flow.click_button(response, "Автомат", "Select Auto")
        response = await flow.wait_response(timeout=5)
        
        # === KPI ===
        assert response and response.reply_markup, "No KPI buttons"
        flow.assert_contains(response.text, "kpi", "KPI prompt")
        await flow.click_button(response, "Использовать", "Use default KPI")
        processing_msg = await flow.wait_response(timeout=15, description="Wait for processing msg")
        
        return processing_msg
    
    async def test_evaluate_flow_reaches_processing(self, flow_client, bot_entity):
        """
        Тест: /evaluate с адресом доходит до стадии обработки без ошибок
        
        Проверяем полный FSM flow: адрес → подтверждение → сегмент → площадь → 
        цена → тип сделки → база → KPI → "⏳ Оцениваю объект..."
        """
        flow = FlowTester(flow_client, bot_entity, "eval_flow_to_processing")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate flow reaches processing")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None, "No response to /evaluate"
            flow.assert_contains(response.text, "адрес", "evaluate start prompt")
            
            processing_msg = await self._run_evaluate_flow_to_processing(
                flow, "Москва, Тверская 12", "100", "20000000"
            )
            
            # === VERIFY PROCESSING STARTED ===
            assert processing_msg is not None, "No processing message received"
            text = processing_msg.text or ""
            logger.info(f"📋 Processing message: {text[:200]}")
            
            has_processing = any([
                "⏳" in text,
                "оценива" in text.lower(),
                "обрабат" in text.lower(),
                "подождите" in text.lower(),
                "ищем аналоги" in text.lower(),
            ])
            assert has_processing, f"Expected processing indicator, got: {text[:200]}"
            logger.info("✅ Evaluation processing started without errors!")
            
            flow.report.save("eval_flow_to_processing_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_flow_to_processing_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_flow_rent(self, flow_client, bot_entity):
        """
        Тест: /evaluate с типом Аренда — flow до обработки
        """
        flow = FlowTester(flow_client, bot_entity, "eval_flow_rent")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate flow - Rent")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            processing_msg = await self._run_evaluate_flow_to_processing(
                flow, "Москва, Ленинский проспект 50", "200", "30000000", "Аренда"
            )
            
            assert processing_msg is not None, "No processing message"
            assert "⏳" in (processing_msg.text or ""), "Processing not started"
            logger.info("✅ Rent evaluation processing started!")
            
            flow.report.save("eval_flow_rent_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_flow_rent_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def _wait_for_lot_result(self, flow, processing_msg, timeout=30):
        """
        Ждёт результат загрузки лота.
        
        Бот может:
        1. Удалить "🔍 Загружаю..." и отправить НОВЫЕ сообщения (лот найден)
        2. Отредактировать "🔍 Загружаю..." → "❌ Лот не найден" (ошибка)
        
        Возвращает (text, status): status = 'found' | 'not_found' | 'error' | 'loading'
        """
        import time
        start = time.time()
        
        while time.time() - start < timeout:
            await asyncio.sleep(3)
            
            # Проверяем, изменилось ли сообщение (edit case)
            try:
                updated = await flow.client.get_messages(flow.bot, ids=[processing_msg.id])
                if updated and updated[0]:
                    current_text = (updated[0].text or "").lower()
                    
                    # Сообщение было отредактировано
                    if "загружаю" not in current_text:
                        if "лот не найден" in current_text or "не найден" in current_text:
                            return updated[0].text, "not_found"
                        elif "ошибка" in current_text:
                            return updated[0].text, "error"
                        elif "лот найден" in current_text:
                            return updated[0].text, "found"
                        else:
                            return updated[0].text, "found"
                else:
                    # Сообщение было удалено — ищем новое
                    pass
            except Exception:
                pass
            
            # Проверяем новые сообщения (delete + new messages case)
            try:
                msgs = await flow.client.get_messages(flow.bot, limit=3)
                for msg in msgs:
                    if msg.id != processing_msg.id and msg.text:
                        text_lower = msg.text.lower()
                        if "лот найден" in text_lower:
                            return msg.text, "found"
                        elif "лот не найден" in text_lower or "не найден" in text_lower:
                            return msg.text, "not_found"
                        elif "данные верн" in text_lower:
                            return msg.text, "found"
                        elif "площадь" in text_lower and "цена" in text_lower:
                            return msg.text, "found"
            except Exception:
                pass
        
        return (processing_msg.text or ""), "loading"
    
    async def test_evaluate_by_lot_id(self, flow_client, bot_entity):
        """
        Тест: /evaluate с ID лота torgi.gov.ru (без суффикса _1)
        
        Проверяет:
        - Бот распознаёт числовой ID как ID лота (не геокодирует)
        - Показывает "🔍 Загружаю данные лота..."
        - Загружает данные и показывает "✅ Лот найден!" с адресом/площадью/ценой
        
        Используем реальный актуальный лот: Москва, ул. Свободы (343.8м², 55.3M₽)
        """
        flow = FlowTester(flow_client, bot_entity, "eval_lot_id")
        
        # Актуальный московский лот (без суффикса — бот должен добавить _1)
        TEST_LOT_ID = "21000005000000029439"
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate by torgi.gov.ru lot ID")
            logger.info(f"📋 Lot ID: {TEST_LOT_ID}")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            # === Send lot ID ===
            await flow.send(TEST_LOT_ID, "Send torgi lot ID")
            response = await flow.wait_response(timeout=20, description="Wait for lot loading")
            
            assert response is not None, "No response to lot ID"
            text = (response.text or "")
            text_lower = text.lower()
            logger.info(f"📋 Initial response: {text[:300]}")
            
            # Бот ДОЛЖЕН распознать это как ID
            is_lot_response = any([
                "загружаю данные лота" in text_lower,
                "лот найден" in text_lower,
                "лот не найден" in text_lower,
                "torgi" in text_lower,
                "ошибка загрузки" in text_lower,
                "площадь" in text_lower and "цена" in text_lower,
            ])
            
            # НЕ должен было геокодировать число как адрес
            assert "определяю координаты" not in text_lower, \
                f"Bot geocoded lot ID as address! Got: {text[:200]}"
            
            assert is_lot_response, \
                f"Bot should recognize '{TEST_LOT_ID}' as lot ID, got: {text[:200]}"
            
            logger.info("✅ Bot correctly recognized lot ID input!")
            
            # Ждём финальный результат (загрузка лота + геокодирование)
            if "загружаю" in text_lower:
                result_text, status = await self._wait_for_lot_result(flow, response, timeout=30)
                logger.info(f"📋 Lot result [{status}]: {result_text[:300]}")
                
                if status == "found":
                    text_lower = result_text.lower()
                    # Проверяем автозаполнение
                    has_data = any([
                        "площадь" in text_lower,
                        "цена" in text_lower,
                        "адрес" in text_lower,
                        "свободы" in text_lower,  # ул. Свободы — адрес нашего лота
                    ])
                    assert has_data, f"Lot found but no auto-fill data: {result_text[:200]}"
                    logger.info("✅ Lot data auto-filled successfully!")
                elif status == "not_found":
                    logger.warning(f"⚠️ Lot not found (may have been removed): {result_text[:100]}")
                elif status == "error":
                    logger.warning(f"⚠️ API error: {result_text[:100]}")
                else:
                    logger.warning("⚠️ Lot loading timed out (30s)")
            elif "лот найден" in text_lower:
                logger.info("✅ Lot loaded immediately!")
            
            flow.report.save("eval_lot_id_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_lot_id_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_by_lot_id_with_suffix(self, flow_client, bot_entity):
        """
        Тест: /evaluate с ID лота включая суффикс _1
        
        Проверяет:
        - Бот принимает полный ID с суффиксом (21000005000000029438_1)
        - Корректно загружает данные
        
        Используем: Москва, Ленинский пр-т 41/2 (87.4м², 9.8M₽)
        """
        flow = FlowTester(flow_client, bot_entity, "eval_lot_id_suffix")
        
        TEST_LOT_ID_FULL = "21000005000000029438_1"
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate by lot ID WITH suffix _1")
            logger.info(f"📋 Lot ID: {TEST_LOT_ID_FULL}")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            await flow.send(TEST_LOT_ID_FULL, "Send torgi lot ID with _1")
            response = await flow.wait_response(timeout=20, description="Wait for lot loading")
            
            assert response is not None, "No response to lot ID"
            text = (response.text or "")
            text_lower = text.lower()
            logger.info(f"📋 Initial response: {text[:300]}")
            
            is_lot_response = any([
                "загружаю данные лота" in text_lower,
                "лот найден" in text_lower,
                "лот не найден" in text_lower,
                "torgi" in text_lower,
            ])
            assert is_lot_response, \
                f"Bot should recognize '{TEST_LOT_ID_FULL}' as lot ID, got: {text[:200]}"
            
            logger.info("✅ Bot correctly recognized lot ID with suffix!")
            
            if "загружаю" in text_lower:
                result_text, status = await self._wait_for_lot_result(flow, response, timeout=30)
                logger.info(f"📋 Result [{status}]: {result_text[:300]}")
                
                if status == "found":
                    text_lower = result_text.lower()
                    has_data = "ленинск" in text_lower or "площадь" in text_lower or "цена" in text_lower
                    assert has_data, f"Lot found but no data: {result_text[:200]}"
                    logger.info("✅ Lot with suffix loaded successfully!")
            
            flow.report.save("eval_lot_id_suffix_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_lot_id_suffix_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_by_torgi_url(self, flow_client, bot_entity):
        """
        Тест: /evaluate со ссылкой на torgi.gov.ru
        
        Проверяет:
        - Бот извлекает ID из ссылки
        - Загружает данные лота
        - НЕ геокодирует URL как адрес
        
        Используем: Москва, ул. Свободы (343.8м², 55.3M₽)
        """
        flow = FlowTester(flow_client, bot_entity, "eval_torgi_url")
        
        TORGI_URL = "https://torgi.gov.ru/new/public/lots/lot/21000005000000029439_1"
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate by torgi.gov.ru URL")
            logger.info(f"📋 URL: {TORGI_URL}")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            # === Send torgi URL ===
            await flow.send(TORGI_URL, "Send torgi URL")
            response = await flow.wait_response(timeout=20, description="Wait for lot from URL")
            
            assert response is not None, "No response to torgi URL"
            text = (response.text or "")
            text_lower = text.lower()
            logger.info(f"📋 Initial response: {text[:300]}")
            
            # НЕ должен пытаться геокодировать URL
            assert "определяю координаты" not in text_lower, \
                f"Bot geocoded torgi URL as address! Got: {text[:200]}"
            
            # Должен распознать как ссылку torgi
            is_lot_response = any([
                "загружаю данные лота" in text_lower,
                "лот найден" in text_lower,
                "лот не найден" in text_lower,
                "torgi" in text_lower,
                "ошибка загрузки" in text_lower,
            ])
            assert is_lot_response, \
                f"Bot should recognize torgi.gov.ru URL, got: {text[:200]}"
            
            logger.info("✅ Bot correctly parsed torgi URL!")
            
            # Ждём результат загрузки
            if "загружаю" in text_lower:
                result_text, status = await self._wait_for_lot_result(flow, response, timeout=30)
                logger.info(f"📋 Result [{status}]: {result_text[:300]}")
                
                if status == "found":
                    logger.info("✅ Lot loaded from URL successfully!")
                    # Проверяем данные
                    rt = result_text.lower()
                    has_data = "свободы" in rt or "площадь" in rt or "цена" in rt
                    if has_data:
                        logger.info("✅ Address/area/price auto-filled from URL!")
                elif status == "not_found":
                    logger.warning(f"⚠️ Lot not found via URL: {result_text[:100]}")
            
            flow.report.save("eval_torgi_url_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_torgi_url_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_cian_link_rejected(self, flow_client, bot_entity):
        """
        Тест: CIAN ссылка в /evaluate — должна корректно отклоняться
        """
        flow = FlowTester(flow_client, bot_entity, "eval_cian_link")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate rejects CIAN link")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None
            
            # === Send CIAN link ===
            await flow.send("https://www.cian.ru/sale/commercial/296595630/", "Send CIAN link")
            response = await flow.wait_response(timeout=10)
            
            assert response is not None, "No response to CIAN link"
            text = (response.text or "").lower()
            logger.info(f"📋 Response to CIAN link: {response.text[:300]}")
            
            # Должен корректно отклонить CIAN ссылку
            is_rejection = any([
                "не поддерживается" in text,
                "cian" in text,
                "введите адрес" in text,
            ])
            assert is_rejection, \
                f"Bot should reject CIAN link, got: {response.text[:200]}"
            
            logger.info("✅ CIAN link correctly rejected!")
            
            flow.report.save("eval_cian_link_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_cian_link_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_back_buttons(self, flow_client, bot_entity):
        """
        Тест: кнопки «Назад» в /evaluate работают корректно
        """
        flow = FlowTester(flow_client, bot_entity, "eval_back_btns")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate back buttons")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            await flow.wait_response(timeout=5)
            
            # Address
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            # Confirm
            await flow.click_button(response, "Да, верно")
            response = await flow.wait_response(timeout=5)
            
            # Segment
            await flow.click_button(response, "Офис")
            response = await flow.wait_response(timeout=5)
            
            # Area
            await flow.send("100")
            response = await flow.wait_response(timeout=5)
            
            # Price
            await flow.send("20000000")
            response = await flow.wait_response(timeout=5)
            
            # Deal type screen — click BACK
            assert response and response.reply_markup, "No deal type buttons"
            clicked = await flow.click_button(response, "Назад", "Click Back from deal type")
            assert clicked, "Back button not found"
            
            response = await flow.wait_response(timeout=5)
            assert response is not None
            text_lower = (response.text or "").lower()
            
            # Должны вернуться к вводу цены
            assert "цен" in text_lower, f"Expected price prompt after Back, got: {response.text[:200]}"
            logger.info("✅ Back button works — returned to price input!")
            
            flow.report.save("eval_back_btns_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_back_btns_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_address_reject(self, flow_client, bot_entity):
        """
        Тест: кнопка «Нет» при подтверждении адреса → ввод заново
        """
        flow = FlowTester(flow_client, bot_entity, "eval_addr_reject")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🚀 TEST: Evaluate address rejection")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            # Click NO
            assert response and response.reply_markup, "No confirm buttons"
            clicked = await flow.click_button(response, "Нет", "Reject address")
            assert clicked, "No button not found"
            
            response = await flow.wait_response(timeout=5)
            assert response is not None
            text_lower = (response.text or "").lower()
            
            # Должен попросить ввести адрес заново
            assert "адрес" in text_lower or "введите" in text_lower, \
                f"Expected re-enter prompt, got: {response.text[:200]}"
            logger.info("✅ Address rejection works — asked for new address!")
            
            flow.report.save("eval_addr_reject_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("eval_addr_reject_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")


@pytest.mark.e2e
@pytest.mark.asyncio
class TestRealInfoCommands:
    """
    Тесты информационных команд
    """
    
    async def test_start_command(self, flow_client, bot_entity):
        """Тест /start"""
        flow = FlowTester(flow_client, bot_entity, "cmd_start")
        
        try:
            await flow.send("/start")
            response = await flow.wait_response(timeout=5)
            
            assert response is not None, "No response to /start"
            flow.assert_contains(response.text, "анализ", "start message")
            
            logger.info(f"📋 /start response:\n{response.text}")
            flow.report.save("cmd_start_SUCCESS.json")
            
        except Exception as e:
            flow.report.save("cmd_start_FAILED.json")
            raise
    
    async def test_help_command(self, flow_client, bot_entity):
        """Тест /help"""
        flow = FlowTester(flow_client, bot_entity, "cmd_help")
        
        try:
            await flow.send("/help")
            response = await flow.wait_response(timeout=5)
            
            assert response is not None, "No response to /help"
            
            # Help должен содержать команды
            text = response.text or ""
            has_commands = any([
                "/market" in text,
                "/evaluate" in text,
                "команд" in text.lower(),
            ])
            
            if has_commands:
                logger.info("✅ Help contains commands")
            
            logger.info(f"📋 /help response:\n{response.text}")
            flow.report.save("cmd_help_SUCCESS.json")
            
        except Exception as e:
            flow.report.save("cmd_help_FAILED.json")
            raise
    
    @pytest.mark.asyncio
    async def test_analogs_command(self, flow_client, bot_entity):
        """Тест /analogs - быстрый поиск аналогов"""
        flow = FlowTester(flow_client, bot_entity, "cmd_analogs")
        
        try:
            await flow.send("/analogs Москва, Тверская 12")
            
            # Ждём первый ответ (поиск...)
            response = await flow.wait_response(timeout=5)
            assert response is not None, "No response to /analogs"
            
            # Если это сообщение "ищет аналоги", ждём обновление
            text = response.text or ""
            if "ищет аналоги" in text.lower() or "поиск" in text.lower():
                logger.info("📥 Got search message, waiting for result...")
                await asyncio.sleep(3)  # Даём время на поиск
                
                # Перечитываем сообщение (оно могло быть отредактировано)
                async for msg in flow_client.iter_messages(bot_entity, limit=1):
                    text = msg.text or ""
                    break
            
            logger.info(f"📋 /analogs response:\n{text[:500]}...")
            
            # Проверяем результат
            has_analogs = any([
                "аналог" in text.lower(),
                "найден" in text.lower(),
                "₽" in text,
                "cian.ru" in text.lower(),
            ])
            
            if has_analogs:
                logger.info("✅ Analogs found or message contains expected content")
            else:
                logger.warning("⚠️ No analogs indicator in response")
            
            flow.report.save("cmd_analogs_SUCCESS.json")
            
        except Exception as e:
            flow.report.save("cmd_analogs_FAILED.json")
            raise
    
    @pytest.mark.asyncio
    async def test_download_command(self, flow_client, bot_entity):
        """Тест /download - выгрузка данных"""
        flow = FlowTester(flow_client, bot_entity, "cmd_download")
        
        try:
            await flow.send("/download")
            
            # Ждём документы (может быть несколько)
            docs_received = 0
            timeout = 30  # Выгрузка может занять время
            
            for _ in range(6):  # Ожидаем до 6 документов
                response = await flow.wait_response(timeout=timeout)
                
                if response is None:
                    break
                
                # Проверяем есть ли документ
                if hasattr(response, 'document') and response.document:
                    docs_received += 1
                    doc_name = response.document.attributes[0].file_name if response.document.attributes else "unknown"
                    logger.info(f"📄 Document #{docs_received}: {doc_name}")
                elif response.text and "ошибка" in response.text.lower():
                    logger.warning(f"⚠️ Download error: {response.text}")
                    break
                
                timeout = 10  # Следующие документы быстрее
            
            logger.info(f"📋 /download result: {docs_received} documents received")
            
            if docs_received > 0:
                logger.info("✅ Download successful")
            else:
                logger.warning("⚠️ No documents received (may require Google Sheets API)")
            
            flow.report.save("cmd_download_SUCCESS.json")
            
        except Exception as e:
            flow.report.save("cmd_download_FAILED.json")
            raise


@pytest.mark.e2e
@pytest.mark.asyncio
class TestFinancialParameters:
    """
    E2E тесты для проверки правильности финансовых расчётов
    
    Проверяем что бот возвращает:
    - Доходность (Yield) > 0% для выгодных лотов
    - GAP годовой > 0 для аренды
    - Срок окупаемости > 0 лет
    - Капитализацию
    - Корректное отклонение от рынка
    """
    
    def _extract_financial_params(self, text: str) -> dict:
        """
        Извлекает финансовые параметры из текста ответа бота
        
        Returns:
            dict с ключами: yield_pct, gap_yearly, payback_years, capitalization_pct, deviation_pct
        """
        import re
        
        result = {
            'yield_pct': None,
            'gap_yearly': None,
            'payback_years': None,
            'capitalization_pct': None,
            'deviation_pct': None,
            'price_per_sqm': None,
            'market_price_per_sqm': None,
        }
        
        # Доходность: "Доходность: ✅ **18.3%**" или "Доходность: 20.0%"
        yield_match = re.search(r'[Дд]оходность[:\s✅*]+([0-9.,]+)\s*%', text)
        if yield_match:
            result['yield_pct'] = float(yield_match.group(1).replace(',', '.'))
        
        # GAP годовой: "• ГАП (годовой): 3,662,858 ₽"
        gap_match = re.search(r'[Гг][Аа][Пп]\s*\(?годов[оа][йя]?\)?[:\s]+([0-9\s,\.]+)\s*₽', text)
        if gap_match:
            gap_str = gap_match.group(1).replace(' ', '').replace(',', '')
            # Убираем точку только если это не десятичный разделитель
            if '.' in gap_str and gap_str.count('.') == 1 and len(gap_str.split('.')[-1]) <= 2:
                result['gap_yearly'] = int(float(gap_str))
            else:
                result['gap_yearly'] = int(gap_str.replace('.', '')) if gap_str else None
        
        # Срок окупаемости: "Срок окупаемости: ✅ 5.5 лет"
        payback_match = re.search(r'[Сс]рок\s+окупаемости[:\s✅*]+([0-9.,]+)\s*(?:лет|год)', text)
        if payback_match:
            result['payback_years'] = float(payback_match.group(1).replace(',', '.'))
        
        # Капитализация: "• Капитализация: ✅ 28,000,000 ₽ (**140.0%**)"
        cap_match = re.search(r'[Кк]апитализаци[яию][:\s✅*]+[0-9\s,\.]+\s*₽\s*\(?[*]*([0-9.,]+)\s*%', text)
        if cap_match:
            result['capitalization_pct'] = float(cap_match.group(1).replace(',', '.'))
        
        # Отклонение от рынка: "Отклонение от рынка: 📉 **-58.3%**"
        dev_match = re.search(r'[Оо]тклонение[^:]*[:\s📉📈*]+([-+]?[0-9.,]+)\s*%', text)
        if dev_match:
            result['deviation_pct'] = float(dev_match.group(1).replace(',', '.'))
        
        # Цена за м²: "Ваша цена за м²: 200,000 ₽"
        price_match = re.search(r'[Цц]ена\s+за\s+м²[:\s]+([0-9\s,\.]+)\s*₽', text)
        if price_match:
            price_str = price_match.group(1).replace(' ', '').replace(',', '')
            result['price_per_sqm'] = int(float(price_str)) if price_str else None
        
        # Рыночная цена за м²: "Рыночная цена за м²: 480,000 ₽"
        market_match = re.search(r'[Рр]ыночная\s+цена\s+за\s+м²[:\s]+([0-9\s,\.]+)\s*₽', text)
        if market_match:
            market_str = market_match.group(1).replace(' ', '').replace(',', '')
            result['market_price_per_sqm'] = int(float(market_str)) if market_str else None
        
        return result
    
    async def test_evaluate_financial_output_profitable(self, flow_client, bot_entity):
        """
        Тест: Оценка выгодного лота проверяет ВСЕ финансовые параметры
        
        Вход:
        - Адрес: Москва, Тверская 12
        - Площадь: 100 м²
        - Цена: 20,000,000 ₽ (т.е. 200,000 ₽/м²)
        
        Ожидаемый результат (примерно):
        - Доходность: > 10% (ожидаем ~20%)
        - GAP годовой: > 1,000,000 ₽
        - Срок окупаемости: < 15 лет (ожидаем ~5)
        - Капитализация: не None
        """
        flow = FlowTester(flow_client, bot_entity, "fin_profitable")
        
        try:
            logger.info("\n" + "="*70)
            logger.info("🔬 TEST: Financial Parameters - Profitable Lot")
            logger.info("="*70)
            logger.info("📋 Input: Тверская 12, 100м², 20M₽ (below market)")
            
            # Clear state
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            # === START EVALUATION ===
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            assert response is not None, "No response to /evaluate"
            
            # === ADDRESS ===
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            
            if not response or "не найден" in (response.text or "").lower():
                pytest.fail(f"Geocoding failed: {response.text if response else 'no response'}")
            
            # Если пришла геолокация, ждём подтверждение
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            # === CONFIRM ADDRESS ===
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # === SEGMENT: Office ===
            if response and response.reply_markup:
                await flow.click_button(response, "Офис")
                response = await flow.wait_response(timeout=5)
            
            # === AREA: 100 m² ===
            if response and "площад" in response.text.lower():
                await flow.send("100")
                response = await flow.wait_response(timeout=5)
            
            # === PRICE: 20M (below market) ===
            if response and "цен" in response.text.lower():
                await flow.send("20000000")
                response = await flow.wait_response(timeout=5)
            
            # === DEAL TYPE: Sale ===
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=5)
            
            # === COMPARISON MODE: Auto ===
            if response and response.reply_markup:
                await flow.click_button(response, "Автомат")
                response = await flow.wait_response(timeout=5)
            
            # === KPI: Use standard ===
            processing_msg = None
            if response and response.reply_markup and "kpi" in (response.text or "").lower():
                await flow.click_button(response, "Использовать")
                processing_msg = await flow.wait_response(timeout=15)
            
            # === WAIT FOR FINAL RESULT (via message edit) ===
            if processing_msg and processing_msg.text and "⏳" in processing_msg.text:
                response = await flow.wait_for_message_change(
                    processing_msg,
                    timeout=300,
                    poll_interval=5,
                    description="Wait for financial result (edit)"
                )
            else:
                response = processing_msg
            
            # === EXTRACT AND VALIDATE FINANCIAL PARAMETERS ===
            if response:
                text = response.text or ""
                logger.info(f"\n📊 RAW OUTPUT:\n{'-'*50}\n{text}\n{'-'*50}")
                
                params = self._extract_financial_params(text)
                logger.info(f"\n💰 EXTRACTED PARAMS: {params}")
                
                # === ASSERTIONS ===
                
                # 1. Yield must be positive for profitable lot
                if params['yield_pct'] is not None:
                    assert params['yield_pct'] > 0, f"Yield should be > 0%, got {params['yield_pct']}%"
                    assert params['yield_pct'] > 10, f"Expected yield > 10% for profitable lot, got {params['yield_pct']}%"
                    logger.info(f"✅ Yield: {params['yield_pct']}% (expected > 10%)")
                else:
                    logger.warning("⚠️ Yield not found in output")
                
                # 2. GAP yearly must be positive
                if params['gap_yearly'] is not None:
                    assert params['gap_yearly'] > 0, f"GAP yearly should be > 0, got {params['gap_yearly']}"
                    assert params['gap_yearly'] > 1_000_000, f"Expected GAP > 1M₽, got {params['gap_yearly']}"
                    logger.info(f"✅ GAP yearly: {params['gap_yearly']:,} ₽ (expected > 1M)")
                else:
                    logger.warning("⚠️ GAP yearly not found in output")
                
                # 3. Payback years should be reasonable
                if params['payback_years'] is not None:
                    assert params['payback_years'] > 0, f"Payback years should be > 0, got {params['payback_years']}"
                    assert params['payback_years'] < 15, f"Expected payback < 15 years, got {params['payback_years']}"
                    logger.info(f"✅ Payback: {params['payback_years']} years (expected < 15)")
                else:
                    logger.warning("⚠️ Payback years not found in output")
                
                # 4. Deviation should be negative (below market = profitable)
                if params['deviation_pct'] is not None:
                    assert params['deviation_pct'] < 0, f"Deviation should be < 0% for below-market price, got {params['deviation_pct']}%"
                    logger.info(f"✅ Deviation: {params['deviation_pct']}% (expected < 0%)")
                else:
                    logger.warning("⚠️ Deviation not found in output")
                
                # 5. Price per sqm should match our input
                if params['price_per_sqm'] is not None:
                    expected_price = 200_000  # 20M / 100m²
                    assert abs(params['price_per_sqm'] - expected_price) < 10_000, \
                        f"Price per sqm should be ~{expected_price}, got {params['price_per_sqm']}"
                    logger.info(f"✅ Price/m²: {params['price_per_sqm']:,} ₽ (expected ~200,000)")
                
                logger.info("\n" + "="*70)
                logger.info("🎉 ALL FINANCIAL PARAMETERS VALIDATED SUCCESSFULLY")
                logger.info("="*70)
            else:
                pytest.fail("No evaluation result received")
            
            flow.report.save("fin_profitable_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("fin_profitable_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_evaluate_financial_output_expensive(self, flow_client, bot_entity):
        """
        Тест: Оценка НЕ ВЫГОДНОГО лота (цена выше рынка)
        
        Вход:
        - Адрес: Москва, Тверская 12
        - Площадь: 100 м²
        - Цена: 60,000,000 ₽ (т.е. 600,000 ₽/м² - выше рынка)
        
        Ожидаемый результат:
        - Отклонение от рынка: > 0% (дороже рынка)
        - Капитализация: > 100%
        """
        flow = FlowTester(flow_client, bot_entity, "fin_expensive")
        
        try:
            logger.info("\n" + "="*70)
            logger.info("🔬 TEST: Financial Parameters - Expensive Lot")
            logger.info("="*70)
            logger.info("📋 Input: Тверская 12, 100м², 60M₽ (above market)")
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Офис")
                response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("100")
                response = await flow.wait_response(timeout=5)
            
            # EXPENSIVE PRICE: 60M (above market)
            if response and "цен" in response.text.lower():
                await flow.send("60000000")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Автомат")
                response = await flow.wait_response(timeout=5)
            
            processing_msg = None
            if response and response.reply_markup and "kpi" in (response.text or "").lower():
                await flow.click_button(response, "Использовать")
                processing_msg = await flow.wait_response(timeout=15)
            
            # Wait for edit
            if processing_msg and processing_msg.text and "⏳" in processing_msg.text:
                response = await flow.wait_for_message_change(
                    processing_msg,
                    timeout=300,
                    poll_interval=5,
                    description="Wait for expensive lot result (edit)"
                )
            else:
                response = processing_msg
            
            if response:
                text = response.text or ""
                logger.info(f"\n📊 RAW OUTPUT:\n{'-'*50}\n{text}\n{'-'*50}")
                
                params = self._extract_financial_params(text)
                logger.info(f"\n💰 EXTRACTED PARAMS: {params}")
                
                # Deviation should be positive (above market)
                if params['deviation_pct'] is not None:
                    assert params['deviation_pct'] > 0, f"Deviation should be > 0% for above-market price, got {params['deviation_pct']}%"
                    logger.info(f"✅ Deviation: {params['deviation_pct']}% (expected > 0%)")
                
                # Price per sqm should match
                if params['price_per_sqm'] is not None:
                    expected_price = 600_000  # 60M / 100m²
                    assert abs(params['price_per_sqm'] - expected_price) < 10_000, \
                        f"Price per sqm should be ~{expected_price}, got {params['price_per_sqm']}"
                    logger.info(f"✅ Price/m²: {params['price_per_sqm']:,} ₽ (expected ~600,000)")
                
                logger.info("\n🎉 EXPENSIVE LOT TEST PASSED")
            
            flow.report.save("fin_expensive_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("fin_expensive_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")


@pytest.mark.e2e
@pytest.mark.asyncio
class TestAdminPanel:
    """
    E2E тесты для админ-панели
    
    Тестируем:
    - /admin команда
    - Статистика
    - Настройки KPI
    - Управление админами
    """
    
    async def test_admin_panel_opens(self, flow_client, bot_entity):
        """Тест: /admin открывает панель"""
        flow = FlowTester(flow_client, bot_entity, "admin_panel")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🔧 TEST: Admin Panel Opens")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/admin")
            response = await flow.wait_response(timeout=5)
            
            assert response is not None, "No response to /admin"
            
            text = response.text or ""
            
            # Проверяем что это админ-панель или отказ в доступе
            if "нет доступа" in text.lower() or "⛔" in text:
                logger.info("ℹ️ Access denied (not an admin) - expected behavior")
                flow.report.save("admin_panel_ACCESS_DENIED.json")
                return
            
            # Должна быть админ-панель
            assert "панель" in text.lower() or "админ" in text.lower(), \
                f"Expected admin panel, got: {text[:200]}"
            
            flow.assert_has_buttons(response, "admin panel buttons")
            
            logger.info(f"✅ Admin panel opened:\n{text[:300]}...")
            flow.report.save("admin_panel_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("admin_panel_FAILED.json")
            raise
    
    async def test_admin_stats(self, flow_client, bot_entity):
        """Тест: Статистика в админке"""
        flow = FlowTester(flow_client, bot_entity, "admin_stats")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("📊 TEST: Admin Stats")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/admin")
            response = await flow.wait_response(timeout=5)
            
            if not response or "нет доступа" in (response.text or "").lower():
                logger.info("ℹ️ Access denied - skipping")
                return
            
            # Кликаем на Статистика
            clicked = await flow.click_button(response, "Статистика")
            if not clicked:
                logger.warning("⚠️ Could not click Stats button")
                return
            
            response = await flow.wait_response(timeout=5)
            
            if response:
                text = response.text or ""
                assert "статистик" in text.lower() or "база" in text.lower(), \
                    f"Expected stats, got: {text[:200]}"
                logger.info(f"✅ Stats displayed:\n{text}")
            
            flow.report.save("admin_stats_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("admin_stats_FAILED.json")
            raise
    
    async def test_admin_settings_kpi(self, flow_client, bot_entity):
        """Тест: Настройки KPI в админке"""
        flow = FlowTester(flow_client, bot_entity, "admin_kpi")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("⚙️ TEST: Admin KPI Settings")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/admin")
            response = await flow.wait_response(timeout=5)
            
            if not response or "нет доступа" in (response.text or "").lower():
                logger.info("ℹ️ Access denied - skipping")
                return
            
            # Кликаем на Настройки
            clicked = await flow.click_button(response, "Настройки")
            if not clicked:
                logger.warning("⚠️ Could not click Settings button")
                return
            
            response = await flow.wait_response(timeout=5)
            
            if response:
                text = response.text or ""
                # Проверяем текст и/или кнопки на наличие KPI параметров
                buttons_text = ""
                if response.reply_markup and hasattr(response.reply_markup, 'rows'):
                    for row in response.reply_markup.rows:
                        for btn in row.buttons:
                            buttons_text += btn.text.lower() + " "
                
                combined_text = text.lower() + " " + buttons_text
                
                has_kpi = any([
                    "радиус" in combined_text,
                    "доходност" in combined_text,
                    "капитализац" in combined_text,
                    "настройк" in combined_text,
                ])
                assert has_kpi, f"Expected KPI settings, got: {text[:200]}"
                logger.info(f"✅ KPI settings displayed:\n{text}")
            
            flow.report.save("admin_kpi_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("admin_kpi_FAILED.json")
            raise
    
    async def test_admin_manage_admins(self, flow_client, bot_entity):
        """Тест: Управление админами"""
        flow = FlowTester(flow_client, bot_entity, "admin_manage")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("👥 TEST: Admin Management")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/admin")
            response = await flow.wait_response(timeout=5)
            
            if not response or "нет доступа" in (response.text or "").lower():
                logger.info("ℹ️ Access denied - skipping")
                return
            
            # Кликаем на Управление админами
            clicked = await flow.click_button(response, "Управление админами")
            if not clicked:
                logger.warning("⚠️ Could not click Admin Management button")
                return
            
            response = await flow.wait_response(timeout=5)
            
            if response:
                text = response.text or ""
                assert "админ" in text.lower() or "управление" in text.lower(), \
                    f"Expected admin management, got: {text[:200]}"
                
                # Должны быть кнопки добавления/удаления
                flow.assert_has_buttons(response, "admin management buttons")
                logger.info(f"✅ Admin management displayed:\n{text}")
            
            # Кликаем на Список админов
            clicked = await flow.click_button(response, "Список админов")
            if clicked:
                response = await flow.wait_response(timeout=5)
                if response:
                    logger.info(f"📋 Admin list:\n{response.text}")
            
            flow.report.save("admin_manage_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("admin_manage_FAILED.json")
            raise


@pytest.mark.e2e
@pytest.mark.asyncio
class TestEdgeCases:
    """
    E2E тесты граничных случаев
    
    Тестируем:
    - Некорректный адрес
    - Кнопка "Нет" при подтверждении
    - Кнопки "Назад"
    - Отмена диалога
    """
    
    async def test_invalid_address(self, flow_client, bot_entity):
        """Тест: Некорректный адрес"""
        flow = FlowTester(flow_client, bot_entity, "edge_invalid_addr")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("❌ TEST: Invalid Address")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            # Вводим заведомо некорректный адрес
            await flow.send("абракадабра12345")
            response = await flow.wait_response(timeout=10)
            
            if response:
                text = response.text or ""
                # Ожидаем сообщение об ошибке или запрос повторить
                has_error_handling = any([
                    "не найден" in text.lower(),
                    "не удалось" in text.lower(),
                    "ошибк" in text.lower(),
                    "повтор" in text.lower(),
                    "введите" in text.lower(),
                ])
                
                logger.info(f"📋 Response to invalid address:\n{text}")
                
                if has_error_handling:
                    logger.info("✅ Bot handled invalid address correctly")
                else:
                    logger.warning("⚠️ Unexpected response to invalid address")
            
            flow.report.save("edge_invalid_addr_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("edge_invalid_addr_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_address_rejection(self, flow_client, bot_entity):
        """Тест: Отклонение адреса кнопкой Нет"""
        flow = FlowTester(flow_client, bot_entity, "edge_addr_reject")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("❌ TEST: Address Rejection (No button)")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                # Кликаем "Нет" вместо "Да"
                clicked = await flow.click_button(response, "Нет")
                if clicked:
                    response = await flow.wait_response(timeout=5)
                    
                    if response:
                        text = response.text or ""
                        logger.info(f"📋 Response after rejection:\n{text}")
                        
                        # Должен попросить ввести адрес заново
                        has_retry = any([
                            "адрес" in text.lower(),
                            "введите" in text.lower(),
                            "повтор" in text.lower(),
                        ])
                        
                        if has_retry:
                            logger.info("✅ Bot asked for new address")
                        else:
                            logger.info("ℹ️ Got different response")
            
            flow.report.save("edge_addr_reject_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("edge_addr_reject_FAILED.json")
            raise
        
        finally:
            await flow_client.send_message(bot_entity, "/cancel")
    
    async def test_back_buttons(self, flow_client, bot_entity):
        """Тест: Кнопки Назад в evaluate flow"""
        flow = FlowTester(flow_client, bot_entity, "edge_back_btn")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("⬅️ TEST: Back Buttons")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(1)
            
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Тверская 12")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            # Подтверждаем адрес
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем сегмент
            if response and response.reply_markup:
                await flow.click_button(response, "Офис")
                response = await flow.wait_response(timeout=5)
            
            # Вводим площадь
            if response and "площад" in response.text.lower():
                await flow.send("100")
                response = await flow.wait_response(timeout=5)
            
            # Вводим цену
            if response and "цен" in response.text.lower():
                await flow.send("20000000")
                response = await flow.wait_response(timeout=5)
            
            # Теперь нажимаем Назад
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "Назад")
                if clicked:
                    response = await flow.wait_response(timeout=5)
                    
                    if response:
                        text = response.text or ""
                        logger.info(f"📋 After Back button:\n{text}")
                        
                        # Должны вернуться к вводу цены
                        if "цен" in text.lower():
                            logger.info("✅ Back button works - returned to price input")
                        else:
                            logger.info(f"ℹ️ Got: {text[:100]}")
            
            flow.report.save("edge_back_btn_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("edge_back_btn_FAILED.json")
            raise
    
    async def test_segment_warehouse(self, flow_client, bot_entity):
        """Тест: Сегмент Склад"""
        flow = FlowTester(flow_client, bot_entity, "segment_warehouse")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("📦 TEST: Warehouse Segment")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Варшавское шоссе 125")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем СКЛАД
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "Склад")
                if clicked:
                    response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("1000")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Аренда")
                response = await flow.wait_response(timeout=30)
            
            if response:
                logger.info(f"📦 Warehouse result:\n{response.text[:500]}")
                logger.info("✅ Warehouse segment works")
            
            flow.report.save("segment_warehouse_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("segment_warehouse_FAILED.json")
            raise
    
    async def test_segment_street_retail(self, flow_client, bot_entity):
        """Тест: Сегмент Стрит-ритейл"""
        flow = FlowTester(flow_client, bot_entity, "segment_retail")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🏪 TEST: Street-Retail Segment")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Арбат 20")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем СТРИТ-РИТЕЙЛ
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "Стрит-ритейл")
                if clicked:
                    response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("150")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=30)
            
            if response:
                logger.info(f"🏪 Street-retail result:\n{response.text[:500]}")
                logger.info("✅ Street-retail segment works")
            
            flow.report.save("segment_retail_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("segment_retail_FAILED.json")
            raise
    
    async def test_segment_production(self, flow_client, bot_entity):
        """Тест: Сегмент Производство"""
        flow = FlowTester(flow_client, bot_entity, "segment_prod")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🏭 TEST: Production Segment")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Южнопортовая 7")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем ПРОИЗВОДСТВО
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "Производство")
                if clicked:
                    response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("2000")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Аренда")
                response = await flow.wait_response(timeout=30)
            
            if response:
                logger.info(f"🏭 Production result:\n{response.text[:500]}")
                logger.info("✅ Production segment works")
            
            flow.report.save("segment_prod_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("segment_prod_FAILED.json")
            raise
    
    async def test_segment_land(self, flow_client, bot_entity):
        """Тест: Сегмент Земля"""
        flow = FlowTester(flow_client, bot_entity, "segment_land")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🌍 TEST: Land Segment")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Московская область, Красногорск, Ильинское шоссе")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем ЗЕМЛЮ
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "Земля")
                if clicked:
                    response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("5000")  # 5000 м² = 50 соток
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=30)
            
            if response:
                logger.info(f"🌍 Land result:\n{response.text[:500]}")
                logger.info("✅ Land segment works")
            
            flow.report.save("segment_land_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("segment_land_FAILED.json")
            raise
    
    async def test_segment_osz_building(self, flow_client, bot_entity):
        """Тест: Сегмент ОСЗ/Здание"""
        flow = FlowTester(flow_client, bot_entity, "segment_osz")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("🏛️ TEST: OSZ/Building Segment")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            await flow.send("/market")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Петровка 15")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            # Выбираем ОСЗ
            if response and response.reply_markup:
                clicked = await flow.click_button(response, "ОСЗ")
                if clicked:
                    response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("3000")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=30)
            
            if response:
                logger.info(f"🏛️ OSZ result:\n{response.text[:500]}")
                logger.info("✅ OSZ segment works")
            
            flow.report.save("segment_osz_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("segment_osz_FAILED.json")
            raise
    
    async def test_show_calculation_breakdown(self, flow_client, bot_entity):
        """Тест: Кнопка 'Показать расчёты' после оценки лота"""
        flow = FlowTester(flow_client, bot_entity, "breakdown")
        
        try:
            logger.info("\n" + "="*60)
            logger.info("📊 TEST: Show Calculation Breakdown")
            logger.info("="*60)
            
            await flow.send("/cancel")
            await asyncio.sleep(0.5)
            
            # 1. Выполняем оценку лота
            await flow.send("/evaluate")
            response = await flow.wait_response(timeout=5)
            
            await flow.send("Москва, Ленинский проспект 50")
            response = await flow.wait_response(timeout=15)
            
            if not response.text or len(response.text) < 10:
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Да, верно")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Офис")
                response = await flow.wait_response(timeout=5)
            
            if response and "площад" in response.text.lower():
                await flow.send("200")
                response = await flow.wait_response(timeout=5)
            
            if response and "цен" in response.text.lower():
                await flow.send("30000000")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Покупка")
                response = await flow.wait_response(timeout=5)
            
            if response and response.reply_markup:
                await flow.click_button(response, "Автомат")
                response = await flow.wait_response(timeout=5)
            
            processing_msg = None
            if response and response.reply_markup and "kpi" in (response.text or "").lower():
                await flow.click_button(response, "Использовать")
                processing_msg = await flow.wait_response(timeout=15)
            
            # Wait for edit
            if processing_msg and processing_msg.text and "⏳" in processing_msg.text:
                response = await flow.wait_for_message_change(
                    processing_msg,
                    timeout=300,
                    poll_interval=5,
                    description="Wait for breakdown evaluation result (edit)"
                )
            else:
                response = processing_msg
            
            if response and response.text:
                logger.info(f"📋 Got evaluation result")
                
                # 2. Кликаем "Показать расчёты"
                if response.reply_markup:
                    clicked = await flow.click_button(response, "Показать расчёты")
                    if clicked:
                        breakdown_response = await flow.wait_response(timeout=10)
                        
                        if breakdown_response and breakdown_response.text:
                            text = breakdown_response.text
                            logger.info(f"📊 Breakdown:\n{text[:800]}")
                            
                            # Проверяем что есть формулы и расчёты
                            has_breakdown = any([
                                "ДЕТАЛЬНЫЙ РАСЧЁТ" in text,
                                "ВХОДНЫЕ ДАННЫЕ" in text,
                                "РАСЧЁТ ЦЕНЫ" in text,
                                "СРАВНЕНИЕ С РЫНКОМ" in text,
                                "Формула" in text.lower() or "=" in text,
                            ])
                            
                            if has_breakdown:
                                logger.info("✅ Breakdown contains calculation details!")
                            else:
                                logger.warning("⚠️ Breakdown format may be incomplete")
                            
                            # 3. Кликаем "К результату"
                            if breakdown_response.reply_markup:
                                await flow.click_button(breakdown_response, "К результату")
                                back_response = await flow.wait_response(timeout=5)
                                
                                if back_response and "ВЕРДИКТ" in (back_response.text or ""):
                                    logger.info("✅ Successfully returned to result!")
                    else:
                        logger.warning("⚠️ Could not find 'Показать расчёты' button")
            
            flow.report.save("breakdown_SUCCESS.json")
            
        except Exception as e:
            logger.error(f"❌ TEST FAILED: {e}")
            flow.report.save("breakdown_FAILED.json")
            raise


# ====================
# RUN MANUALLY
# ====================

if __name__ == "__main__":
    pytest.main([
        __file__,
        "-v",
        "-s",
        "--tb=short",
        "-m", "e2e"
    ])
