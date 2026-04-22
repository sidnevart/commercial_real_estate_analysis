"""
E2E тест полного flow работы с ОФИСАМИ через Telegram бота

Этот тест отправляет реальные сообщения боту и проверяет ответы.
Тестирует два сценария:
1. /market - анализ рынка офисов
2. /evaluate - оценка офисного лота

Требования:
- Сессия Telegram API (scripts/save_telegram_session.py)
- Запущенный бот
- config.yaml с telegram_api_id и telegram_api_hash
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

# Логгер
logger = logging.getLogger("e2e_office")
logger.setLevel(logging.DEBUG)

LOG_DIR = Path(__file__).parent.parent.parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

file_handler = logging.FileHandler(LOG_DIR / "e2e_office_flow.log", mode='w', encoding='utf-8')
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


class OfficeFlowTester:
    """Тестер flow офисов через бота"""
    
    def __init__(self, client: "TelegramClient", bot_entity, test_name: str):
        self.client = client
        self.bot = bot_entity
        self.step_num = 0
        self.report = FlowReport(
            test_name=test_name,
            started_at=datetime.now().isoformat()
        )
    
    def _now(self) -> str:
        return datetime.now().isoformat()
    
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
    
    async def wait_response(self, timeout: float = 15.0, description: str = None) -> Optional[Message]:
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
                    duration = int((datetime.now() - start).total_seconds() * 1000)
                    
                    msg_data = {
                        "message_id": msg.id,
                        "text": msg.text[:500] if msg.text else None,
                        "has_buttons": bool(msg.reply_markup),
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

    def assert_contains(self, text: str, expected: str, context: str = "") -> bool:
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


# ====================
# E2E ТЕСТЫ ОФИСОВ
# ====================

@pytest.mark.e2e
@pytest.mark.asyncio
async def test_office_market_analysis_e2e(telegram_client, bot_chat):
    """
    E2E: Анализ рынка офисов через Telegram
    
    Flow:
    1. /market → ввод адреса
    2. Тверская → подтверждение
    3. Подтвердить → выбор сегмента
    4. Офис → ввод площади
    5. 150 → выбор типа сделки
    6. Продажа → результат с аналогами
    """
    tester = OfficeFlowTester(telegram_client, bot_chat, "office_market_analysis")
    
    try:
        logger.info("\n" + "="*60)
        logger.info("🏢 E2E: АНАЛИЗ РЫНКА ОФИСОВ")
        logger.info("="*60)
        
        # 1. Отправляем /market
        await tester.send("/market", "Команда /market")
        response = await tester.wait_response(description="Ожидание запроса адреса")
        assert response, "Бот не ответил на /market"
        tester.assert_contains(response.text, "адрес", "Запрос адреса")
        
        # 2. Вводим адрес
        await asyncio.sleep(1)
        await tester.send("Москва, Тверская улица, 10", "Ввод адреса офиса")
        response = await tester.wait_response(timeout=20, description="Геокодирование адреса")
        assert response, "Бот не ответил на адрес"
        
        # 3. Подтверждаем адрес
        if response.reply_markup:
            await asyncio.sleep(1)
            clicked = await tester.click_button(response, "да", "Подтверждение адреса")
            if clicked:
                response = await tester.wait_response(description="Ожидание выбора сегмента")
        
        # 4. Выбираем сегмент ОФИС
        assert response and response.reply_markup, "Нет кнопок выбора сегмента"
        await asyncio.sleep(1)
        clicked = await tester.click_button(response, "офис", "Выбор сегмента ОФИС")
        assert clicked, "Не удалось нажать кнопку Офис"
        
        response = await tester.wait_response(description="Ожидание ввода площади")
        assert response, "Бот не запросил площадь"
        tester.assert_contains(response.text, "площадь", "Запрос площади")
        
        # 5. Вводим площадь
        await asyncio.sleep(1)
        await tester.send("150", "Ввод площади 150 м²")
        response = await tester.wait_response(description="Ожидание выбора типа сделки")
        assert response and response.reply_markup, "Бот не предложил тип сделки"
        
        # 6. Выбираем тип сделки - продажа
        await asyncio.sleep(1)
        clicked = await tester.click_button(response, "покупка", "Выбор типа сделки: покупка")
        if not clicked:
            clicked = await tester.click_button(response, "продажа", "Выбор типа сделки: продажа")
        assert clicked, "Не удалось выбрать тип сделки"
        
        # 7. Получаем результат
        response = await tester.wait_response(timeout=30, description="Ожидание результата анализа")
        assert response, "Бот не вернул результат анализа"
        
        # Проверяем результат
        tester.assert_contains(response.text, "офис", "Результат содержит 'офис'")
        
        # Ищем цену или аналоги
        has_price = "₽" in (response.text or "")
        has_analogs = "аналог" in (response.text or "").lower()
        
        if has_price:
            logger.info(f"   💰 Найдена цена в результате")
        if has_analogs:
            logger.info(f"   📊 Найдены аналоги в результате")
        
        logger.info("\n" + "="*60)
        logger.info("✅ E2E АНАЛИЗ РЫНКА ОФИСОВ: УСПЕШНО")
        logger.info("="*60)
        
    finally:
        tester.report.save("e2e_office_market_report.json")


@pytest.mark.e2e
@pytest.mark.asyncio  
async def test_office_lot_evaluation_e2e(telegram_client, bot_chat):
    """
    E2E: Оценка офисного лота через Telegram
    
    Flow:
    1. /evaluate → ввод адреса
    2. Садовая → подтверждение
    3. Подтвердить → выбор сегмента
    4. Офис → ввод площади
    5. 200 → ввод цены
    6. 50000000 → выбор типа сделки
    7. Продажа → результат с вердиктом
    """
    tester = OfficeFlowTester(telegram_client, bot_chat, "office_lot_evaluation")
    
    try:
        logger.info("\n" + "="*60)
        logger.info("🏢 E2E: ОЦЕНКА ОФИСНОГО ЛОТА")
        logger.info("="*60)
        
        # 1. Отправляем /evaluate
        await tester.send("/evaluate", "Команда /evaluate")
        response = await tester.wait_response(description="Ожидание запроса адреса")
        assert response, "Бот не ответил на /evaluate"
        
        # 2. Вводим адрес
        await asyncio.sleep(1)
        await tester.send("Москва, Большая Садовая улица, 5", "Ввод адреса офиса")
        response = await tester.wait_response(timeout=20, description="Геокодирование адреса")
        assert response, "Бот не ответил на адрес"
        
        # 3. Подтверждаем адрес
        if response.reply_markup:
            await asyncio.sleep(1)
            clicked = await tester.click_button(response, "да", "Подтверждение адреса")
            if clicked:
                response = await tester.wait_response(description="Ожидание выбора сегмента")
        
        # 4. Выбираем сегмент ОФИС
        assert response and response.reply_markup, "Нет кнопок выбора сегмента"
        await asyncio.sleep(1)
        clicked = await tester.click_button(response, "офис", "Выбор сегмента ОФИС")
        assert clicked, "Не удалось нажать кнопку Офис"
        
        response = await tester.wait_response(description="Ожидание ввода площади")
        assert response, "Бот не запросил площадь"
        
        # 5. Вводим площадь
        await asyncio.sleep(1)
        await tester.send("200", "Ввод площади 200 м²")
        response = await tester.wait_response(description="Ожидание ввода цены")
        assert response, "Бот не запросил цену"
        tester.assert_contains(response.text, "цен", "Запрос цены")
        
        # 6. Вводим цену
        await asyncio.sleep(1)
        await tester.send("50000000", "Ввод цены 50 млн ₽")
        response = await tester.wait_response(description="Ожидание выбора типа сделки")
        assert response and response.reply_markup, "Бот не предложил тип сделки"
        
        # 7. Выбираем тип сделки - продажа
        await asyncio.sleep(1)
        clicked = await tester.click_button(response, "покупка", "Выбор типа сделки: покупка")
        if not clicked:
            clicked = await tester.click_button(response, "продажа", "Выбор типа сделки: продажа")
        assert clicked, "Не удалось выбрать тип сделки"
        
        # 8. Получаем результат оценки
        response = await tester.wait_response(timeout=30, description="Ожидание результата оценки")
        assert response, "Бот не вернул результат оценки"
        
        # Проверяем результат
        text = response.text or ""
        
        # Ищем ключевые элементы результата
        has_verdict = any(v in text.lower() for v in ["выгодн", "невыгодн", "рассмотр", "profitable", "unprofitable"])
        has_price = "₽" in text
        has_deviation = "%" in text
        
        if has_verdict:
            logger.info(f"   🎯 Найден вердикт в результате")
        if has_price:
            logger.info(f"   💰 Найдена цена в результате")
        if has_deviation:
            logger.info(f"   📊 Найдено отклонение в результате")
        
        tester.assert_contains(text, "офис", "Результат содержит 'офис'")
        
        logger.info("\n" + "="*60)
        logger.info("✅ E2E ОЦЕНКА ОФИСНОГО ЛОТА: УСПЕШНО")
        logger.info("="*60)
        
    finally:
        tester.report.save("e2e_office_evaluation_report.json")


# ====================
# Запуск без pytest
# ====================

async def run_standalone():
    """Запуск тестов без pytest (для отладки)"""
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    
    print("\n" + "🏢"*30)
    print("   E2E ТЕСТЫ ОФИСОВ ЧЕРЕЗ TELEGRAM")
    print("🏢"*30)
    
    # Конфигурация
    api_id = CONFIG.get('telegram_api_id')
    api_hash = CONFIG.get('telegram_api_hash')
    bot_username = CONFIG.get('telegram_bot_username', '@nedvizhka_analys_with_ai_bot')
    
    if not api_id or not api_hash:
        print("❌ Telegram API credentials not configured!")
        print("   Добавьте в config.yaml:")
        print("   telegram_api_id: YOUR_API_ID")
        print("   telegram_api_hash: YOUR_API_HASH")
        return
    
    # Ищем сессию
    session_file = Path(__file__).parent.parent.parent / "bot_data" / "telegram_e2e_session"
    session_string_file = Path(__file__).parent.parent.parent / "bot_data" / "telegram_session_string.txt"
    
    if session_file.with_suffix(".session").exists():
        client = TelegramClient(str(session_file), api_id, api_hash)
    elif session_string_file.exists():
        with open(session_string_file) as f:
            session_string = f.read().strip()
        client = TelegramClient(StringSession(session_string), api_id, api_hash)
    else:
        print("❌ Telegram session not found!")
        print("   Запустите: python scripts/save_telegram_session.py")
        return
    
    await client.start()
    
    try:
        # Получаем бота
        bot = await client.get_entity(bot_username)
        print(f"✅ Подключено к боту: {bot_username}")
        
        # Запускаем тесты
        print("\n" + "="*60)
        print("🧪 Запуск E2E тестов офисов...")
        print("="*60)
        
        # Тест 1: Анализ рынка
        tester1 = OfficeFlowTester(client, bot, "office_market_analysis_standalone")
        
        try:
            # Упрощённый тест - только отправка /market
            await tester1.send("/market", "Команда /market")
            response = await tester1.wait_response(description="Ответ на /market")
            
            if response:
                print(f"\n📥 Ответ бота:\n{response.text[:300]}...")
                tester1.report.save("e2e_office_standalone_report.json")
                print("\n✅ E2E тест офисов выполнен!")
            else:
                print("\n❌ Бот не ответил")
                
        except Exception as e:
            print(f"\n❌ Ошибка: {e}")
            tester1.report.save("e2e_office_standalone_error_report.json")
        
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(run_standalone())
