#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_percent_fixed.py
"""
Тест ИСПРАВЛЕННОГО форматирования процентов
"""
import asyncio
import logging
from datetime import datetime
from uuid import uuid4
from core.models import Lot, PropertyClassification

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_real_lot_from_table() -> Lot:
    """Создает лот с РЕАЛЬНЫМИ данными из таблицы (как они есть)"""
    
    lot = Lot(
        id="test_lot",
        name="Тестовый лот с реальными процентами",
        address="Тестовый адрес, Москва",
        coords=None,
        area=200.0,
        price=10_000_000,
        notice_number="21000000000000000000",
        lot_number=1,
        auction_type="Электронный аукцион",
        sale_type="",
        law_reference="",
        application_start=datetime.now(),
        application_end=datetime.now(),
        auction_start=datetime.now(),
        cadastral_number="",
        property_category="Офис",
        ownership_type="",
        auction_step=0.0,
        deposit=0.0,
        recipient="",
        recipient_inn="",
        recipient_kpp="",
        bank_name="",
        bank_bic="",
        bank_account="",
        correspondent_account="",
        auction_url="https://torgi.gov.ru/test",
        uuid=uuid4(),
        district="Центральный"
    )
    
    # Устанавливаем финансовые метрики
    lot.current_price_per_sqm = 50_000
    lot.market_price_per_sqm = 100_000
    lot.market_value = 20_000_000
    lot.capitalization_rub = 10_000_000
    lot.monthly_gap = 100_000
    
    # КЛЮЧЕВОЕ: Значения КАК В ТАБЛИЦЕ (уже проценты)
    lot.annual_yield_percent = 108.4  # 108.4% (не 1.084)
    lot.capitalization_percent = 419.6  # 419.6% (не 4.196)
    
    # Плюсики
    lot.plus_rental = 1
    lot.plus_sale = 1
    lot.plus_count = 2
    
    return lot

async def test_real_percent_formatting():
    """Тестирует форматирование с реальными значениями из таблицы"""
    
    print("=" * 80)
    print("🧪 ТЕСТ ИСПРАВЛЕННОГО ФОРМАТИРОВАНИЯ ПРОЦЕНТОВ")
    print("=" * 80)
    print()
    
    try:
        from bot.message_formatter import MessageFormatter
        
        # Тест с реальными данными из таблицы
        print("📊 РЕАЛЬНЫЕ ДАННЫЕ ИЗ ТАБЛИЦЫ")
        print("-" * 50)
        
        lot = create_real_lot_from_table()
        
        print(f"📋 Исходные данные лота:")
        print(f"   annual_yield_percent = {lot.annual_yield_percent}")
        print(f"   capitalization_percent = {lot.capitalization_percent}")
        print()
        
        message = MessageFormatter.format_lot_analysis(lot, 1)
        
        print("✅ Форматированное сообщение:")
        print()
        
        # Ищем строки с процентами в сообщении
        lines = message.split('\n')
        for line in lines:
            if any(keyword in line for keyword in ['Доходность:', 'Капитализация:', 'Обоснование:', 'доходность', 'капитализация']):
                print(f"   {line}")
        print()
        
        # Проверяем что проценты правильные
        print("🔍 ПРОВЕРКА ПРАВИЛЬНОСТИ:")
        if "108.40%" in message and "419.60%" in message:
            print("✅ Проценты отображаются ПРАВИЛЬНО!")
        else:
            print("❌ Проценты отображаются НЕПРАВИЛЬНО!")
            
        if "1.08%" in message or "4.20%" in message:
            print("❌ НАЙДЕНЫ НЕПРАВИЛЬНЫЕ ПРОЦЕНТЫ (в 100 раз меньше)!")
        else:
            print("✅ Неправильных процентов не найдено")
        
        # Тест граничных случаев
        print("\n📊 ТЕСТ ГРАНИЧНЫХ СЛУЧАЕВ")
        print("-" * 50)
        
        # Малые проценты
        lot.annual_yield_percent = 8.5  # 8.5%
        lot.capitalization_percent = 12.3  # 12.3%
        
        message_small = MessageFormatter.format_lot_analysis(lot, 2)
        
        if "8.50%" in message_small and "12.30%" in message_small:
            print("✅ Малые проценты отображаются правильно: 8.50%, 12.30%")
        else:
            print("❌ Малые проценты отображаются неправильно!")
            
        # Нулевые проценты
        lot.annual_yield_percent = 0
        lot.capitalization_percent = 0
        
        message_zero = MessageFormatter.format_lot_analysis(lot, 3)
        
        if "0.00%" in message_zero:
            print("✅ Нулевые проценты отображаются правильно: 0.00%")
        else:
            print("❌ Нулевые проценты отображаются неправильно!")
        
        print()
        print("🎯 РЕЗУЛЬТАТ ТЕСТА:")
        print("Если все проверки прошли успешно, то форматирование исправлено!")
        
    except Exception as e:
        logger.error(f"Ошибка в тестах: {e}")
        import traceback
        print(f"Трейсбек: {traceback.format_exc()}")

if __name__ == "__main__":
    asyncio.run(test_real_percent_formatting())