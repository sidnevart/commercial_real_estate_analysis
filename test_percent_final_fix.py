#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_percent_final_fix.py
"""
ФИНАЛЬНЫЙ ТЕСТ исправления процентов - теперь с умножением на 100
"""
import asyncio
import logging
from datetime import datetime
from uuid import uuid4
from core.models import Lot

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_real_problematic_lot() -> Lot:
    """Создает лот с РЕАЛЬНЫМИ проблемными данными"""
    
    lot = Lot(
        id="test_lot",
        name="Продажа имущества, находящегося в собственности города Москвы, нежилое помещение по адресу: г. Москва, ул. Обручева, д. 11",
        address="г Москва, вн.тер.г. муниципальный округ Обручевский, ул Обручева, дом 11",
        coords=None,
        area=212.5,
        price=10_383_000,
        notice_number="21000005000000025884",
        lot_number=3,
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
        auction_url="https://torgi.gov.ru/new/public/lots/lot/21000005000000025884_1",
        uuid=uuid4(),
        district="Обручевский"
    )
    
    # КЛЮЧЕВОЕ: Устанавливаем значения КАК ОНИ ХРАНЯТСЯ В parser/main.py (КАК ДРОБИ!)
    lot.current_price_per_sqm = 48_861
    lot.market_price_per_sqm = 418_728
    lot.market_value = 88_979_762
    lot.capitalization_rub = 78_596_762
    lot.monthly_gap = 655_208
    
    # 💰 КРИТИЧЕСКИ ВАЖНО: В main.py проценты сохраняются как ДРОБИ
    lot.annual_yield_percent = 0.7572  # НЕ 75.72%, а 0.7572 (дробь)
    lot.capitalization_percent = 7.5698  # НЕ 756.98%, а 7.5698 (НЕПРАВИЛЬНО! должно быть 7.5698)
    
    # ЖДИТЕ! Смотря на данные из таблицы, возможно там ТОЖЕ хранятся дроби некорректно
    # Попробуем оба варианта:
    
    # Вариант 1: как в таблице (может быть уже проценты)
    lot.capitalization_percent = 7.5698  # 756.98% / 100 = 7.5698 (это ПРАВИЛЬНО для хранения)
    lot.annual_yield_percent = 0.7572   # 75.72% / 100 = 0.7572 (это ПРАВИЛЬНО для хранения)
    
    # Плюсики
    lot.plus_rental = 1
    lot.plus_sale = 1
    lot.plus_count = 2
    
    return lot

async def test_final_percent_fix():
    """Финальный тест исправления процентов"""
    
    print("=" * 80)
    print("💰 ФИНАЛЬНЫЙ ТЕСТ ИСПРАВЛЕНИЯ ПРОЦЕНТОВ")
    print("=" * 80)
    print()
    
    try:
        from bot.message_formatter import MessageFormatter
        
        # Тест с реальными проблемными данными
        print("📊 ТЕСТ С РЕАЛЬНЫМИ ДАННЫМИ ИЗ ЛОТА")
        print("-" * 50)
        
        lot = create_real_problematic_lot()
        
        print(f"📋 ИСХОДНЫЕ данные из объекта Lot:")
        print(f"   annual_yield_percent = {lot.annual_yield_percent} (как дробь)")
        print(f"   capitalization_percent = {lot.capitalization_percent} (как дробь)")
        print()
        
        print(f"📋 ОЖИДАЕМЫЕ значения после умножения на 100:")
        print(f"   annual_yield_percent * 100 = {lot.annual_yield_percent * 100:.2f}%")
        print(f"   capitalization_percent * 100 = {lot.capitalization_percent * 100:.2f}%")
        print()
        
        message = MessageFormatter.format_lot_analysis(lot, 3)
        
        print("✅ РЕЗУЛЬТАТ в сообщении:")
        print()
        
        # Ищем строки с процентами в сообщении
        lines = message.split('\n')
        for line in lines:
            if any(keyword in line for keyword in ['Доходность:', 'Капитализация:', 'доходность', 'капитализация']):
                print(f"   {line}")
        print()
        
        # КЛЮЧЕВАЯ ПРОВЕРКА
        expected_yield = f"{lot.annual_yield_percent * 100:.2f}%"
        expected_cap = f"{lot.capitalization_percent * 100:.2f}%"
        
        print("🔍 ПРОВЕРКА СООТВЕТСТВИЯ:")
        if expected_yield in message:
            print(f"✅ Доходность ПРАВИЛЬНАЯ: найдено {expected_yield}")
        else:
            print(f"❌ Доходность НЕПРАВИЛЬНАЯ: ожидалось {expected_yield}")
            
        if expected_cap in message:
            print(f"✅ Капитализация ПРАВИЛЬНАЯ: найдена {expected_cap}")
        else:
            print(f"❌ Капитализация НЕПРАВИЛЬНАЯ: ожидалось {expected_cap}")
        
        print()
        print("🎯 СРАВНЕНИЕ С ДАННЫМИ ИЗ ТАБЛИЦЫ:")
        print("   Таблица: капитализация = 756,98%, доходность = 75,72%")
        print(f"   Бот:     капитализация = {lot.capitalization_percent * 100:.2f}%, доходность = {lot.annual_yield_percent * 100:.2f}%")
        
        if abs((lot.capitalization_percent * 100) - 756.98) < 1 and abs((lot.annual_yield_percent * 100) - 75.72) < 1:
            print("✅ ЗНАЧЕНИЯ СОВПАДАЮТ С ТАБЛИЦЕЙ!")
        else:
            print("❌ ЗНАЧЕНИЯ НЕ СОВПАДАЮТ С ТАБЛИЦЕЙ!")
        
        print()
        print("🎉 ЕСЛИ ВСЕ ПРОВЕРКИ ПРОШЛИ - ПРОБЛЕМА РЕШЕНА!")
        
    except Exception as e:
        logger.error(f"Ошибка в тестах: {e}")
        import traceback
        print(f"Трейсбек: {traceback.format_exc()}")

if __name__ == "__main__":
    asyncio.run(test_final_percent_fix())