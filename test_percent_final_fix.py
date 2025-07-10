#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_percent_consistency.py
"""
КРИТИЧЕСКИЙ ТЕСТ: Проверка консистентности процентов по всей цепочке
"""
import asyncio
import logging
from parser.google_sheets import find_lot_by_uuid
from bot.message_formatter import MessageFormatter

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def test_percent_consistency():
    """
    СУПЕРВАЖНЫЙ тест: проверяем что проценты одинаковые везде
    """
    print("=" * 80)
    print("🔥 КРИТИЧЕСКИЙ ТЕСТ КОНСИСТЕНТНОСТИ ПРОЦЕНТОВ")
    print("=" * 80)
    print()
    
    # UUID лота для тестирования  
    test_uuid = "9e913126-c2bd-4baa-a73e-ba2dc4411141"
    
    try:
        # 1. Получаем РЕАЛЬНЫЙ лот из системы
        print("1️⃣ ПОЛУЧЕНИЕ ЛОТА ИЗ СИСТЕМЫ")
        print("-" * 50)
        
        lot = find_lot_by_uuid(test_uuid)
        if not lot:
            print("❌ Лот не найден!")
            return
        
        print(f"✅ Лот найден: {lot.name[:50]}...")
        print()
        
        # 2. Проверяем ИСХОДНЫЕ значения в объекте Lot
        print("2️⃣ ИСХОДНЫЕ ЗНАЧЕНИЯ В ОБЪЕКТЕ LOT")
        print("-" * 50)
        
        raw_yield = getattr(lot, 'annual_yield_percent', 0)
        raw_cap = getattr(lot, 'capitalization_percent', 0)
        
        print(f"📊 СЫРЫЕ значения из объекта Lot:")
        print(f"   annual_yield_percent = {raw_yield}")
        print(f"   capitalization_percent = {raw_cap}")
        print()
        
        # 3. Проверяем что происходит в MessageFormatter
        print("3️⃣ ОБРАБОТКА В MESSAGE FORMATTER")
        print("-" * 50)
        
        # Симулируем логику из MessageFormatter
        yield_display = raw_yield * 100  # Что делает MessageFormatter
        cap_display = raw_cap * 100      # Что делает MessageFormatter
        
        print(f"🔄 После обработки в MessageFormatter:")
        print(f"   yield_display = {raw_yield} * 100 = {yield_display:.2f}%")
        print(f"   cap_display = {raw_cap} * 100 = {cap_display:.2f}%")
        print()
        
        # 4. Генерируем реальное сообщение
        print("4️⃣ ГЕНЕРАЦИЯ РЕАЛЬНОГО СООБЩЕНИЯ")
        print("-" * 50)
        
        message = MessageFormatter.format_lot_analysis(lot, 1)
        
        # Извлекаем проценты из сообщения
        import re
        
        yield_match = re.search(r'Доходность:\s*([0-9.,]+)%', message)
        cap_match = re.search(r'Капитализация:.*?\(([0-9.,]+)%\)', message)
        
        if yield_match:
            message_yield = float(yield_match.group(1).replace(',', '.'))
            print(f"📱 Доходность в сообщении: {message_yield}%")
        else:
            print("❌ Доходность в сообщении не найдена!")
            message_yield = None
        
        if cap_match:
            message_cap = float(cap_match.group(1).replace(',', '.'))
            print(f"📱 Капитализация в сообщении: {message_cap}%")
        else:
            print("❌ Капитализация в сообщении не найдена!")
            message_cap = None
        
        print()
        
        # 5. КРИТИЧЕСКАЯ ПРОВЕРКА
        print("5️⃣ КРИТИЧЕСКАЯ ПРОВЕРКА КОНСИСТЕНТНОСТИ")
        print("-" * 50)
        
        # Ожидаемые значения (как в таблице Google Sheets)
        # Если в таблице 6%, то везде должно быть 6%
        expected_yield = 75.72  # Из нашего примера
        expected_cap = 756.98   # Из нашего примера
        
        print(f"🎯 ОЖИДАЕМЫЕ значения (из таблицы):")
        print(f"   Доходность: {expected_yield}%")
        print(f"   Капитализация: {expected_cap}%")
        print()
        
        print(f"🔍 ФАКТИЧЕСКИЕ значения:")
        print(f"   Доходность в MessageFormatter: {yield_display:.2f}%")
        print(f"   Доходность в сообщении: {message_yield}%")
        print(f"   Капитализация в MessageFormatter: {cap_display:.2f}%")
        print(f"   Капитализация в сообщении: {message_cap}%")
        print()
        
        # Проверяем совпадения
        errors = []
        
        if message_yield is not None:
            if abs(yield_display - message_yield) > 0.01:
                errors.append(f"Доходность: MessageFormatter={yield_display:.2f}% ≠ Сообщение={message_yield}%")
        
        if message_cap is not None:
            if abs(cap_display - message_cap) > 0.01:
                errors.append(f"Капитализация: MessageFormatter={cap_display:.2f}% ≠ Сообщение={message_cap}%")
        
        # Проверяем соответствие ожидаемым
        if message_yield is not None and abs(message_yield - expected_yield) > 1.0:
            errors.append(f"Доходность не соответствует ожидаемой: {message_yield}% ≠ {expected_yield}%")
            
        if message_cap is not None and abs(message_cap - expected_cap) > 10.0:
            errors.append(f"Капитализация не соответствует ожидаемой: {message_cap}% ≠ {expected_cap}%")
        
        # ФИНАЛЬНЫЙ ВЕРДИКТ
        print("6️⃣ ФИНАЛЬНЫЙ ВЕРДИКТ")
        print("=" * 50)
        
        if not errors:
            print("✅ ВСЕ ПРОЦЕНТЫ КОНСИСТЕНТНЫ!")
            print("🎉 Значения совпадают во всех компонентах системы")
        else:
            print("❌ НАЙДЕНЫ НЕСООТВЕТСТВИЯ!")
            for error in errors:
                print(f"   • {error}")
            print()
            print("🔧 ТРЕБУЕТСЯ ИСПРАВЛЕНИЕ!")
        
        print()
        print("🔍 Для отладки - фрагмент сообщения с процентами:")
        lines = message.split('\n')
        for line in lines:
            if any(keyword in line for keyword in ['Доходность:', 'Капитализация:', 'доходность', 'капитализация']):
                print(f"   {line}")
        
    except Exception as e:
        logger.error(f"Ошибка в тесте: {e}")
        import traceback
        print(f"Трейсбек: {traceback.format_exc()}")

if __name__ == "__main__":
    asyncio.run(test_percent_consistency())