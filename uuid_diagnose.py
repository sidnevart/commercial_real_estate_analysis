#!/usr/bin/env python3
"""
Тест извлечения данных лота для проверки корректности финансовых показателей
"""
import asyncio
import logging
from parser.google_sheets import find_lot_by_uuid, _svc, GSHEET_ID
from bot.message_formatter import MessageFormatter

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def test_lot_data_extraction():
    """Тестирует извлечение данных для конкретного UUID лота"""
    
    test_uuid = "c2774a73-9091-42c7-86ec-6d65f40e0f50"
    
    print("=" * 80)
    print(f"🧪 ТЕСТ ИЗВЛЕЧЕНИЯ ДАННЫХ ЛОТА")
    print(f"UUID: {test_uuid}")
    print("=" * 80)
    
    try:
        # 1. Получаем RAW данные напрямую из Google Sheets
        print("\n1️⃣ RAW данные из Google Sheets:")
        print("-" * 50)
        
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="lots_all!A2:AC1000"
        ).execute()
        
        values = result.get('values', [])
        raw_row = None
        
        for row in values:
            if len(row) > 17 and row[17] == test_uuid:
                raw_row = row
                break
        
        if not raw_row:
            print(f"❌ Лот с UUID {test_uuid} не найден в таблице")
            return
        
        # Показываем RAW данные из Excel
        column_names = [
            "№", "Название", "Адрес", "Район", "Категория", "Площадь", 
            "Текущая ставка ₽/м²", "Рыночная ставка ₽/м²", "Общая стоимость (торги)", 
            "Общая стоимость (рыночная)", "Капитализация ₽", "Капитализация %", 
            "ГАП (рыночный) ₽/мес", "Доходность (рыночная) %", "Аукцион", 
            "Документ", "URL аукциона", "UUID", "Категория размера", 
            "Наличие подвала", "Верхний этаж", "Найдено предл. продажи", 
            "Найдено предл. аренды", "Отфильтровано предл. продажи", 
            "Отфильтровано предл. аренды", "Плюсик за аренду", 
            "Плюсик за продажу", "Всего плюсиков", "Статус"
        ]
        
        # Показываем ключевые поля
        key_fields = {
            "Название": raw_row[1] if len(raw_row) > 1 else "НЕТ",
            "Адрес": raw_row[2] if len(raw_row) > 2 else "НЕТ", 
            "Площадь": raw_row[5] if len(raw_row) > 5 else "НЕТ",
            "Текущая ставка ₽/м²": raw_row[6] if len(raw_row) > 6 else "НЕТ",
            "Рыночная ставка ₽/м²": raw_row[7] if len(raw_row) > 7 else "НЕТ",
            "Общая стоимость (торги)": raw_row[8] if len(raw_row) > 8 else "НЕТ",
            "Общая стоимость (рыночная)": raw_row[9] if len(raw_row) > 9 else "НЕТ",
            "Капитализация ₽": raw_row[10] if len(raw_row) > 10 else "НЕТ",
            "Капитализация %": raw_row[11] if len(raw_row) > 11 else "НЕТ",
            "ГАП (рыночный) ₽/мес": raw_row[12] if len(raw_row) > 12 else "НЕТ",
            "Доходность (рыночная) %": raw_row[13] if len(raw_row) > 13 else "НЕТ",
            "Плюсик за аренду": raw_row[25] if len(raw_row) > 25 else "НЕТ",
            "Плюсик за продажу": raw_row[26] if len(raw_row) > 26 else "НЕТ",
            "Всего плюсиков": raw_row[27] if len(raw_row) > 27 else "НЕТ",
        }
        
        for field, value in key_fields.items():
            print(f"   {field}: {value}")
        
        # 2. Получаем данные через find_lot_by_uuid
        print("\n2️⃣ Данные через find_lot_by_uuid:")
        print("-" * 50)
        
        lot = find_lot_by_uuid(test_uuid)
        
        if not lot:
            print(f"❌ Лот не найден через find_lot_by_uuid")
            return
        
        # Показываем обработанные данные
        parsed_data = {
            "ID": lot.id,
            "Название": lot.name,
            "Адрес": lot.address,
            "Площадь": lot.area,
            "Цена": lot.price,
            "current_price_per_sqm": getattr(lot, 'current_price_per_sqm', 'НЕТ'),
            "market_price_per_sqm": getattr(lot, 'market_price_per_sqm', 'НЕТ'),
            "market_value": getattr(lot, 'market_value', 'НЕТ'),
            "capitalization_rub": getattr(lot, 'capitalization_rub', 'НЕТ'),
            "capitalization_percent": getattr(lot, 'capitalization_percent', 'НЕТ'),
            "monthly_gap": getattr(lot, 'monthly_gap', 'НЕТ'),
            "annual_yield_percent": getattr(lot, 'annual_yield_percent', 'НЕТ'),
            "plus_rental": getattr(lot, 'plus_rental', 'НЕТ'),
            "plus_sale": getattr(lot, 'plus_sale', 'НЕТ'),
            "plus_count": getattr(lot, 'plus_count', 'НЕТ'),
        }
        
        for field, value in parsed_data.items():
            print(f"   {field}: {value}")
        
        # 3. Сравнение RAW и обработанных данных
        print("\n3️⃣ Сравнение RAW vs Обработанные:")
        print("-" * 50)
        
        def safe_float_parse(value):
            """Парсит значение так же, как в коде"""
            if not value:
                return 0.0
            try:
                import re
                clean_value = re.sub(r'[^0-9.,]', '', str(value))
                clean_value = clean_value.replace(',', '.')
                if clean_value.count('.') > 1:
                    parts = clean_value.split('.')
                    clean_value = ''.join(parts[:-1]) + '.' + parts[-1]
                return float(clean_value) if clean_value else 0.0
            except:
                return 0.0
        
        comparisons = [
            ("Площадь", raw_row[5] if len(raw_row) > 5 else "НЕТ", lot.area),
            ("Текущая ставка ₽/м²", raw_row[6] if len(raw_row) > 6 else "НЕТ", getattr(lot, 'current_price_per_sqm', 'НЕТ')),
            ("Рыночная ставка ₽/м²", raw_row[7] if len(raw_row) > 7 else "НЕТ", getattr(lot, 'market_price_per_sqm', 'НЕТ')),
            ("Общая стоимость (торги)", raw_row[8] if len(raw_row) > 8 else "НЕТ", lot.price),
            ("Общая стоимость (рыночная)", raw_row[9] if len(raw_row) > 9 else "НЕТ", getattr(lot, 'market_value', 'НЕТ')),
            ("Капитализация ₽", raw_row[10] if len(raw_row) > 10 else "НЕТ", getattr(lot, 'capitalization_rub', 'НЕТ')),
            ("Капитализация %", raw_row[11] if len(raw_row) > 11 else "НЕТ", getattr(lot, 'capitalization_percent', 'НЕТ')),
            ("ГАП ₽/мес", raw_row[12] if len(raw_row) > 12 else "НЕТ", getattr(lot, 'monthly_gap', 'НЕТ')),
            ("Доходность %", raw_row[13] if len(raw_row) > 13 else "НЕТ", getattr(lot, 'annual_yield_percent', 'НЕТ')),
            ("Плюсиков", raw_row[27] if len(raw_row) > 27 else "НЕТ", getattr(lot, 'plus_count', 'НЕТ')),
        ]
        
        all_correct = True
        for field, raw_val, parsed_val in comparisons:
            raw_parsed = safe_float_parse(raw_val) if raw_val != "НЕТ" else "НЕТ"
            
            if raw_val == "НЕТ" and parsed_val == "НЕТ":
                status = "✅ ОК (оба НЕТ)"
            elif raw_val != "НЕТ" and parsed_val != "НЕТ":
                if abs(raw_parsed - parsed_val) < 0.01:  # Погрешность для float
                    status = "✅ ОК"
                else:
                    status = f"❌ РАЗНЫЕ ({raw_parsed} vs {parsed_val})"
                    all_correct = False
            else:
                status = f"❌ ОДИН НЕТ ({raw_val} vs {parsed_val})"
                all_correct = False
            
            print(f"   {field}: RAW='{raw_val}' | Parsed='{parsed_val}' | {status}")
        
        # 4. Генерируем сообщение бота
        print("\n4️⃣ Сообщение бота:")
        print("-" * 50)
        
        bot_message = MessageFormatter.format_lot_analysis(lot)
        print(bot_message)
        
        # 5. Резюме
        print("\n5️⃣ Резюме:")
        print("-" * 50)
        
        if all_correct:
            print("✅ ВСЕ ДАННЫЕ КОРРЕКТНО ИЗВЛЕЧЕНЫ ИЗ EXCEL!")
        else:
            print("❌ ЕСТЬ ПРОБЛЕМЫ С ИЗВЛЕЧЕНИЕМ ДАННЫХ!")
            print("💡 Нужно проверить парсинг в функции find_lot_by_uuid")
        
        # 6. Проверка аналогов
        print("\n6️⃣ Проверка наличия аналогов:")
        print("-" * 50)
        
        from parser.google_sheets import find_analogs_in_sheets_optimized
        analogs = find_analogs_in_sheets_optimized(test_uuid)
        
        print(f"📊 Найдено аналогов в базе: {len(analogs)}")
        if analogs:
            for i, analog in enumerate(analogs[:3], 1):
                print(f"   {i}. {analog.address[:40]}... - {analog.price:,.0f} ₽ ({analog.type})")
        else:
            print("❌ Аналоги не найдены")
            
            # Проверяем почему
            for sheet_name in ["cian_sale_all", "cian_rent_all"]:
                result = _svc.spreadsheets().values().get(
                    spreadsheetId=GSHEET_ID,
                    range=f"{sheet_name}!A:J"
                ).execute()
                
                values = result.get('values', [])
                found_count = 0
                
                for row in values[1:]:
                    if len(row) > 8 and str(row[8]) == test_uuid:
                        found_count += 1
                
                print(f"   {sheet_name}: {found_count} записей с UUID {test_uuid}")
        
    except Exception as e:
        logger.error(f"Ошибка при тестировании: {e}")
        print(f"❌ ОШИБКА: {e}")

if __name__ == "__main__":
    asyncio.run(test_lot_data_extraction())