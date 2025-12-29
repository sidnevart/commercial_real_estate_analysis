"""
Простая проверка работы поиска аналогов и лотов
"""
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from parser.google_sheets import find_lot_by_uuid, find_analogs_in_sheets_optimized
from googleapiclient.discovery import build
from google.oauth2 import service_account
from parser.config import GSHEET_ID, GSHEET_CREDS_PATH

# Получить несколько UUID из таблицы
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
svc = build("sheets", "v4", credentials=creds)

print("📋 Получаем UUID из таблицы lots_all...")
result = svc.spreadsheets().values().get(
    spreadsheetId=GSHEET_ID,
    range="lots_all!R2:R10"  # Колонка R - UUID
).execute()

values = result.get('values', [])
uuids = [row[0] for row in values if row and row[0]]

print(f"✅ Найдено {len(uuids)} UUID")
print(f"UUID: {uuids}")

# Проверяем первый UUID
if uuids:
    test_uuid = uuids[0]
    print(f"\n🔍 Тестируем UUID: {test_uuid}")
    
    # Тест 1: Найти лот
    print("\n--- ТЕСТ 1: find_lot_by_uuid ---")
    lot = find_lot_by_uuid(test_uuid)
    if lot:
        print(f"✅ Лот найден:")
        print(f"   UUID: {lot.uuid}")
        print(f"   Название: {lot.name[:80]}...")
        print(f"   Адрес: {lot.address}")
        print(f"   Площадь: {lot.area} м²")
    else:
        print(f"❌ Лот не найден")
    
    # Тест 2: Найти аналоги
    print("\n--- ТЕСТ 2: find_analogs_in_sheets_optimized ---")
    analogs = find_analogs_in_sheets_optimized(test_uuid, radius_km=3.0)
    print(f"Найдено аналогов: {len(analogs)}")
    
    if analogs:
        print("\nПервые 5 аналогов:")
        for i, analog in enumerate(analogs[:5], 1):
            print(f"{i}. {analog.address[:50]}")
            print(f"   Площадь: {analog.area} м²")
            print(f"   Цена: {analog.price:,.0f} ₽")
            print(f"   Тип: {analog.type}")
            print(f"   lot_uuid: {analog.lot_uuid}")
            print(f"   Расстояние: {getattr(analog, 'distance_to_lot', 'N/A')} км")
            print()
    else:
        print("❌ Аналоги не найдены")
        
        # Дополнительная диагностика
        print("\n🔬 Диагностика: проверяем таблицы напрямую")
        
        # Проверяем cian_sale_all
        print("\n--- Проверка cian_sale_all ---")
        result = svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="cian_sale_all!A2:J20"  # Первые 20 строк
        ).execute()
        sale_values = result.get('values', [])
        print(f"Строк в cian_sale_all: {len(sale_values)}")
        
        if sale_values and len(sale_values) > 0:
            print("Первая строка:")
            print(f"  Длина: {len(sale_values[0])}")
            if len(sale_values[0]) > 8:
                print(f"  UUID (колонка 9): {sale_values[0][8]}")
        
        # Проверяем cian_rent_all
        print("\n--- Проверка cian_rent_all ---")
        result = svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="cian_rent_all!A2:J20"
        ).execute()
        rent_values = result.get('values', [])
        print(f"Строк в cian_rent_all: {len(rent_values)}")
        
        if rent_values and len(rent_values) > 0:
            print("Первая строка:")
            print(f"  Длина: {len(rent_values[0])}")
            if len(rent_values[0]) > 8:
                print(f"  UUID (колонка 9): {rent_values[0][8]}")
        
        # Ищем наш UUID в таблицах
        print(f"\n🔍 Ищем UUID {test_uuid} в таблицах...")
        found_in_sale = False
        found_in_rent = False
        
        for i, row in enumerate(sale_values, 2):
            if len(row) > 8 and str(row[8]).strip() == test_uuid:
                found_in_sale = True
                print(f"✅ Найден в cian_sale_all, строка {i}")
                print(f"   Адрес: {row[1] if len(row) > 1 else 'N/A'}")
                print(f"   Площадь: {row[3] if len(row) > 3 else 'N/A'}")
                print(f"   Цена: {row[5] if len(row) > 5 else 'N/A'}")
                break
        
        for i, row in enumerate(rent_values, 2):
            if len(row) > 8 and str(row[8]).strip() == test_uuid:
                found_in_rent = True
                print(f"✅ Найден в cian_rent_all, строка {i}")
                print(f"   Адрес: {row[1] if len(row) > 1 else 'N/A'}")
                print(f"   Площадь: {row[3] if len(row) > 3 else 'N/A'}")
                print(f"   Цена: {row[5] if len(row) > 5 else 'N/A'}")
                break
        
        if not found_in_sale and not found_in_rent:
            print(f"❌ UUID {test_uuid} не найден ни в одной таблице")
            print("Возможно, для этого лота еще не собраны аналоги")
