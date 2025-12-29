#!/usr/bin/env python3
"""
Полная диагностика записи и чтения аналогов из Google Sheets
"""
import sys
import logging
from core.models import Offer
from parser.google_sheets import push_offers, find_analogs_in_sheets_optimized, find_lot_by_uuid
from googleapiclient.discovery import build
from google.oauth2 import service_account
from parser.config import GSHEET_ID, GSHEET_CREDS_PATH
import uuid

logging.basicConfig(level=logging.INFO, format='%(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

SCOPES = ['https://www.googleapis.com/auth/spreadsheets']
creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
svc = build('sheets', 'v4', credentials=creds)

print("=" * 80)
print("ТЕСТ: ЗАПИСЬ И ЧТЕНИЕ АНАЛОГОВ")
print("=" * 80)

# Шаг 1: Получить реальный UUID лота
print("\n📋 Шаг 1: Получение реального UUID лота из lots_all")
result = svc.spreadsheets().values().get(
    spreadsheetId=GSHEET_ID,
    range='lots_all!R2:R2'
).execute()

values = result.get('values', [])
if not values or not values[0]:
    print("❌ Не удалось получить UUID из lots_all")
    sys.exit(1)

test_lot_uuid = values[0][0]
print(f"✅ Используем UUID: {test_lot_uuid}")

# Проверяем что лот существует
lot = find_lot_by_uuid(test_lot_uuid)
if not lot:
    print(f"❌ Лот с UUID {test_lot_uuid} не найден")
    sys.exit(1)

print(f"✅ Лот найден: {lot.name[:60]}...")
print(f"   Адрес: {lot.address}")

# Шаг 2: Проверить текущее состояние таблиц
print("\n📊 Шаг 2: Проверка текущего состояния таблиц")

for sheet_name in ['cian_sale_all', 'cian_rent_all']:
    result = svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f'{sheet_name}!A:J'
    ).execute()
    
    data = result.get('values', [])
    total_rows = len(data) - 1 if len(data) > 1 else 0
    
    # Ищем строки с нашим UUID
    matching_rows = 0
    if len(data) > 1:
        for row in data[1:]:
            if len(row) > 8 and str(row[8]).strip() == test_lot_uuid:
                matching_rows += 1
    
    print(f"   {sheet_name}: {total_rows} строк, {matching_rows} с UUID {test_lot_uuid[:8]}...")

# Шаг 3: Создать тестовые объявления
print("\n🧪 Шаг 3: Создание тестовых объявлений")

test_offers_sale = [
    Offer(
        id=f"test_sale_{uuid.uuid4().hex[:8]}",
        title="Тестовое объявление о продаже 1",
        address="Москва, Тестовая улица, 1",
        area=100.5,
        price=15000000,
        url="https://test.com/1",
        type="sale",
        lot_uuid=test_lot_uuid
    ),
    Offer(
        id=f"test_sale_{uuid.uuid4().hex[:8]}",
        title="Тестовое объявление о продаже 2",
        address="Москва, Тестовая улица, 2",
        area=150.0,
        price=20000000,
        url="https://test.com/2",
        type="sale",
        lot_uuid=test_lot_uuid
    )
]

test_offers_rent = [
    Offer(
        id=f"test_rent_{uuid.uuid4().hex[:8]}",
        title="Тестовое объявление об аренде 1",
        address="Москва, Тестовая улица, 10",
        area=80.0,
        price=200000,
        url="https://test.com/10",
        type="rent",
        lot_uuid=test_lot_uuid
    ),
    Offer(
        id=f"test_rent_{uuid.uuid4().hex[:8]}",
        title="Тестовое объявление об аренде 2",
        address="Москва, Тестовая улица, 11",
        area=120.0,
        price=300000,
        url="https://test.com/11",
        type="rent",
        lot_uuid=test_lot_uuid
    )
]

# Добавляем дополнительные поля
for offer in test_offers_sale + test_offers_rent:
    offer.district = "Тестовый район"
    offer.price_per_sqm = offer.price / offer.area if offer.area > 0 else 0
    offer.distance_to_lot = 1.5

print(f"✅ Создано {len(test_offers_sale)} тестовых объявлений о продаже")
print(f"✅ Создано {len(test_offers_rent)} тестовых объявлений об аренде")

# Шаг 4: Записать в таблицы
print("\n💾 Шаг 4: Запись тестовых объявлений в таблицы")

try:
    print("   Записываем в cian_sale_all...")
    push_offers("cian_sale_all", test_offers_sale)
    print("   ✅ Запись в cian_sale_all успешна")
except Exception as e:
    print(f"   ❌ Ошибка записи в cian_sale_all: {e}")
    import traceback
    traceback.print_exc()

try:
    print("   Записываем в cian_rent_all...")
    push_offers("cian_rent_all", test_offers_rent)
    print("   ✅ Запись в cian_rent_all успешна")
except Exception as e:
    print(f"   ❌ Ошибка записи в cian_rent_all: {e}")
    import traceback
    traceback.print_exc()

# Шаг 5: Проверить что данные записались
print("\n🔍 Шаг 5: Проверка записанных данных")

for sheet_name in ['cian_sale_all', 'cian_rent_all']:
    result = svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f'{sheet_name}!A:J'
    ).execute()
    
    data = result.get('values', [])
    
    # Ищем наши тестовые ID
    found_ids = []
    test_ids = [o.id for o in (test_offers_sale if 'sale' in sheet_name else test_offers_rent)]
    
    if len(data) > 1:
        for row in data[1:]:
            if len(row) > 9 and row[9] in test_ids:
                found_ids.append(row[9])
                print(f"   ✅ Найден ID={row[9][:20]}")
                if len(row) > 8:
                    print(f"      UUID в колонке I: {row[8][:20] if row[8] else 'ПУСТО!'}")
    
    print(f"   {sheet_name}: найдено {len(found_ids)} из {len(test_ids)} тестовых объявлений")

# Шаг 6: Попробовать найти аналоги через API
print("\n🔎 Шаг 6: Поиск аналогов через find_analogs_in_sheets_optimized")

analogs = find_analogs_in_sheets_optimized(test_lot_uuid, radius_km=10.0)
print(f"Найдено аналогов: {len(analogs)}")

if analogs:
    print("\nПервые 5 аналогов:")
    for i, analog in enumerate(analogs[:5], 1):
        print(f"{i}. {analog.address[:50]}")
        print(f"   ID: {analog.id}")
        print(f"   Площадь: {analog.area} м²")
        print(f"   Цена: {analog.price:,.0f} ₽")
        print(f"   Тип: {analog.type}")
        print(f"   lot_uuid: {analog.lot_uuid}")
        print()
else:
    print("❌ Аналоги не найдены через API")

# Шаг 7: Прямая проверка колонки I
print("\n🔬 Шаг 7: Прямая проверка колонки I (UUID лота)")

for sheet_name in ['cian_sale_all', 'cian_rent_all']:
    result = svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f'{sheet_name}!I:I'
    ).execute()
    
    column_i = result.get('values', [])
    print(f"\n{sheet_name}, колонка I:")
    print(f"   Всего значений: {len(column_i)}")
    
    if len(column_i) > 0:
        print(f"   Заголовок (I1): {column_i[0][0] if column_i[0] else 'ПУСТО'}")
    
    # Считаем непустые UUID
    non_empty = 0
    matching_uuid = 0
    
    for i, row in enumerate(column_i[1:], 2):
        if row and row[0]:
            non_empty += 1
            if str(row[0]).strip() == test_lot_uuid:
                matching_uuid += 1
                if matching_uuid <= 3:
                    print(f"   Строка {i}: UUID = {row[0][:20]}... ✅")
    
    print(f"   Непустых UUID: {non_empty}")
    print(f"   Совпадающих с тестовым: {matching_uuid}")

print("\n" + "=" * 80)
print("ТЕСТ ЗАВЕРШЕН")
print("=" * 80)
