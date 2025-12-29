#!/usr/bin/env python3
"""Диагностика работы с Google Sheets на production сервере"""

from parser.google_sheets import find_lot_by_uuid, find_analogs_in_sheets_optimized
from googleapiclient.discovery import build
from google.oauth2 import service_account
from parser.config import GSHEET_ID, GSHEET_CREDS_PATH
import logging

logging.basicConfig(level=logging.INFO)

SCOPES = ['https://www.googleapis.com/auth/spreadsheets']
creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
svc = build('sheets', 'v4', credentials=creds)

print("=" * 60)
print("ДИАГНОСТИКА GOOGLE SHEETS")
print("=" * 60)

# Получить UUID лотов
result = svc.spreadsheets().values().get(
    spreadsheetId=GSHEET_ID,
    range='lots_all!R2:R5'
).execute()

uuids = [row[0] for row in result.get('values', []) if row]
print(f"\n📋 Найдено UUID: {len(uuids)}")

for i, uuid in enumerate(uuids, 1):
    print(f"\n{'=' * 60}")
    print(f"ТЕСТ {i}: UUID = {uuid}")
    print('=' * 60)
    
    # Тест 1: Поиск лота
    lot = find_lot_by_uuid(uuid)
    if lot:
        print(f"✅ Лот найден:")
        print(f"   Название: {lot.name[:70]}")
        print(f"   Адрес: {lot.address}")
        print(f"   Площадь: {lot.area} м²")
    else:
        print(f"❌ Лот НЕ найден")
        continue
    
    # Тест 2: Поиск аналогов
    analogs = find_analogs_in_sheets_optimized(uuid, 3.0)
    print(f"\n📊 Аналогов найдено: {len(analogs)}")
    
    if analogs:
        # Группируем по типу
        sale_count = sum(1 for a in analogs if a.type == 'sale')
        rent_count = sum(1 for a in analogs if a.type == 'rent')
        print(f"   Продажа: {sale_count}, Аренда: {rent_count}")
        
        print("\n   Первые 3 аналога:")
        for j, analog in enumerate(analogs[:3], 1):
            print(f"   {j}. {analog.address[:50]}")
            print(f"      {analog.area} м² | {analog.price:,.0f} ₽ | {analog.type}")
            print(f"      lot_uuid: {analog.lot_uuid}")
    else:
        print("   ❌ Аналоги не найдены - ПРОБЛЕМА!")
        
        # Дополнительная диагностика
        print("\n   🔬 Проверяем наличие UUID в таблицах...")
        
        # Проверка cian_sale_all
        result_sale = svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range='cian_sale_all!A:J'
        ).execute()
        sale_rows = result_sale.get('values', [])
        
        found_in_sale = 0
        for row in sale_rows[1:]:  # Пропускаем заголовок
            if len(row) > 8 and str(row[8]).strip() == uuid:
                found_in_sale += 1
        
        # Проверка cian_rent_all
        result_rent = svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range='cian_rent_all!A:J'
        ).execute()
        rent_rows = result_rent.get('values', [])
        
        found_in_rent = 0
        for row in rent_rows[1:]:
            if len(row) > 8 and str(row[8]).strip() == uuid:
                found_in_rent += 1
        
        print(f"   В cian_sale_all: {found_in_sale} строк с UUID {uuid}")
        print(f"   В cian_rent_all: {found_in_rent} строк с UUID {uuid}")
        
        if found_in_sale == 0 and found_in_rent == 0:
            print("   ❗ UUID отсутствует в таблицах аналогов!")

print(f"\n{'=' * 60}")
print("ДИАГНОСТИКА ЗАВЕРШЕНА")
print('=' * 60)
