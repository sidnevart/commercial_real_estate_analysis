#!/usr/bin/env python3
"""
Локальный тест парсера CIAN с видимым браузером (без headless)
"""
import asyncio
import logging
import sys
import os

# Добавляем корневую папку в путь
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)

# Отключаем headless для отладки
os.environ['CIAN_HEADLESS'] = 'false'

from parser.cian_parser_v2 import CianParserV2

def test_cian_parser():
    """Тест парсера CIAN с видимым браузером"""
    print("=" * 60)
    print("🧪 ТЕСТ ПАРСЕРА CIAN (с видимым браузером)")
    print("=" * 60)
    
    # Тестовые данные - адрес с указанием района (как приходит от торгов)
    test_address = "г Москва, муниципальный округ Тверской, ул Тверская, дом 12"
    test_area = 100.0  # м²
    
    print(f"\n📍 Тестовый адрес: {test_address}")
    print(f"📐 Площадь: {test_area} м²")
    
    try:
        print("\n🚀 Инициализация CianParserV2...")
        parser = CianParserV2()
        print("✅ Парсер инициализирован!")
        
        print("\n🔍 Запускаем парсинг CIAN...")
        sale_offers, rent_offers = parser.parse_offers_from_address(
            address=test_address,
            lot_property_category="commercial",
            lot_area=test_area,
            lot_uuid="test_lot_123",
            target_offers=10,  # Минимум для теста
            max_pages=1
        )
        
        print("\n" + "=" * 60)
        print("📊 РЕЗУЛЬТАТЫ:")
        print("=" * 60)
        print(f"🏷️ Найдено объявлений о продаже: {len(sale_offers)}")
        print(f"🏷️ Найдено объявлений об аренде: {len(rent_offers)}")
        
        if sale_offers:
            print("\n📋 Примеры объявлений о продаже:")
            for i, offer in enumerate(sale_offers[:3], 1):
                print(f"  {i}. {offer.address[:50]}... - {offer.price:,.0f} ₽")
        
        if rent_offers:
            print("\n📋 Примеры объявлений об аренде:")
            for i, offer in enumerate(rent_offers[:3], 1):
                print(f"  {i}. {offer.address[:50]}... - {offer.price:,.0f} ₽/мес")
        
        print("\n✅ Тест завершен!")
        
    except Exception as e:
        print(f"\n❌ Ошибка: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        try:
            if 'parser' in locals() and parser.driver:
                input("\n⏸️ Нажмите Enter чтобы закрыть браузер...")
                parser.driver.quit()
        except:
            pass

if __name__ == "__main__":
    test_cian_parser()
