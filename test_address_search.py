#!/usr/bin/env python3
# filepath: /Users/artemsidnev/Documents/commercial_real_estate/test_address_search.py
"""
Тест поиска объявлений для конкретного адреса
"""
import asyncio
import logging
from bot.analog_search import AnalogSearchService
from bot.message_formatter import MessageFormatter
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

async def test_address_search():
    """Тестируем поиск для конкретного адреса"""
    
    print("=" * 80)
    print("🔍 ТЕСТ ПОИСКА ОБЪЯВЛЕНИЙ ДЛЯ АДРЕСА")
    print("=" * 80)
    print()
    
    # Адрес для тестирования
    test_address = "г Москва, вн.тер.г. муниципальный округ Донской, ул Стасовой, дом 3/27"
    radius_km = 3.0
    
    print(f"📍 Тестируемый адрес: {test_address}")
    print(f"🎯 Радиус поиска: {radius_km} км")
    print()
    
    try:
        # 1. Тест поиска аналогов через сервис
        print("1️⃣ ПОИСК ЧЕРЕЗ AnalogSearchService")
        print("-" * 50)
        
        offers = await AnalogSearchService.find_analogs_for_address(test_address, radius_km)
        
        if offers:
            print(f"✅ Найдено {len(offers)} предложений!")
            print()
            
            # Показываем первые 3 предложения
            for i, offer in enumerate(offers[:3], 1):
                print(f"📊 Предложение {i}:")
                print(f"   Адрес: {offer.address}")
                print(f"   Площадь: {offer.area} м²")
                print(f"   Цена: {offer.price:,.0f} ₽")
                if hasattr(offer, 'distance_to_lot'):
                    print(f"   Расстояние: {offer.distance_to_lot:.2f} км")
                print(f"   URL: {offer.url}")
                print()
            
            # Форматируем список аналогов
            print("2️⃣ ФОРМАТИРОВАННЫЙ СПИСОК")
            print("-" * 50)
            
            analogs_text = MessageFormatter.format_analogs_list(offers)
            print(analogs_text)
            
        else:
            print("❌ Предложения не найдены")
            print()
            print("💡 Возможные причины:")
            print("   • Нет данных в таблицах Google Sheets")
            print("   • Адрес не найден при геокодировании")
            print("   • Нет предложений в радиусе 3 км")
            print("   • Проблемы с парсингом ЦИАН")
        
        # 2. Отладочная информация
        print("\n3️⃣ ОТЛАДОЧНАЯ ИНФОРМАЦИЯ")
        print("-" * 50)
        
        # Тестируем геокодирование адреса
        try:
            from parser.enhanced_geocoding import enhanced_address_search
            
            print(f"🗺️ Тестируем геокодирование адреса...")
            coords = enhanced_address_search(test_address)
            
            if coords:
                print(f"✅ Координаты найдены: {coords['lat']:.6f}, {coords['lon']:.6f}")
            else:
                print("❌ Координаты не найдены")
                
        except Exception as e:
            print(f"❌ Ошибка геокодирования: {e}")
        
        # Проверяем данные в Google Sheets
        try:
            from parser.google_sheets import get_analogs_from_sheets
            
            print(f"\n📊 Проверяем данные в Google Sheets...")
            
            # Пробуем получить данные напрямую из таблиц
            sale_offers = get_analogs_from_sheets("cian_sale_all", test_address, radius_km)
            rent_offers = get_analogs_from_sheets("cian_rent_all", test_address, radius_km)
            
            print(f"   Продажа: {len(sale_offers)} предложений")
            print(f"   Аренда: {len(rent_offers)} предложений")
            
        except Exception as e:
            print(f"❌ Ошибка чтения Google Sheets: {e}")
        
        print("\n🎯 РЕЗУЛЬТАТ ТЕСТА:")
        print("=" * 50)
        
        if offers and len(offers) > 0:
            print("✅ ТЕСТ ПРОШЕЛ УСПЕШНО!")
            print(f"   Найдено предложений: {len(offers)}")
            print("   Система поиска работает корректно")
        else:
            print("❌ ТЕСТ НЕ ПРОШЕЛ")
            print("   Предложения не найдены")
            print("   Требуется диагностика системы")
            
    except Exception as e:
        logger.error(f"Ошибка в тесте: {e}")
        import traceback
        print(f"Трейсбек: {traceback.format_exc()}")

async def test_telegram_command():
    """Тестируем как это будет выглядеть в Telegram"""
    
    print("\n" + "=" * 80)
    print("💬 СИМУЛЯЦИЯ КОМАНДЫ В TELEGRAM")
    print("=" * 80)
    
    test_address = "г Москва, вн.тер.г. муниципальный округ Донской, ул Стасовой, дом 3/27"
    username = "TestUser"
    
    print(f"👤 Пользователь: {username}")
    print(f"💬 Команда: /analogs {test_address}")
    print()
    
    try:
        # Симулируем поиск
        print("🔍 **TestUser** ищет аналоги для: г Москва, вн.тер.г. муниципальный округ Донской, ул Стасовой, дом 3/27")
        print("⏳ Поиск может занять несколько секунд...")
        print()
        
        offers = await AnalogSearchService.find_analogs_for_address(test_address, 3.0)
        
        if offers:
            analogs_text = MessageFormatter.format_analogs_list(offers)
            
            response = (
                f"📊 **Аналоги найдены** (запрос от {username})\n\n"
                f"📍 {test_address}\n\n{analogs_text}"
            )
            
            print("✅ ОТВЕТ БОТА:")
            print("-" * 50)
            print(response)
            
        else:
            response = (
                f"❌ **Аналоги не найдены** (запрос от {username})\n\n"
                f"📍 {test_address}\n\n"
                "**Возможные причины:**\n"
                "• Нет подходящих предложений в радиусе 3 км\n"
                "• Недоступность онлайн-поиска\n"
                "• Слишком специфичный адрес"
            )
            
            print("❌ ОТВЕТ БОТА:")
            print("-" * 50)
            print(response)
        
    except Exception as e:
        error_response = (
            f"❌ **Ошибка поиска** (запрос от {username})\n\n"
            f"📍 {test_address}\n\n"
            "Попробуйте позже или проверьте корректность адреса."
        )
        
        print("💥 ОТВЕТ БОТА (ОШИБКА):")
        print("-" * 50)
        print(error_response)
        print(f"\nТехническая ошибка: {e}")

if __name__ == "__main__":
    asyncio.run(test_address_search())
    asyncio.run(test_telegram_command())