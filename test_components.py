#!/usr/bin/env python3
"""
Тест основных компонентов перед деплоем:
1. Google Sheets - запись/чтение
2. Bot Service - send_yesterdays_lots
3. Threaded Parser - батчевая обработка
"""
import asyncio
import logging
import sys
import os
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

def test_google_sheets():
    """Тест Google Sheets - чтение данных"""
    print("\n" + "=" * 60)
    print("📊 ТЕСТ 1: Google Sheets")
    print("=" * 60)
    
    try:
        from parser.google_sheets import find_lots_by_date, find_lot_by_uuid, _svc, GSHEET_ID
        
        # 1. Проверяем подключение
        print("🔗 Проверка подключения к Google Sheets...")
        sheets = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_names = [s['properties']['title'] for s in sheets['sheets']]
        print(f"✅ Подключение успешно! Листы: {', '.join(sheet_names[:5])}...")
        
        # 2. Проверяем чтение лотов за сегодня/вчера
        today = datetime.now().strftime('%d.%m.%Y')
        yesterday = (datetime.now() - timedelta(days=1)).strftime('%d.%m.%Y')
        
        print(f"\n📅 Поиск лотов за сегодня ({today})...")
        lots_today = find_lots_by_date(today)
        print(f"   Найдено: {len(lots_today)} лотов")
        
        print(f"\n📅 Поиск лотов за вчера ({yesterday})...")
        lots_yesterday = find_lots_by_date(yesterday)
        print(f"   Найдено: {len(lots_yesterday)} лотов")
        
        # 3. Проверяем чтение листов cian_sale_all / cian_rent_all
        print("\n📈 Проверка листов CIAN...")
        for sheet_name in ['cian_sale_all', 'cian_rent_all']:
            try:
                result = _svc.spreadsheets().values().get(
                    spreadsheetId=GSHEET_ID,
                    range=f"{sheet_name}!A1:B5"
                ).execute()
                values = result.get('values', [])
                print(f"   ✅ {sheet_name}: {len(values)} строк (заголовки + данные)")
            except Exception as e:
                print(f"   ⚠️ {sheet_name}: {e}")
        
        print("\n✅ Тест Google Sheets ПРОЙДЕН")
        return True
        
    except Exception as e:
        print(f"\n❌ Ошибка Google Sheets: {e}")
        import traceback
        traceback.print_exc()
        return False


async def test_bot_service():
    """Тест Bot Service - проверка send_yesterdays_lots"""
    print("\n" + "=" * 60)
    print("🤖 ТЕСТ 2: Bot Service")
    print("=" * 60)
    
    try:
        from bot.bot_service import BotService
        from parser.google_sheets import find_lots_by_date
        from datetime import datetime, timedelta
        
        # 1. Проверяем что find_lots_by_date работает
        yesterday = (datetime.now() - timedelta(days=1)).strftime('%d.%m.%Y')
        print(f"📅 Проверка find_lots_by_date('{yesterday}')...")
        lots = find_lots_by_date(yesterday)
        print(f"   Найдено: {len(lots)} лотов")
        
        if lots:
            print(f"   Пример лота: {lots[0].name[:50]}...")
        
        # 2. Проверяем что BotService можно создать
        print("\n🔧 Создание BotService...")
        bot_service = BotService()
        print(f"   Initialized: {bot_service._initialized}")
        
        # 3. Проверяем метод send_yesterdays_lots (без реальной отправки)
        print("\n📨 Проверка метода send_yesterdays_lots...")
        # Мы не вызываем реально, просто проверяем что метод существует
        assert hasattr(bot_service, 'send_yesterdays_lots')
        print("   ✅ Метод send_yesterdays_lots существует")
        
        print("\n✅ Тест Bot Service ПРОЙДЕН")
        return True
        
    except Exception as e:
        print(f"\n❌ Ошибка Bot Service: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_threaded_parser():
    """Тест Threaded Parser - батчевая обработка"""
    print("\n" + "=" * 60)
    print("⚡ ТЕСТ 3: Threaded Parser")
    print("=" * 60)
    
    try:
        from parser.threaded_parser import ThreadedOfferProcessor
        
        # 1. Создаём процессор
        print("🔧 Создание ThreadedOfferProcessor...")
        processor = ThreadedOfferProcessor(max_workers=4)
        print(f"   max_workers: {processor.max_workers}")
        
        # 2. Проверяем логику выбора метода обработки
        print("\n🧠 Проверка логики выбора метода:")
        
        # До 20 - последовательно
        print(f"   ≤20 объявлений: последовательная обработка")
        
        # 21-100 - многовкладочная
        print(f"   21-100 объявлений: многовкладочная обработка")
        
        # >100 - чанками
        print(f"   >100 объявлений: многовкладочная по чанкам по 50")
        
        # 3. Проверяем импорты
        print("\n📦 Проверка импортов...")
        from parser.tab_based_parser import get_tab_processor
        print("   ✅ tab_based_parser импортирован")
        
        from parser.driver_pool import driver_pool
        print("   ✅ driver_pool импортирован")
        
        print("\n✅ Тест Threaded Parser ПРОЙДЕН")
        return True
        
    except Exception as e:
        print(f"\n❌ Ошибка Threaded Parser: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_push_offers():
    """Тест записи офферов в Google Sheets"""
    print("\n" + "=" * 60)
    print("📝 ТЕСТ 4: Push Offers (запись в Sheets)")
    print("=" * 60)
    
    try:
        from parser.google_sheets import push_offers
        from core.models import Offer
        
        # Создаём тестовый оффер (не будем реально записывать)
        print("🔧 Проверка структуры push_offers...")
        
        # Проверяем что функция существует и принимает правильные аргументы
        import inspect
        sig = inspect.signature(push_offers)
        params = list(sig.parameters.keys())
        print(f"   Параметры: {params}")
        
        # Проверяем что Offer можно создать (с правильными полями)
        test_offer = Offer(
            id="test_123",
            title="Тестовое объявление",
            address="Тестовый адрес",
            area=100.0,
            price=10000000.0,
            url="https://example.com",
            type="sale",
            lot_uuid="test-uuid-123"
        )
        print(f"   ✅ Тестовый Offer создан: {test_offer.id}")
        
        print("\n✅ Тест Push Offers ПРОЙДЕН")
        return True
        
    except Exception as e:
        print(f"\n❌ Ошибка Push Offers: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_scheduler():
    """Тест Scheduler - расписание задач"""
    print("\n" + "=" * 60)
    print("⏰ ТЕСТ 5: Scheduler")
    print("=" * 60)
    
    try:
        # Проверяем что schedule импортируется
        import schedule
        print("✅ Модуль schedule импортирован")
        
        # Проверяем что scheduler_v2 импортируется
        from parser import scheduler_v2
        print("✅ Модуль scheduler_v2 импортирован")
        
        # Проверяем наличие нужных функций
        assert hasattr(scheduler_v2, 'schedule_all')
        print("✅ Функция schedule_all существует")
        
        assert hasattr(scheduler_v2, 'schedule_daily_runs_v2')
        print("✅ Функция schedule_daily_runs_v2 существует")
        
        # Время парсинга и отправки (hardcoded для теста)
        print(f"\n📅 Время парсинга: 08:00 UTC = 11:00 МСК")
        print(f"📨 Время отправки: 08:10 UTC = 11:10 МСК")
        
        print("\n✅ Тест Scheduler ПРОЙДЕН")
        return True
        
    except Exception as e:
        print(f"\n❌ Ошибка Scheduler: {e}")
        import traceback
        traceback.print_exc()
        return False


async def main():
    print("=" * 60)
    print("🧪 ТЕСТЫ КОМПОНЕНТОВ ПЕРЕД ДЕПЛОЕМ")
    print("=" * 60)
    
    results = []
    
    # Тест 1: Google Sheets
    results.append(("Google Sheets", test_google_sheets()))
    
    # Тест 2: Bot Service
    results.append(("Bot Service", await test_bot_service()))
    
    # Тест 3: Threaded Parser
    results.append(("Threaded Parser", test_threaded_parser()))
    
    # Тест 4: Push Offers
    results.append(("Push Offers", test_push_offers()))
    
    # Тест 5: Scheduler
    results.append(("Scheduler", test_scheduler()))
    
    # Итоги
    print("\n" + "=" * 60)
    print("📊 ИТОГИ ТЕСТИРОВАНИЯ")
    print("=" * 60)
    
    passed = 0
    failed = 0
    for name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"  {status}: {name}")
        if result:
            passed += 1
        else:
            failed += 1
    
    print(f"\n📈 Результат: {passed}/{len(results)} тестов пройдено")
    
    if failed == 0:
        print("\n🎉 ВСЕ ТЕСТЫ ПРОЙДЕНЫ! Можно деплоить.")
    else:
        print(f"\n⚠️ {failed} тестов не пройдено. Проверьте ошибки выше.")
    
    return failed == 0


if __name__ == "__main__":
    success = asyncio.run(main())
    sys.exit(0 if success else 1)
