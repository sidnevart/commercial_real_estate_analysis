# test_google_sheets.py
import logging
from uuid import uuid4
from core.models import Lot, Offer, PropertyClassification
from datetime import datetime

# Настройка логирования
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")

def create_test_lots():
    """Создает тестовые лоты"""
    lots = []
    
    for i in range(3):
        lot = Lot(
            id=f"test_lot_{i+1}",
            name=f"Тестовый лот {i+1}",
            address=f"Москва, ул. Тестовая, д. {i+1}",
            coords=None,
            area=100.0 + i * 50,
            price=1000000 + i * 500000,
            notice_number=f"TEST_{i+1}",
            lot_number=i+1,
            auction_type="Тестовые торги",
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
            auction_url=f"http://test.ru/lot_{i+1}",
            uuid=uuid4(),
            district=f"Тестовый район {i+1}"
        )
        
        # Добавляем метрики
        lot.current_price_per_sqm = lot.price / lot.area
        lot.market_price_per_sqm = lot.current_price_per_sqm * 1.2
        lot.market_value = lot.market_price_per_sqm * lot.area
        lot.capitalization_rub = lot.market_value - lot.price
        lot.capitalization_percent = lot.capitalization_rub / lot.price
        lot.monthly_gap = 50000 + i * 10000
        lot.annual_yield_percent = 0.08 + i * 0.02
        
        # Счетчики
        lot.sale_offers_count = i + 1
        lot.rent_offers_count = i + 2
        lot.filtered_sale_offers_count = i
        lot.filtered_rent_offers_count = i + 1
        
        # Плюсики
        lot.plus_rental = 1 if i > 0 else 0
        lot.plus_sale = 1 if i > 1 else 0
        lot.plus_count = lot.plus_rental + lot.plus_sale
        lot.status = "good" if lot.plus_count > 0 else "poor"
        
        lots.append(lot)
    
    return lots

def create_test_offers(lot_uuids):
    """Создает тестовые объявления"""
    sale_offers = []
    rent_offers = []
    
    for i, lot_uuid in enumerate(lot_uuids):
        # Создаем объявления о продаже
        for j in range(2):
            offer = Offer(
                id=f"sale_{i}_{j}",
                address=f"Москва, ул. Продажная, д. {i+1}к{j+1}",
                area=90.0 + j * 20,
                price=800000 + j * 200000,
                url=f"https://cian.ru/sale/{i}_{j}",
                type="sale",
                lot_uuid=str(lot_uuid)
            )
            offer.district = f"Тестовый район {i+1}"
            offer.distance_to_lot = 0.5 + j * 0.3
            offer.price_per_sqm = offer.price / offer.area
            sale_offers.append(offer)
        
        # Создаем объявления об аренде
        for j in range(3):
            offer = Offer(
                id=f"rent_{i}_{j}",
                address=f"Москва, ул. Арендная, д. {i+1}к{j+1}",
                area=85.0 + j * 15,
                price=40000 + j * 5000,
                url=f"https://cian.ru/rent/{i}_{j}",
                type="rent",
                lot_uuid=str(lot_uuid)
            )
            offer.district = f"Тестовый район {i+1}"
            offer.distance_to_lot = 0.2 + j * 0.4
            offer.price_per_sqm = offer.price / offer.area
            rent_offers.append(offer)
    
    return sale_offers, rent_offers

def test_data_structure():
    """Тестирует структуру данных"""
    print("🧪 ТЕСТ СТРУКТУРЫ ДАННЫХ")
    print("=" * 50)
    
    # Создаем тестовые данные
    lots = create_test_lots()
    lot_uuids = [lot.uuid for lot in lots]
    sale_offers, rent_offers = create_test_offers(lot_uuids)
    
    print(f"📊 Создано лотов: {len(lots)}")
    print(f"📊 Создано объявлений о продаже: {len(sale_offers)}")
    print(f"📊 Создано объявлений об аренде: {len(rent_offers)}")
    
    # Проверяем структуру лотов
    print("\n🏢 СТРУКТУРА ЛОТОВ:")
    for i, lot in enumerate(lots):
        print(f"Лот {i+1}: {lot.name}")
        print(f"  UUID: {lot.uuid}")
        print(f"  Адрес: {lot.address}")
        print(f"  Район: {lot.district}")
        print(f"  Площадь: {lot.area} м²")
        print(f"  Цена: {lot.price:,} ₽")
        print(f"  Доходность: {lot.annual_yield_percent*100:.1f}%")
        print(f"  Плюсиков: {lot.plus_count}")
        print()
    
    # Проверяем структуру объявлений
    print("🏪 СТРУКТУРА ОБЪЯВЛЕНИЙ О ПРОДАЖЕ:")
    for i, offer in enumerate(sale_offers[:3]):  # Показываем первые 3
        print(f"Объявление {i+1}: ID={offer.id}")
        print(f"  Лот UUID: {offer.lot_uuid}")
        print(f"  Адрес: {offer.address}")
        print(f"  Район: {offer.district}")
        print(f"  Площадь: {offer.area} м²")
        print(f"  Цена: {offer.price:,} ₽")
        print(f"  Цена за м²: {offer.price_per_sqm:,.0f} ₽/м²")
        print(f"  Расстояние: {offer.distance_to_lot} км")
        print()
    
    print("🏠 СТРУКТУРА ОБЪЯВЛЕНИЙ ОБ АРЕНДЕ:")
    for i, offer in enumerate(rent_offers[:3]):  # Показываем первые 3
        print(f"Объявление {i+1}: ID={offer.id}")
        print(f"  Лот UUID: {offer.lot_uuid}")
        print(f"  Адрес: {offer.address}")
        print(f"  Район: {offer.district}")
        print(f"  Площадь: {offer.area} м²")
        print(f"  Цена: {offer.price:,} ₽")
        print(f"  Цена за м²: {offer.price_per_sqm:,.0f} ₽/м²")
        print(f"  Расстояние: {offer.distance_to_lot} км")
        print()
    
    return lots, sale_offers, rent_offers

def test_table_rows():
    """Тестирует формирование строк для таблиц"""
    print("📝 ТЕСТ ФОРМИРОВАНИЯ СТРОК ДЛЯ ТАБЛИЦ")
    print("=" * 50)
    
    lots, sale_offers, rent_offers = test_data_structure()
    
    # Тестируем формирование строк для лотов
    print("\n🏢 СТРОКИ ДЛЯ ТАБЛИЦЫ ЛОТОВ:")
    for i, lot in enumerate(lots):
        row = [
            i + 1,  # №
            lot.name,  # Название
            lot.address,  # Адрес
            lot.district,  # Район
            lot.property_category,  # Категория
            lot.area,  # Площадь
            lot.current_price_per_sqm,  # Текущая ставка
            lot.market_price_per_sqm,  # Рыночная ставка
            lot.price,  # Общая стоимость (торги)
            lot.market_value,  # Общая стоимость (рыночная)
            lot.capitalization_rub,  # Капитализация ₽
            lot.capitalization_percent,  # Капитализация %
            lot.monthly_gap,  # ГАП
            lot.annual_yield_percent,  # Доходность
            lot.auction_type,  # Аукцион
            lot.notice_number,  # Документ
            lot.auction_url,  # URL
            str(lot.uuid),  # UUID
            "",  # Категория размера
            "Нет",  # Подвал
            "Нет",  # Верхний этаж
            lot.sale_offers_count,  # Найдено продажи
            lot.rent_offers_count,  # Найдено аренды
            lot.filtered_sale_offers_count,  # Отфильтровано продажи
            lot.filtered_rent_offers_count,  # Отфильтровано аренды
            lot.plus_rental,  # Плюс аренда
            lot.plus_sale,  # Плюс продажа
            lot.plus_count,  # Всего плюсов
            lot.status  # Статус
        ]
        
        print(f"Строка {i+1}:")
        print(f"  A (№): {row[0]}")
        print(f"  B (Название): {row[1]}")
        print(f"  C (Адрес): {row[2]}")
        print(f"  D (Район): {row[3]}")
        print(f"  E (Категория): {row[4]}")
        print(f"  F (Площадь): {row[5]} м²")
        print(f"  R (UUID): {row[17]}")
        print(f"  Z (Плюс аренда): {row[25]}")
        print(f"  AA (Плюс продажа): {row[26]}")
        print(f"  AB (Всего плюсов): {row[27]}")
        print()
    
    # Тестируем формирование строк для объявлений
    print("🏪 СТРОКИ ДЛЯ ТАБЛИЦЫ ПРОДАЖ:")
    for i, offer in enumerate(sale_offers[:3]):
        row = [
            i + 1,  # №
            offer.address,  # Адрес
            offer.district,  # Район
            offer.area,  # Площадь
            offer.price_per_sqm,  # Цена за м²
            offer.price,  # Общая стоимость
            offer.distance_to_lot,  # Расстояние
            offer.url,  # Ссылка
            str(offer.lot_uuid),  # UUID лота
            str(offer.id)  # ID объявления
        ]
        
        print(f"Строка {i+1}:")
        print(f"  A (№): {row[0]}")
        print(f"  B (Адрес): {row[1]}")
        print(f"  C (Район): {row[2]}")
        print(f"  D (Площадь): {row[3]} м²")
        print(f"  E (Цена за м²): {row[4]:,.0f} ₽/м²")
        print(f"  F (Общая стоимость): {row[5]:,} ₽")
        print(f"  G (Расстояние): {row[6]} км")
        print(f"  H (Ссылка): {row[7]}")
        print(f"  I (UUID лота): {row[8]}")
        print(f"  J (ID объявления): {row[9]}")
        print()
    
    print("🏠 СТРОКИ ДЛЯ ТАБЛИЦЫ АРЕНДЫ:")
    for i, offer in enumerate(rent_offers[:3]):
        row = [
            i + 1,  # №
            offer.address,  # Адрес
            offer.district,  # Район
            offer.area,  # Площадь
            offer.price_per_sqm,  # Цена за м²
            offer.price,  # Общая стоимость
            offer.distance_to_lot,  # Расстояние
            offer.url,  # Ссылка
            str(offer.lot_uuid),  # UUID лота
            str(offer.id)  # ID объявления
        ]
        
        print(f"Строка {i+1}:")
        print(f"  A (№): {row[0]}")
        print(f"  B (Адрес): {row[1]}")
        print(f"  C (Район): {row[2]}")
        print(f"  I (UUID лота): {row[8]}")
        print(f"  J (ID объявления): {row[9]}")
        print()

def test_headers():
    """Тестирует правильность заголовков"""
    print("📋 ТЕСТ ЗАГОЛОВКОВ ТАБЛИЦ")
    print("=" * 50)
    
    # Заголовки для лотов
    lots_headers = [
        "№", "Название", "Адрес", "Район", "Категория", "Площадь, м²", 
        "Текущая ставка, ₽/м²", "Рыночная ставка, ₽/м²", "Общая стоимость (торги), ₽", 
        "Общая стоимость (рыночная), ₽", "Капитализация, ₽", "Капитализация, %",
        "ГАП (рыночный), ₽/мес", "Доходность (рыночная), %", "Аукцион", "Документ", 
        "URL аукциона", "UUID (technical)", "Категория размера", "Наличие подвала", "Верхний этаж",
        "Найдено предл. продажи", "Найдено предл. аренды",
        "Отфильтровано предл. продажи", "Отфильтровано предл. аренды",
        "Плюсик за аренду", "Плюсик за продажу", "Всего плюсиков", "Статус"
    ]
    
    # Заголовки для объявлений
    offers_headers = [
        "№", "Адрес", "Район", "Площадь, м²", "Цена за м²", 
        "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления"
    ]
    
    print("🏢 ЗАГОЛОВКИ ТАБЛИЦЫ ЛОТОВ:")
    for i, header in enumerate(lots_headers):
        letter = chr(65 + i)  # A, B, C, ...
        print(f"  {letter}: {header}")
    
    print(f"\nВсего колонок в таблице лотов: {len(lots_headers)}")
    
    print("\n🏪 ЗАГОЛОВКИ ТАБЛИЦ ОБЪЯВЛЕНИЙ:")
    for i, header in enumerate(offers_headers):
        letter = chr(65 + i)  # A, B, C, ...
        print(f"  {letter}: {header}")
    
    print(f"\nВсего колонок в таблицах объявлений: {len(offers_headers)}")
    
    return lots_headers, offers_headers

if __name__ == "__main__":
    print("🚀 ЗАПУСК ТЕСТОВ GOOGLE SHEETS")
    print("=" * 60)
    
    # Запускаем тесты
    test_headers()
    print("\n")
    test_table_rows()
    
    print("✅ ВСЕ ТЕСТЫ ЗАВЕРШЕНЫ")
    print("=" * 60)
    
    print("\n💡 ИНСТРУКЦИИ:")
    print("1. Проверьте, что в колонке '№' записываются порядковые номера (1, 2, 3...)")
    print("2. Проверьте, что UUID лота записывается в колонку 'UUID лота' (I)")
    print("3. Проверьте, что ID объявления записывается в колонку 'ID объявления' (J)")
    print("4. Убедитесь, что нет дублирования UUID в разных колонках")