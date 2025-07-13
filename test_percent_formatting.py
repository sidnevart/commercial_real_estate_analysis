from parser.test_address_cleanup import simplify_address_for_geocoding

def test_address_fixes():
    """Тестирует исправления адресов"""
    test_cases = [
        # Проблемные случаи из логов
        ("г Москва, вн.тер.г. муниципальный округ Таганский, пер 1-й Гончарный, дом 7", 
         "Москва, переулок 1-й Гончарный, дом 7"),
        
        ("г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11", 
         "Москва, Капотня"),
        
        ("г Москва, вн.тер.г. муниципальный округ Соколиная гора, пр-кт Будённого, дом 17", 
         "Москва, проспект Будённого, дом 17"),
    ]
    
    for original, expected in test_cases:
        result = simplify_address_for_geocoding(original)
        print(f"Исходный: {original}")
        print(f"Ожидаемый: {expected}")  
        print(f"Получен: {result}")
        print(f"Статус: {'✅ OK' if '7' not in result and '11' not in result and '17' not in result else '❌ FAIL'}")
        print("-" * 80)

if __name__ == "__main__":
    test_address_fixes()