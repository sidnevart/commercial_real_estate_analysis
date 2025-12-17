import re

def normalize_address_for_yandex_geocoder(address: str) -> str:
    """
    Нормализует адрес Москвы в формат:
    'Москва, Нижегородский район, Орехово-Зуевский, дом 22, помещение 4/1'
    """
    # 1. Убираем "г " или "город " в начале
    address = re.sub(r'^(г\.?|город)\s+', '', address, flags=re.IGNORECASE)
    
    # 2. Ищем муниципальный округ или район
    mo_match = re.search(r'муниципальный округ\s+([А-Яа-яA-Za-z\- ]+)', address, flags=re.IGNORECASE)
    raion_match = re.search(r'район\s+([А-Яа-яA-Za-z\- ]+)', address, flags=re.IGNORECASE)
    vnterg_match = re.search(r'вн\.?тер\.?г\.?\s*', address, flags=re.IGNORECASE)
    
    # 3. Извлекаем название района/округа
    district = ""
    if mo_match:
        district = mo_match.group(1).strip()
        address = re.sub(r'вн\.?тер\.?г\.?\s*муниципальный округ\s+[А-Яа-яA-Za-z\- ]+,?\s*', '', address, flags=re.IGNORECASE)
    elif raion_match:
        district = raion_match.group(1).strip()
        address = re.sub(r'район\s+[А-Яа-яA-Za-z\- ]+,?\s*', '', address, flags=re.IGNORECASE)
    elif vnterg_match:
        # Если только вн.тер.г. без округа
        address = re.sub(r'вн\.?тер\.?г\.?,?\s*', '', address, flags=re.IGNORECASE)
    
    # 4. Извлекаем улицу (проезд, улица, проспект, бульвар и т.д.)
    street_match = re.search(r'(улица|ул\.|проспект|пр-т|проезд|бульвар|шоссе|переулок|пл\.|набережная|аллея)\s*([А-Яа-яA-Za-z0-9\- ]+)', address, flags=re.IGNORECASE)
    street = ""
    if street_match:
        street = street_match.group(2).strip()
        # Оставляем только тип улицы и название
        street_full = f"{street_match.group(2).strip()}"
        address = re.sub(r'(улица|ул\.|проспект|пр-т|проезд|бульвар|шоссе|переулок|пл\.|набережная|аллея)\s*[А-Яа-яA-Za-z0-9\- ]+,?\s*', '', address, flags=re.IGNORECASE, count=1)
    else:
        # fallback: ищем первое слово после запятой
        street_full = ""
    
    # 5. Собираем оставшуюся часть (дом, помещение и т.д.)
    address = address.strip(", ")
    
    # 6. Собираем нормализованный адрес
    parts = ["Москва"]
    if district:
        parts.append(f"{district} район")
    if street:
        parts.append(street)
    elif street_full:
        parts.append(street_full)
    if address:
        parts.append(address)
    
    return ', '.join(parts)   

# Тестовые данные
test_addresses = [
    "г Москва вн.тер.г. муниципальный округ Нижегородский, проезд Орехово-Зуевский, дом 22, помещение 4/1",
    "г Москва вн.тер.г. муниципальный округ Нижегородский, проезд Орехово-Зуевский, дом 22, помещение 4/1",
    "г Москва вн.тер.г. муниципальный округ Алексеевский, переулок 1-й Рижский, дом 3, помещение 1/1",
    "обл Московская ЗУ: Орехово-Зуевский район, с/о Новинский, д. Стенино, Здание: Орехово-Зуевский район, Новинский с.о., д.Стенино, ОПП \"Модульный дом\"",
    "г Москва, вн.тер.г. муниципальный округ Преображенское, ул Преображенская, дом 5/7",
    "г Москва, вн.тер.г. муниципальный округ Отрадное, ш Алтуфьевское, дом 35 к. 1",
    "г Москва, вн.тер.г. муниципальный округ Ростокино, пр-кт Мира, дом 129",
    "обл Московская, г.о. Павлово-Посадский Московская область, г.Павловский Посад, пер. Ленинградский, д.1а, строен. 1",
    "г Москва, вн.тер.г. муниципальный округ Хорошевский, проезд Аэропорта, дом 11А"
]

def main():
    print("Тестирование нормализации адресов:\n")
    for i, addr in enumerate(test_addresses, 1):
        norm = normalize_address_for_yandex_geocoder(addr)
        print(f"{i}. Исходный: {addr}")
        print(f"   Нормализованный: {norm}\n")

if __name__ == "__main__":
    main()