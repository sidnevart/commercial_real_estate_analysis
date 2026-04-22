"""Quick test of address parsing."""
from parser.google_sheets import _extract_street_from_address, _extract_district_from_address

tests = [
    'Москва, Тверская улица, 12',
    'Москва, район Арбат, ул. Арбат, 10',
    'Москва, район Выхино-Жулебино, Жулебинский бул., 18/8',
    'Россия, Москва, Центральный административный округ, Тверской район, Тверская улица, 12с17',
    'г. Москва, Ленинский проспект, 45',
    'Москва, район Даниловский, Автозаводская ул., 25',
    'вн.тер.г. муниципальный округ Басманный, Бауманская ул., 5',
    'Москва, Арбат, 10',
]

for addr in tests:
    s = _extract_street_from_address(addr)
    d = _extract_district_from_address(addr)
    print(f"  {addr}")
    print(f"    район={d!r}  улица={s!r}")
