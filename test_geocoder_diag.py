"""Diagnostic: test geocoding 10 addresses, check district + raw Yandex response."""
import asyncio
import aiohttp
import json
from core.config import CONFIG

API_KEY = CONFIG.get('yandex_geocoder_api_key', '')

ADDRESSES = [
    'Москва, Тверская 12',
    'Москва, ул. Тверская, 12',
    'Москва, Арбат 10',
    'Москва, Ленинский проспект 38',
    'Москва, Профсоюзная 65',
    'Москва, Кутузовский проспект 24',
    'Москва, Пресненская набережная 10',
    'Санкт-Петербург, Невский проспект 100',
    'Балашиха, Советская 5',
    'Москва, Выхино-Жулебино, Авиаконструктора Миля 26',
]


async def raw_yandex(address):
    url = "https://geocode-maps.yandex.ru/1.x/"
    params = {
        'apikey': API_KEY,
        'geocode': address,
        'format': 'json',
        'results': 1,
        'lang': 'ru_RU',
    }
    async with aiohttp.ClientSession() as s:
        async with s.get(url, params=params, timeout=10) as r:
            data = await r.json()
    features = data.get('response', {}).get('GeoObjectCollection', {}).get('featureMember', [])
    if not features:
        return None
    geo = features[0]['GeoObject']
    comps = geo['metaDataProperty']['GeocoderMetaData'].get('Address', {}).get('Components', [])
    pos = geo['Point']['pos'].split()
    norm = geo['metaDataProperty']['GeocoderMetaData']['text']
    return {
        'normalized': norm,
        'lon': float(pos[0]),
        'lat': float(pos[1]),
        'components': [(c['kind'], c['name']) for c in comps],
    }


async def main():
    print(f"API_KEY = {API_KEY[:8]}...{API_KEY[-4:]}\n")
    for addr in ADDRESSES:
        r = await raw_yandex(addr)
        if r is None:
            print(f"{addr}\n  FAILED\n")
            continue
        city = ''
        districts = []
        for kind, name in r['components']:
            if kind == 'locality':
                city = name
            if kind == 'district':
                districts.append(name)
        print(f"{addr}")
        print(f"  norm     = {r['normalized']}")
        print(f"  lat/lon  = {r['lat']:.6f}, {r['lon']:.6f}")
        print(f"  city     = {city!r}")
        print(f"  districts= {districts}")
        print(f"  all_comp = {r['components']}")
        print()


asyncio.run(main())
