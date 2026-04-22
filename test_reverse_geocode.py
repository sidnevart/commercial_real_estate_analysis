"""Test reverse geocoding to check if Yandex returns district for Moscow coords."""
import asyncio
import aiohttp
from core.config import CONFIG

KEY = CONFIG.get('yandex_geocoder_api_key', '')

async def reverse_geocode(lat, lon, kind=None):
    url = 'https://geocode-maps.yandex.ru/1.x/'
    params = {
        'apikey': KEY,
        'geocode': f'{lon},{lat}',
        'format': 'json',
        'results': 1,
        'lang': 'ru_RU',
    }
    if kind:
        params['kind'] = kind
    async with aiohttp.ClientSession() as s:
        async with s.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as r:
            data = await r.json()
    features = data.get('response', {}).get('GeoObjectCollection', {}).get('featureMember', [])
    if not features:
        return 'NO RESULT'
    geo = features[0]['GeoObject']
    name = geo.get('name', '')
    desc = geo.get('description', '')
    comps = geo['metaDataProperty']['GeocoderMetaData'].get('Address', {}).get('Components', [])
    return {
        'name': name,
        'description': desc,
        'components': [(c['kind'], c['name']) for c in comps],
    }

async def main():
    coords = [
        ("Тверская 12", 55.763305, 37.609371),
        ("Арбат 10", 55.752004, 37.593113),
        ("Ленинский 45", 55.706413, 37.580573),
    ]
    
    for label, lat, lon in coords:
        print(f"\n=== {label} ({lat}, {lon}) ===")
        
        # 1. Reverse geocode с kind=district
        r1 = await reverse_geocode(lat, lon, kind='district')
        print(f"  kind=district: {r1}")
        
        # 2. Reverse geocode без kind
        r2 = await reverse_geocode(lat, lon)
        print(f"  no kind: {r2}")

asyncio.run(main())
