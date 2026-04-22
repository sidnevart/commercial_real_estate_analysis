"""Quick smoke test of geocoder district resolution."""
import asyncio
from core.geocoder import geocoder_service, normalize_district_name, haversine_distance

async def main():
    # Test 1: Geocode should now return district
    result = await geocoder_service.geocode("Москва, Арбат, 10")
    print(f"Арбат 10:")
    print(f"  district = '{result.district}'")
    print(f"  city = '{result.city}'")
    print(f"  coords = ({result.latitude}, {result.longitude})")
    assert result.district, "District should not be empty!"
    
    result2 = await geocoder_service.geocode("Москва, Тверская, 12")
    print(f"\nТверская 12:")
    print(f"  district = '{result2.district}'")
    print(f"  city = '{result2.city}'")
    print(f"  coords = ({result2.latitude}, {result2.longitude})")
    assert result2.district, "District should not be empty!"
    
    # Test 2: normalize_district_name
    assert normalize_district_name("Тверской район") == "тверской"
    assert normalize_district_name("район Арбат") == "арбат"
    print("\nnormalize_district_name: OK")
    
    # Test 3: haversine_distance
    # Арбат → Выхино-Жулебино should be ~20 km
    d = haversine_distance(55.752, 37.593, 55.685, 37.856)
    print(f"\nАрбат → Выхино: {d:.1f} км (should be ~18-20)")
    assert d > 15, f"Distance should be >15km, got {d}"
    
    # Арбат → Тверская should be ~1.5 km
    d2 = haversine_distance(55.752, 37.593, 55.763, 37.609)
    print(f"Арбат → Тверская: {d2:.1f} км (should be ~1.5)")
    assert d2 < 3, f"Distance should be <3km, got {d2}"
    
    print("\n✅ All smoke tests passed!")

asyncio.run(main())
