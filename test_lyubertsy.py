#!/usr/bin/env python3
"""Test Люберцы search with street fallback."""
import asyncio
import sys
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s"
)

sys.path.insert(0, "/opt/commercial_real_estate")


async def test():
    from parser.live_analog_search import search_analogs_live

    address = "Россия, Московская область, Люберцы, микрорайон Зенино ЖК Самолёт, улица Барыкина, 3"
    area = 100.0
    district = "микрорайон зенино жк самолёт"
    city = "люберцы"

    print(f"Testing: {address}")
    print(f"District: {district}, City: {city}, Area: {area}")
    print("---")

    sale, rent = await search_analogs_live(
        address=address,
        area=area,
        district=district,
        city=city,
        max_offers=10,
    )

    print(f"\nResults: {len(sale)} sale, {len(rent)} rent")
    for o in sale[:3]:
        print(f"  SALE: {o.address[:60]} | {o.area}m2 | {o.price:,.0f}")
    for o in rent[:3]:
        print(f"  RENT: {o.address[:60]} | {o.area}m2 | {o.price:,.0f}")


asyncio.run(test())
