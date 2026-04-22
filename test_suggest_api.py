#!/usr/bin/env python3
"""Quick test of CIAN suggest APIs to find one that returns street IDs."""
import sys
import time
import json

sys.path.insert(0, "/opt/commercial_real_estate")

from parser.chrome_singleton import get_chrome
import orjson

chrome = get_chrome()
driver = chrome.get_driver()

candidates = [
    "https://www.cian.ru/cian-api/site/v1/suggest-location-for-search/?text=%D1%83%D0%BB%D0%B8%D1%86%D0%B0+%D0%91%D0%B0%D1%80%D1%8B%D0%BA%D0%B8%D0%BD%D0%B0+%D0%9B%D1%8E%D0%B1%D0%B5%D1%80%D1%86%D1%8B",
    "https://www.cian.ru/api/geo/suggest-locations/?text=%D0%91%D0%B0%D1%80%D1%8B%D0%BA%D0%B8%D0%BD%D0%B0+%D0%9B%D1%8E%D0%B1%D0%B5%D1%80%D1%86%D1%8B&types=street",
    "https://www.cian.ru/cian-api/site/v1/locations/suggest/?text=%D0%91%D0%B0%D1%80%D1%8B%D0%BA%D0%B8%D0%BD%D0%B0+%D0%9B%D1%8E%D0%B1%D0%B5%D1%80%D1%86%D1%8B",
    "https://www.cian.ru/api/geo/geocode-cached/?request=%D0%91%D0%B0%D1%80%D1%8B%D0%BA%D0%B8%D0%BD%D0%B0+%D0%9B%D1%8E%D0%B1%D0%B5%D1%80%D1%86%D1%8B&type=street",
]

for url in candidates:
    print(f"\n{'='*60}")
    print(f"URL: {url}")
    driver.get(url)
    time.sleep(3)
    try:
        raw = driver.find_element("tag name", "pre").text
        data = orjson.loads(raw)
        s = json.dumps(data, ensure_ascii=False)[:500]
        print(f"RESPONSE: {s}")
    except Exception as e:
        page = driver.page_source
        if "captcha" in page.lower():
            print("CAPTCHA!")
        else:
            title_start = page.find("<title>")
            title_end = page.find("</title>")
            print(f"NO PRE, page title: {page[title_start:title_end+8] if title_start>=0 else page[:200]}")
            print(f"Error: {e}")
