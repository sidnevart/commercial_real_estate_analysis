#!/usr/bin/env python3
"""Check what CIAN actually shows for Люберцы and save page source."""
import sys
import time
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s"
)

sys.path.insert(0, "/opt/commercial_real_estate")

from parser.chrome_singleton import get_chrome

chrome = get_chrome()
driver = chrome.get_driver()

# Test URLs
urls = [
    # Люберцы offices - no area filter
    "https://lyubertsy.cian.ru/cat.php?deal_type=rent&engine_version=2&offer_type=offices&office_type[0]=1-7,11&region=1753",
    # Люберцы ALL commercial (no office_type filter)
    "https://lyubertsy.cian.ru/cat.php?deal_type=rent&engine_version=2&offer_type=offices&region=1753",
    # www.cian.ru with region for Люберцы
    "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2&offer_type=offices&office_type[0]=1-7,11&region=1753",
]

for i, url in enumerate(urls):
    print(f"\n{'='*60}")
    print(f"URL {i+1}: {url}")
    print(f"{'='*60}")
    
    driver.get(url)
    time.sleep(5)
    
    page = driver.page_source
    page_lower = page.lower()
    
    # Check key indicators
    has_nothing = "по вашему запросу ничего не найдено" in page_lower
    has_cards = "commercialoffercard" in page_lower
    has_horizontal = "horizontalcard" in page_lower
    has_offer = 'data-name="offer' in page_lower or 'data-testid="offer' in page_lower
    title = ""
    import re
    title_match = re.search(r'<title>([^<]+)</title>', page)
    if title_match:
        title = title_match.group(1)
    
    print(f"  Title: {title}")
    print(f"  Page size: {len(page)} chars")
    print(f"  'ничего не найдено': {has_nothing}")
    print(f"  CommercialOfferCard: {has_cards}")
    print(f"  HorizontalCard: {has_horizontal}")
    print(f"  data-name/testid offer: {has_offer}")
    
    # Count any card-like elements
    card_patterns = ['data-name="CommercialOfferCard"', 'data-name="HorizontalCard"',
                     'data-name="OfferPreview"', 'data-testid="offer-card"',
                     'data-name="OfferCard"', 'data-name="GeneralOfferCard"']
    for p in card_patterns:
        count = page.count(p)
        if count > 0:
            print(f"  {p}: {count} matches")
    
    # Save first page source
    with open(f"/tmp/lyubertsy_page_{i+1}.html", "w") as f:
        f.write(page)
    print(f"  Saved to /tmp/lyubertsy_page_{i+1}.html")

print("\nDone!")
