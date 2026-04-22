#!/usr/bin/env python3
"""
Quick test: Load CIAN search page and try to parse offer links.
Uses ChromeSingleton (like production flow).
"""
import sys
import os
import time
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("test_parsing_fix")

# Known test URL with 223 listings
TEST_URL = (
    "https://www.cian.ru/cat.php?"
    "deal_type=rent&engine_version=2&offer_type=offices"
    "&minarea=75&maxarea=300"
    "&office_type[0]=1-7,11"
    "&district[0]=13"
)

def main():
    from parser.chrome_singleton import get_chrome
    from parser.cian_parser_v2 import CianParserV2
    from bs4 import BeautifulSoup

    log.info("=== TEST: Parsing fix verification ===")
    log.info(f"URL: {TEST_URL}")

    # Get Chrome singleton
    chrome = get_chrome()
    driver = chrome.get_driver()
    log.info(f"✅ Chrome driver obtained")

    # Create parser with external driver
    parser = CianParserV2(driver=driver)
    log.info(f"✅ Parser created")

    # Load the page
    log.info("📥 Loading search page...")
    page_source = parser.get_page(TEST_URL)
    log.info(f"📄 Page size: {len(page_source)} chars")

    # Check what's in the HTML
    soup = BeautifulSoup(page_source, 'html.parser')
    
    # Check for data-name attributes
    data_names = set()
    for el in soup.find_all(attrs={"data-name": True}):
        data_names.add(el.get("data-name"))
    log.info(f"📊 data-name attributes found: {sorted(data_names)}")
    
    # Check for /commercial/ links
    all_links = soup.find_all('a', href=True)
    commercial_links = [a for a in all_links if '/commercial/' in a.get('href', '')]
    log.info(f"📊 Total links: {len(all_links)}, /commercial/ links: {len(commercial_links)}")
    
    # Check for CommercialOfferCard
    cards = soup.select('[data-name="CommercialOfferCard"]')
    log.info(f"📊 CommercialOfferCard: {len(cards)}")
    
    # Extract offer links
    links = parser.extract_offer_links(soup)
    log.info(f"📋 Extracted offer links: {len(links)}")
    
    if links:
        log.info("✅ SUCCESS! First 5 links:")
        for link in links[:5]:
            log.info(f"  → {link}")
    else:
        log.warning("❌ ZERO links extracted!")
        # Dump first 3000 chars of HTML for inspection
        log.info(f"HTML first 3000 chars:\n{page_source[:3000]}")
        
        # Check for title
        title = soup.find('title')
        log.info(f"Page title: {title.string if title else 'NONE'}")
        
        # Check for h1
        h1 = soup.find('h1')
        log.info(f"H1: {h1.text.strip() if h1 else 'NONE'}")

    # Cleanup
    chrome.quit()
    log.info("=== TEST COMPLETE ===")


if __name__ == "__main__":
    main()
