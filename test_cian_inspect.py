#!/usr/bin/env python3
"""Test 2: inspect actual CIAN page content, wait longer, scroll"""
import os, time

os.environ["CHROME_HEADLESS"] = "1"
os.environ["CHROME_LOG_FILE"] = "/dev/null"
os.environ["DISPLAY"] = ":99"

import undetected_chromedriver as uc
from selenium.webdriver.common.by import By

# Exact URL from user (223 listings)
URL = (
    "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2"
    "&offer_type=offices&minarea=75&maxarea=300"
    "&office_type[0]=1&office_type[1]=2&office_type[2]=3"
    "&office_type[3]=4&office_type[4]=5&office_type[5]=7"
    "&office_type[6]=11&district[0]=13"
)

opts = uc.ChromeOptions()
opts.add_argument("--headless")
opts.add_argument("--no-sandbox")
opts.add_argument("--disable-dev-shm-usage")
opts.add_argument("--disable-gpu")
opts.add_argument(f"--user-data-dir=/tmp/chrome_inspect_{int(time.time())}")
opts.add_argument(
    "--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
opts.page_load_strategy = "eager"

d = uc.Chrome(options=opts, version_main=145, keep_alive=True)
d.set_page_load_timeout(120)
d.implicitly_wait(30)

# Warm up on cian.ru main
print("Warmup: cian.ru...")
d.get("https://www.cian.ru/")
time.sleep(5)
main_src = d.page_source
print(f"  Main page: {len(main_src)} chars, has 'cian': {'cian' in main_src.lower()}")

# Now load the search URL
print(f"\nLoading search URL...")
d.get(URL)
time.sleep(3)
print(f"  After 3s: readyState={d.execute_script('return document.readyState')}")

# Wait for full load
time.sleep(15)
print(f"  After 15s: readyState={d.execute_script('return document.readyState')}")

src = d.page_source
print(f"  Page size: {len(src)} chars")
print(f"  Title: {d.title}")
print(f"  URL: {d.current_url}")

# Check for key patterns
patterns = [
    "/commercial/", "CommercialOfferCard", "OfferCard", "OfferPreview",
    "offer-card", "captcha", "доступ ограничен", "blocked",
    "ничего не найдено", "Найдено", "объявлен", "data-name",
    "cian", "_serp_", "search-results", "CardComponent"
]
print("\nPattern scan:")
for p in patterns:
    cnt = src.lower().count(p.lower()) if p.islower() or p[0].isupper() else src.count(p)
    if cnt > 0:
        print(f"  '{p}': {cnt}")

# Check all a[href] links
all_links = d.find_elements(By.TAG_NAME, "a")
print(f"\nTotal <a> elements: {len(all_links)}")
hrefs = [a.get_attribute("href") or "" for a in all_links[:200]]
commercial = [h for h in hrefs if "/commercial/" in h]
print(f"  With /commercial/: {len(commercial)}")
if commercial:
    for h in commercial[:5]:
        print(f"    {h}")

# Check all data-name attributes
data_names = d.execute_script("""
    var result = {};
    document.querySelectorAll('[data-name]').forEach(el => {
        var name = el.getAttribute('data-name');
        result[name] = (result[name] || 0) + 1;
    });
    return result;
""")
print(f"\ndata-name attributes: {data_names}")

# Scroll and check again
print("\nScrolling...")
for i in range(5):
    d.execute_script("window.scrollBy(0, 1000)")
    time.sleep(2)
    new_links = d.find_elements(By.CSS_SELECTOR, 'a[href*="/commercial/"]')
    print(f"  Scroll {i+1}: {len(new_links)} commercial links")

# Final dump of first 2000 chars
print(f"\n=== FIRST 2000 CHARS ===")
print(src[:2000])
print(f"=== END ===")

d.quit()
print("\nDONE")
