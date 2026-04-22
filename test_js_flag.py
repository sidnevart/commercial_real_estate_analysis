#!/usr/bin/env python3
"""Test: does --disable-javascript prevent CIAN from rendering cards?"""
import os, time, sys

os.environ["CHROME_HEADLESS"] = "1"
os.environ["CHROME_LOG_FILE"] = "/dev/null"
os.environ["DISPLAY"] = ":99"

import undetected_chromedriver as uc

URL = (
    "https://www.cian.ru/cat.php?deal_type=rent&engine_version=2"
    "&offer_type=offices&minarea=75&maxarea=300"
    "&office_type%5B0%5D=1&office_type%5B1%5D=2&office_type%5B2%5D=3"
    "&district%5B0%5D=13"
)


def test(disable_js: bool):
    tag = "NO_JS" if disable_js else "WITH_JS"
    print(f"\n=== TEST {tag} ===")

    opts = uc.ChromeOptions()
    opts.add_argument("--headless")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-gpu")
    opts.add_argument("--disable-images")
    if disable_js:
        opts.add_argument("--disable-javascript")
    opts.add_argument(
        f"--user-data-dir=/tmp/chrome_test_{tag}_{int(time.time())}"
    )
    opts.page_load_strategy = "eager"

    d = uc.Chrome(options=opts, version_main=145, keep_alive=True)
    d.set_page_load_timeout(120)
    d.implicitly_wait(30)

    d.get(URL)
    time.sleep(10)
    src = d.page_source

    print(f"  Page size: {len(src)} chars")
    print(f"  /commercial/ occurrences: {src.count('/commercial/')}")
    for name in ["CommercialOfferCard", "OfferCard", "OfferPreview"]:
        print(f"  {name}: {src.count(name)}")

    d.quit()
    print(f"=== {tag} DONE ===\n")


if __name__ == "__main__":
    test(disable_js=True)
    test(disable_js=False)
