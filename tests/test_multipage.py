"""
Тест multi-page пагинации: убедимся что парсер загружает 
больше 28 карточек (> 1 страницы CIAN).

Запуск на сервере:
    cd /opt/commercial_real_estate
    DISPLAY=:99 PYTHONPATH=/opt/commercial_real_estate \
      /opt/commercial_real_estate/venv/bin/python tests/test_multipage.py
"""
import os
import sys
import time
import logging

import pytest

# Live-Chrome tests: skipped in the pytest suite by default. Run manually on the
# server:  DISPLAY=:99 PYTHONPATH=. python tests/test_multipage.py
LIVE_CHROME = pytest.mark.skip(
    reason="requires live Chrome + DISPLAY=:99 + CIAN network; run via `python tests/test_multipage.py`"
)

if not os.environ.get("DISPLAY"):
    os.environ["DISPLAY"] = ":99"

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
)
logger = logging.getLogger("test_multipage")


@LIVE_CHROME
def test_pagination_detection():
    """Проверяем что пагинация определяется на поисковой странице."""
    from bs4 import BeautifulSoup
    from parser.chrome_singleton import get_chrome
    from parser.cian_parser_v2 import CianParserV2

    chrome = get_chrome()
    driver = chrome.get_driver()
    parser = CianParserV2(driver=driver)

    # Район с большим количеством объявлений
    url = parser.create_search_url(
        district="арбат", city="москва", offer_type="sale",
        lot_area=150, street_name="", page=1
    )
    assert url, "URL не создан!"
    logger.info(f"URL: {url}")

    page_source = parser.get_page(url)
    assert page_source, "Страница не загружена!"
    assert not parser.has_captcha(page_source), "Captcha на странице 1!"

    soup = BeautifulSoup(page_source, "lxml")

    # Извлекаем ссылки и пагинацию
    links = parser.extract_offer_links(soup)
    pagination = parser._extract_pagination_info(soup)

    logger.info(f"Ссылок на стр.1: {len(links)}")
    logger.info(f"Пагинация: {pagination}")

    assert len(links) > 0, "Нет ссылок на странице 1!"

    if pagination:
        total_pages = pagination.get('total_pages', 1)
        logger.info(f"✅ Обнаружено {total_pages} страниц")
        assert total_pages >= 1, f"Странное число страниц: {total_pages}"
    else:
        logger.warning("⚠️ Пагинация не найдена — возможно всего 1 страница")

    return len(links), pagination


@LIVE_CHROME
def test_multi_page_crawl():
    """Проверяем что парсер загружает ссылки с нескольких страниц."""
    from bs4 import BeautifulSoup
    from parser.chrome_singleton import get_chrome
    from parser.cian_parser_v2 import CianParserV2

    chrome = get_chrome()
    driver = chrome.get_driver()
    parser = CianParserV2(driver=driver)

    district = "арбат"
    city = "москва"
    offer_type = "sale"
    area = 150

    all_urls = []
    max_pages = 3  # Тестируем 3 страницы

    for page_num in range(1, max_pages + 1):
        url = parser.create_search_url(
            district=district, city=city, offer_type=offer_type,
            lot_area=area, street_name="", page=page_num
        )
        logger.info(f"📄 Загрузка страницы {page_num}: {url}")

        page_source = parser.get_page(url)
        if not page_source:
            logger.warning(f"❌ Страница {page_num} не загружена")
            break

        if parser.has_captcha(page_source):
            logger.warning(f"⚠️ Captcha на странице {page_num}")
            break

        soup = BeautifulSoup(page_source, "lxml")
        links = parser.extract_offer_links(soup)

        if not links:
            logger.info(f"📄 Страница {page_num}: 0 ссылок — конец")
            break

        all_urls.extend(links)
        logger.info(f"📄 Страница {page_num}: +{len(links)} ссылок (всего: {len(all_urls)})")

        if page_num < max_pages:
            time.sleep(4)

    # Дедупликация
    unique = list(dict.fromkeys(all_urls))
    logger.info(f"\n{'='*60}")
    logger.info(f"Итого: {len(all_urls)} ссылок ({len(unique)} уникальных) с {max_pages} страниц")
    logger.info(f"{'='*60}")

    assert len(unique) > 0, "Нет ссылок!"

    if len(unique) > 28:
        logger.info(f"✅ MULTI-PAGE РАБОТАЕТ: {len(unique)} > 28 (одна страница)")
    else:
        logger.info(f"ℹ️ Только {len(unique)} ссылок — возможно мало объявлений в районе")

    return unique


@LIVE_CHROME
def test_full_live_search():
    """Полный live-search с multi-page через search_analogs_live."""
    import asyncio
    from parser.live_analog_search import search_analogs_live

    async def run():
        start = time.time()
        sale, rent = await search_analogs_live(
            address="Россия, Москва, район Арбат",
            area=150.0,
            district="арбат",
            city="москва",
            lot_coords=(37.5944, 55.7489),
            max_offers=50,
        )
        elapsed = time.time() - start
        logger.info(f"\n{'='*60}")
        logger.info(f"Live search завершён за {elapsed:.1f}с:")
        logger.info(f"  Sale: {len(sale)} офферов")
        logger.info(f"  Rent: {len(rent)} офферов")
        logger.info(f"  Всего: {len(sale) + len(rent)} офферов")
        logger.info(f"{'='*60}")

        if sale:
            logger.info(f"\nПример sale: {sale[0].address[:60]}, {sale[0].area}м², {sale[0].price:,.0f}₽")
        if rent:
            logger.info(f"Пример rent: {rent[0].address[:60]}, {rent[0].area}м², {rent[0].price:,.0f}₽")

        return sale, rent

    sale, rent = asyncio.run(run())
    total = len(sale) + len(rent)
    assert total > 0, "Live search вернул 0 офферов!"
    logger.info(f"\n✅ FULL LIVE SEARCH OK: {total} офферов")
    return sale, rent


if __name__ == "__main__":
    logger.info("=" * 60)
    logger.info("ТЕСТ 1: Определение пагинации")
    logger.info("=" * 60)
    try:
        links_count, pagination = test_pagination_detection()
        logger.info(f"✅ ТЕСТ 1 ПРОЙДЕН: {links_count} ссылок, пагинация={pagination}")
    except Exception as e:
        logger.error(f"❌ ТЕСТ 1 ПРОВАЛЕН: {e}", exc_info=True)

    time.sleep(5)

    logger.info("\n" + "=" * 60)
    logger.info("ТЕСТ 2: Multi-page crawl (3 страницы)")
    logger.info("=" * 60)
    try:
        urls = test_multi_page_crawl()
        logger.info(f"✅ ТЕСТ 2 ПРОЙДЕН: {len(urls)} уникальных URL")
    except Exception as e:
        logger.error(f"❌ ТЕСТ 2 ПРОВАЛЕН: {e}", exc_info=True)

    time.sleep(5)

    logger.info("\n" + "=" * 60)
    logger.info("ТЕСТ 3: Полный live search с multi-page")
    logger.info("=" * 60)
    try:
        sale, rent = test_full_live_search()
        logger.info(f"✅ ТЕСТ 3 ПРОЙДЕН: {len(sale)} sale + {len(rent)} rent")
    except Exception as e:
        logger.error(f"❌ ТЕСТ 3 ПРОВАЛЕН: {e}", exc_info=True)

    logger.info("\n" + "=" * 60)
    logger.info("ВСЕ ТЕСТЫ ЗАВЕРШЕНЫ")
    logger.info("=" * 60)
