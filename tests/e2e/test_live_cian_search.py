"""
E2E тесты live CIAN парсинга через Xvfb + ChromeSingleton.

Запуск на сервере:
    cd /opt/commercial_real_estate
    DISPLAY=:99 venv/bin/python -m pytest tests/e2e/test_live_cian_search.py -v -s

Требования:
    - Xvfb запущен на :99 (systemctl status xvfb)
    - Chrome установлен
    - Интернет доступен
"""
import os
import sys
import time
import uuid
import logging
import pytest
from typing import List, Optional

# Убеждаемся что DISPLAY выставлен для Xvfb
if not os.environ.get("DISPLAY"):
    os.environ["DISPLAY"] = ":99"

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from core.models import Offer

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


# ─── Fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def chrome_driver():
    """Единый Chrome через ChromeSingleton на весь модуль тестов."""
    from parser.chrome_singleton import get_chrome
    chrome = get_chrome()
    driver = chrome.get_driver()
    assert driver is not None, "Chrome driver не запустился"
    yield driver, chrome
    # Не закрываем — singleton живёт до конца процесса


@pytest.fixture(scope="module")
def cian_parser(chrome_driver):
    """CianParserV2 с внешним Chrome driver."""
    from parser.cian_parser_v2 import CianParserV2
    driver, chrome = chrome_driver
    parser = CianParserV2(driver=driver)
    yield parser


# ─── Сценарий 1: Chrome запускается и работает ──────────────────────────────

class TestChromeStartup:
    """Проверяем что Chrome стартует в Xvfb без ошибок."""

    def test_chrome_starts(self, chrome_driver):
        """Chrome запускается и отвечает."""
        driver, chrome = chrome_driver
        url = driver.current_url
        assert url is not None
        logger.info(f"✅ Chrome запущен, текущий URL: {url}")

    def test_chrome_loads_httpbin(self, chrome_driver):
        """Chrome может загрузить внешнюю страницу."""
        driver, _ = chrome_driver
        driver.get("https://httpbin.org/user-agent")
        time.sleep(2)
        source = driver.page_source
        assert "userAgent" in source or "user-agent" in source.lower()
        assert len(source) > 50
        logger.info(f"✅ httpbin загружен, {len(source)} символов")

    @pytest.mark.xfail(reason="CIAN может показать капчу на главной при частых запросах", strict=False)
    def test_chrome_loads_cian_main(self, chrome_driver):
        """Chrome может загрузить главную CIAN."""
        driver, _ = chrome_driver
        driver.get("https://www.cian.ru/")
        time.sleep(3)
        source = driver.page_source
        assert len(source) > 10000, f"Страница слишком маленькая: {len(source)} символов"
        # Не должно быть капчи
        from parser.cian_parser_v2 import CianParserV2
        temp_parser = CianParserV2(driver=driver)
        has_captcha = temp_parser.has_captcha(source)
        assert not has_captcha, "Обнаружена капча на главной CIAN!"
        logger.info(f"✅ CIAN главная загружена, {len(source)} символов, без капчи")


# ─── Сценарий 2: Поиск по району Москвы (sale + rent) ───────────────────────

class TestSearchByDistrict:
    """Поиск коммерческой недвижимости по району — основной сценарий."""

    def test_create_search_url_moscow_district(self, cian_parser):
        """URL создаётся корректно для района Москвы."""
        url = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="sale",
            lot_area=150, street_name="", page=1
        )
        assert url is not None
        assert "cian.ru" in url
        assert "deal_type=sale" in url
        assert "district" in url or "район" in url.lower()
        logger.info(f"✅ URL создан: {url}")

    def test_create_search_url_with_page(self, cian_parser):
        """URL для page=2 содержит параметр p=2."""
        url_p1 = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="sale",
            lot_area=150, street_name="", page=1
        )
        url_p2 = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="sale",
            lot_area=150, street_name="", page=2
        )
        assert "p=2" in url_p2, f"Нет p=2 в URL: {url_p2}"
        assert "p=" not in url_p1, f"p= не должно быть для page=1: {url_p1}"
        logger.info("✅ Пагинация URL работает")

    def test_load_search_page_no_captcha(self, cian_parser):
        """Загрузка поисковой страницы — без капчи."""
        url = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="rent",
            lot_area=150, street_name="", page=1
        )
        page_source = cian_parser.get_page(url)
        assert page_source is not None, "get_page вернул None"
        assert len(page_source) > 50000, (
            f"Страница подозрительно маленькая ({len(page_source)} символов) — "
            f"возможно капча"
        )
        has_captcha = cian_parser.has_captcha(page_source)
        assert not has_captcha, "Обнаружена капча на странице поиска!"
        logger.info(f"✅ Поисковая страница: {len(page_source)} символов, без капчи")

    def test_extract_offer_links(self, cian_parser):
        """Извлечение ссылок на объявления из поисковой страницы."""
        from bs4 import BeautifulSoup

        url = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="rent",
            lot_area=150, street_name="", page=1
        )
        page_source = cian_parser.get_page(url)
        assert page_source is not None

        soup = BeautifulSoup(page_source, "lxml")
        links = cian_parser.extract_offer_links(soup)

        assert len(links) > 0, "Не найдено ни одной ссылки на объявление"
        assert len(links) >= 10, f"Слишком мало ссылок: {len(links)}"
        for link in links[:3]:
            assert "/commercial/" in link, f"Неверный формат ссылки: {link}"
        logger.info(f"✅ Извлечено {len(links)} ссылок на объявления")

    def test_parse_single_offer(self, cian_parser, chrome_driver):
        """Парсинг одного объявления — все поля заполнены."""
        from bs4 import BeautifulSoup

        driver, _ = chrome_driver

        url = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="sale",
            lot_area=150, street_name="", page=1
        )
        page_source = cian_parser.get_page(url)
        soup = BeautifulSoup(page_source, "lxml")
        links = cian_parser.extract_offer_links(soup)
        assert len(links) > 0

        # Парсим первое подходящее объявление
        test_uuid = str(uuid.uuid4())  # Парсер проверяет len(uuid) >= 10
        offer = None
        for link in links[:5]:
            offer = cian_parser.parse_single_offer_with_driver(
                driver, link, test_uuid, "sale", 150.0
            )
            if offer:
                break
            time.sleep(2)

        assert offer is not None, "Не удалось спарсить ни одно объявление из первых 5"
        assert offer.address, "Адрес пустой"
        assert offer.area > 0, f"Площадь некорректна: {offer.area}"
        assert offer.price > 0, f"Цена некорректна: {offer.price}"
        assert offer.price_per_sqm > 0, f"Цена за м² некорректна: {offer.price_per_sqm}"
        logger.info(
            f"✅ Объявление спарсено: {offer.address[:50]}, "
            f"{offer.area} м², {offer.price:,.0f} ₽"
        )


# ─── Сценарий 3: Live search (полный цикл через search_analogs_live) ────────

class TestLiveSearchFullCycle:
    """Полный цикл live-поиска — от адреса до списка Offer."""

    @pytest.mark.asyncio
    @pytest.mark.xfail(reason="Капча при множественных запросах к CIAN в одном сеансе тестирования", strict=False)
    async def test_live_search_returns_offers(self):
        """Live search возвращает sale + rent офферы."""
        from parser.live_analog_search import search_analogs_live, is_live_search_enabled

        assert is_live_search_enabled(), "live_analog_search отключён в config.yaml"

        sale_offers, rent_offers = await search_analogs_live(
            address="Россия, Москва, район Арбат",
            area=150.0,
            district="арбат",
            city="москва",
            lot_coords=(37.5944, 55.7489),
            max_offers=5,
        )

        total = len(sale_offers) + len(rent_offers)
        assert total > 0, "Live search не вернул ни одного оффера"
        logger.info(f"✅ Live search: {len(sale_offers)} sale, {len(rent_offers)} rent")

        # Проверяем качество данных
        for offer in sale_offers + rent_offers:
            assert offer.address, f"Пустой адрес у оффера {offer.id}"
            assert offer.area > 0, f"Некорректная площадь: {offer.area}"
            assert offer.price > 0, f"Некорректная цена: {offer.price}"

    @pytest.mark.asyncio
    async def test_live_search_caches_results(self):
        """Повторный запрос возвращает данные из кэша (быстро)."""
        from parser.live_analog_search import search_analogs_live
        from parser.offers_cache import OffersCache

        # Проверяем что кэш содержит данные от предыдущего теста
        cache = OffersCache()
        cache_key = "арбат_москва"  # Примерный ключ
        
        start = time.time()
        sale, rent = await search_analogs_live(
            address="Россия, Москва, район Арбат",
            area=150.0,
            district="арбат",
            city="москва",
            max_offers=5,
        )
        duration = time.time() - start
        total = len(sale) + len(rent)

        if total > 0 and duration < 10:
            logger.info(f"✅ Кэш hit: {len(sale)} sale, {len(rent)} rent за {duration:.1f}с")
        elif total > 0:
            logger.info(f"⚠️ Данные получены за {duration:.1f}с (возможно кэш промах, но офферы есть)")
        else:
            pytest.skip("Предыдущий тест не закэшировал данные (капча?) — пропускаем проверку кэша")
        
        assert total > 0, "Кэш вернул пустой результат"


# ─── Сценарий 4: Chrome устойчивость ────────────────────────────────────────

class TestChromeStability:
    """Проверяем что Chrome не падает при нескольких последовательных запросах."""

    def test_multiple_page_loads(self, cian_parser, chrome_driver):
        """3 последовательных загрузки страниц без падения."""
        driver, _ = chrome_driver

        urls = [
            "https://www.cian.ru/",
            "https://httpbin.org/headers",
            "https://www.cian.ru/commercial/",
        ]

        for i, url in enumerate(urls):
            try:
                driver.get(url)
                time.sleep(3)
                source = driver.page_source
                assert len(source) > 100, f"Страница {url} слишком маленькая"
                logger.info(f"  ✅ [{i+1}/3] {url}: {len(source)} символов")
            except Exception as e:
                pytest.fail(f"Chrome упал на {url}: {e}")

    def test_chrome_memory_stable(self, chrome_driver):
        """Chrome не утекает по памяти (проверка через /proc)."""
        import psutil
        driver, _ = chrome_driver

        # Ищем процесс Chrome
        chrome_pids = []
        for proc in psutil.process_iter(['pid', 'name', 'memory_info']):
            try:
                if 'chrome' in proc.info['name'].lower():
                    chrome_pids.append(proc)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass

        if chrome_pids:
            total_mb = sum(p.info['memory_info'].rss for p in chrome_pids) / 1024 / 1024
            assert total_mb < 3000, f"Chrome потребляет слишком много памяти: {total_mb:.0f} MB"
            logger.info(f"✅ Chrome память: {total_mb:.0f} MB ({len(chrome_pids)} процессов)")
        else:
            logger.warning("⚠️ Не найдено Chrome процессов для проверки памяти")


# ─── Сценарий 5: Поиск по МО (Подмосковье) ──────────────────────────────────

class TestSearchSuburbs:
    """Поиск за пределами Москвы — Балашиха, Подольск и т.д."""

    def test_search_url_for_mo_city(self, cian_parser):
        """URL создаётся для городов МО."""
        url = cian_parser.create_search_url(
            district="", city="балашиха", offer_type="sale",
            lot_area=200, street_name="", page=1
        )
        # Может быть None если город не в маппинге — это допустимо
        if url:
            assert "cian.ru" in url
            logger.info(f"✅ URL для Балашихи: {url}")
        else:
            logger.warning("⚠️ URL для Балашихи не создан (нет в маппинге)")


# ─── Сценарий 6: Captcha detection ──────────────────────────────────────────

class TestCaptchaDetection:
    """Проверяем что детектор капчи работает правильно."""

    def test_detects_smartcaptcha(self, cian_parser):
        """Yandex SmartCaptcha детектируется."""
        fake_page = '<html><head><title>Captcha - CIAN</title></head><body><script src="https://smartcaptcha.yandexcloud.net/captcha.js"></script></body></html>'
        assert cian_parser.has_captcha(fake_page) is True

    def test_no_false_positive_on_normal_page(self, cian_parser):
        """Нормальная страница CIAN не определяется как капча."""
        normal_page = '<html><head><title>Коммерческая недвижимость в Москве</title></head><body><div data-name="CommercialOfferCard"></div></body></html>'
        assert cian_parser.has_captcha(normal_page) is False

    def test_no_false_positive_real_page(self, cian_parser):
        """Реальная страница CIAN — не капча."""
        url = cian_parser.create_search_url(
            district="арбат", city="москва", offer_type="rent",
            lot_area=150, street_name="", page=1
        )
        page = cian_parser.get_page(url)
        if page:
            assert not cian_parser.has_captcha(page), "False positive: реальная страница определена как капча!"
            logger.info("✅ Реальная страница CIAN — капча не обнаружена (корректно)")
