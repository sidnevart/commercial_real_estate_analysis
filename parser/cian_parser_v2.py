"""
Новая версия парсера CIAN с статичным маппингом районов и умной пагинацией
"""

import os
import signal
import sys
import time
import logging
import shutil
import random
import json
import re
import urllib.parse
from typing import List, Tuple, Dict, Optional, Any
from bs4 import BeautifulSoup
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import undetected_chromedriver as uc
from selenium.common.exceptions import NoSuchElementException, TimeoutException, WebDriverException
from fake_useragent import UserAgent
import requests
from parser.retry import retry
from parser.offers_cache import offers_cache
from parser.threaded_parser import threaded_processor
from fuzzywuzzy import process, fuzz
from parser.cian_street_registry import CianStreetRegistry, normalize_city_name, normalize_street_name
from core.models import Lot, Offer
from core.config import CONFIG
from parser.chrome_runtime import detect_chrome_major, should_use_headless
from pathlib import Path 
import orjson



try:
    import psutil
    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("cian_parser_v2")
MOSCOW_OBLAST_REGION_ID = 4593
CIAN_PAGE_LOAD_TIMEOUT_SEC = int(CONFIG.get("cian_page_load_timeout_sec", 45))
CIAN_SEARCH_LINKS_WAIT_SEC = int(CONFIG.get("cian_search_links_wait_sec", 30))
CIAN_SEARCH_LINKS_SPARSE_WAIT_SEC = int(CONFIG.get("cian_search_links_sparse_wait_sec", 18))

CIAN_MAIN_URL = "https://cian.ru/"
CIAN_DISTRICTS = "https://www.cian.ru/api/geo/get-districts-tree/?locationId=1"
CIAN_GEOCODE = "https://www.cian.ru/api/geo/geocode-cached/?request={}"
CIAN_GEOCODE_FOR_SEARCH = "https://www.cian.ru/api/geo/geocoded-for-search/"

moscow_district_name_to_cian_id: dict[str, int] | None = None
SEGMENT_QUERY_SPECS = {
    "office": {
        "offer_type": "offices",
        "params": {
            "office_type[0]": "1",
        },
    },
    "retail": {
        "offer_type": "offices",
        "params": {
            "office_type[0]": "2",
        },
    },
    "warehouse": {
        "offer_type": "offices",
        "params": {
            "office_type[0]": "3",
        },
    },
    "industrial": {
        "offer_type": "offices",
        "params": {
            "office_type[0]": "7",
        },
    },
    "building": {
        "offer_type": "offices",
        "params": {
            "office_type[0]": "11",
        },
    },
    "land": {
        "offer_type": "offices",
        "params_by_deal": {
            "sale": {
                "cats[0]": "commercialLandSale",
            },
            "rent": {
                "cats[0]": "commercialLandRent",
            },
        },
    },
}


def get_listing_links_wait_timeout(url: str) -> int:
    """
    Возвращает timeout ожидания ссылок на listing page.

    Для редких non-office сегментов по МО сокращаем ожидание сильнее:
    если страница пустая/капченная, нужно быстрее пройти в fallback, а не
    тратить почти весь live timeout на один URL.
    """
    normalized_url = (url or "").lower()
    if "cat.php" not in normalized_url:
        return CIAN_SEARCH_LINKS_WAIT_SEC

    parsed = urllib.parse.urlparse(normalized_url)
    query = urllib.parse.parse_qs(parsed.query)
    region = (query.get("region") or [""])[0]

    is_non_office = (
        "office_type[0]=2" in normalized_url
        or "office_type[0]=3" in normalized_url
        or "office_type[0]=7" in normalized_url
        or "office_type[0]=11" in normalized_url
        or "cats[0]=commerciallandsale" in normalized_url
        or "cats[0]=commerciallandrent" in normalized_url
    )
    is_moscow = region == "1" or "moskva.cian.ru" in normalized_url
    if is_non_office and not is_moscow:
        return CIAN_SEARCH_LINKS_SPARSE_WAIT_SEC
    return CIAN_SEARCH_LINKS_WAIT_SEC

class CianParserV2:
    def __init__(self, driver=None, skip_driver_init: bool = False):
        self.driver = driver
        self.first_tab = None
        self.moscow_districts = {}
        self.mo_cities = {}
        self._address_filter_cache = {}
        self._street_id_cache = {}  # Cache for find_street_id results
        self._location_id_cache: dict = {}  # Cache for find_location_id_by_coords
        self.street_registry: Optional[CianStreetRegistry] = None
        self._external_driver = driver is not None or skip_driver_init

        try:
            self.street_registry = CianStreetRegistry()
        except Exception as e:
            log.warning(f"⚠️ Не удалось инициализировать CIAN street registry: {e}")
            self.street_registry = None
        
        if not self._external_driver:
            # All production paths share ChromeSingleton so proxy, headless
            # mode, driver version, and restart behavior stay consistent.
            from parser.chrome_singleton import get_chrome

            self.driver = get_chrome().get_driver()
            self._external_driver = True
        self.load_static_district_mapping()

    def parse_single_offer_with_driver(self, driver, offer_url: str, lot_uuid: str, offer_type: str, lot_area: float) -> Optional[Offer]:
        try:
            offer_page = self.get_page_with_driver(driver, offer_url)
            if not offer_page:
                return None
            
            offer = self.extract_offer_data(offer_page, offer_url, lot_uuid, offer_type, lot_area)
            if offer:
                try:
                    
                    offer.district, city_offer = self.extract_district_and_city(offer.address)
                except Exception as e:
                    log.warning(f"❌ Ошибка определения района: {e}")
                    offer.district = "Неизвестно"
                
                return offer
            return None
            
        except Exception as e:
            log.error(f"❌ Ошибка парсинга объявления {offer_url}: {e}")
            return None

    @retry(retries=3, base_delay=2.0, exceptions=(TimeoutException, WebDriverException))
    def get_page_with_driver(self, driver, url: str) -> Optional[str]:
        try:
            log.debug(f"🔍 Загрузка с внешним драйвером: {url}")

            driver.get(url)

            time.sleep(random.uniform(2, 4))

            page_source = driver.page_source

            # ИСПРАВЛЕНО: используем более точные индикаторы блокировки (как в старом проекте)
            # НЕ проверяем слово 'blocked' — оно встречается в нормальном HTML CIAN
            blocking_indicators = [
                'доступ ограничен',
                'доступ заблокирован',
                'access denied',
                'access is blocked',
                'вы заблокированы'
            ]
            if any(indicator in page_source.lower() for indicator in blocking_indicators):
                log.warning(f"⚠️ Обнаружена блокировка на {url}")
                return None

            return page_source

        except (TimeoutException, WebDriverException):
            # Транзитные ошибки Selenium — пробрасываем наружу, чтобы @retry повторил попытку.
            # После исчерпания попыток исключение дойдёт до вызывающей стороны
            # (parse_single_offer_with_driver), которая тоже защищена except Exception.
            log.warning(f"⏳ Транзитная ошибка загрузки страницы {url} — ретрай")
            raise
        except Exception as e:
            log.error(f"❌ Ошибка загрузки страницы {url}: {e}")
            return None

    def _close_popups_with_driver(self, driver) -> int:
        """Закрытие попапов с использованием внешнего драйвера"""
        closed_count = 0
        popup_selectors = [
            'button[data-name="CookiesAgreementButton"]',
            '[data-name="ModalClose"]',
            'button[aria-label="Закрыть"]',
            'button[aria-label="close"]',
            '[class*="modal"] [class*="close"]',
        ]
        
        for selector in popup_selectors:
            try:
                elements = driver.find_elements(By.CSS_SELECTOR, selector)
                for elem in elements:
                    try:
                        if elem.is_displayed():
                            elem.click()
                            closed_count += 1
                            time.sleep(0.2)
                    except Exception:
                        pass
            except Exception:
                pass
        
        # JS cleanup
        try:
            driver.execute_script("""
                document.querySelectorAll('[class*="overlay"]').forEach(el => {
                    if (getComputedStyle(el).position === 'fixed') el.remove();
                });
                document.body.style.overflow = 'auto';
            """)
        except Exception:
            pass
        
        return closed_count

    @staticmethod
    def _detect_chrome_version():
        """Определить major-версию установленного Google Chrome."""
        return detect_chrome_major()
        
    def initialize_driver(self) -> None:
        log.info("🚀 Инициализация СТАБИЛЬНОГО undetected_chromedriver...")
        
        try:
            if self.driver:
                try:
                    self.driver.quit()
                    time.sleep(5)  
                except:
                    pass
            
            if PSUTIL_AVAILABLE:
                try:
                    import psutil
                    killed_count = 0
                    for process in psutil.process_iter(['pid', 'name', 'cmdline']):
                        try:
                            if 'chrome' in process.info['name'].lower():
                                cmdline = ' '.join(process.info['cmdline'] or [])
                                if 'undetected_chromedriver' in cmdline or 'chromedriver' in cmdline:
                                    process.kill()
                                    killed_count += 1
                        except (psutil.NoSuchProcess, psutil.AccessDenied):
                            pass
                    
                    if killed_count > 0:
                        log.info(f"🔫 Убито {killed_count} старых процессов Chrome")
                        time.sleep(3)  
                    
                except Exception as e:
                    log.warning(f"Ошибка при очистке процессов: {e}")
            
            import tempfile
            import glob
            
            try:
                temp_patterns = [
                    '/tmp/undetected_chromedriver*',
                    '/tmp/chrome_*',
                    '/var/folders/*/T/undetected_chromedriver*',
                    os.path.expanduser('~/Library/Application Support/undetected_chromedriver*')
                ]
                
                for pattern in temp_patterns:
                    for temp_file in glob.glob(pattern):
                        try:
                            if os.path.isfile(temp_file):
                                os.remove(temp_file)
                            elif os.path.isdir(temp_file):
                                shutil.rmtree(temp_file, ignore_errors=True)
                        except:
                            pass
                            
            except Exception as e:
                log.warning(f"Ошибка очистки временных файлов: {e}")
            
            os.environ['CHROME_LOG_FILE'] = '/dev/null'
            if sys.platform != 'darwin':
                os.environ['DISPLAY'] = os.environ.get('DISPLAY', ':99')
            os.environ['XVFB_WHD'] = '1920x1080x24'
            
            # По умолчанию: НЕ headless, используем Xvfb (виртуальный дисплей)
            # Xvfb обходит капчу CIAN, т.к. Chrome не детектируется как headless
            use_headless = should_use_headless()
            if use_headless:
                os.environ['CHROME_HEADLESS'] = '1'
                log.info("🖥️ Запуск в headless режиме")
            else:
                log.info("👁️ Запуск через Xvfb (виртуальный дисплей)")
            
            max_attempts = 3
            for attempt in range(max_attempts):
                try:
                    log.info(f"🔧 Попытка создания драйвера {attempt + 1}/{max_attempts}...")
                    
                    # Создаем НОВЫЙ ChromeOptions для каждой попытки (важно!)
                    opts = uc.ChromeOptions()
                    
                    # НЕ добавляем --headless вручную!
                    # UC сам управляет headless через параметр headless=
                    
                    # Минимальные флаги для серверного окружения
                    opts.add_argument('--no-sandbox')
                    opts.add_argument('--disable-dev-shm-usage')
                    opts.add_argument('--disable-gpu')
                    opts.add_argument('--disable-extensions')
                    opts.add_argument('--disable-plugins')
                    # НЕ используем --disable-javascript — CIAN показывает Captcha!
                    # НЕ используем --disable-images — маркер бота
                    # НЕ ставим фиксированный user-agent — UC сам патчит его
                    opts.add_argument('--ignore-certificate-errors')
                    opts.add_argument('--ignore-ssl-errors')
                    opts.add_argument('--disable-background-timer-throttling')
                    opts.add_argument('--disable-renderer-backgrounding')
                    opts.add_argument('--disable-backgrounding-occluded-windows')
                    opts.add_argument('--disable-ipc-flooding-protection')
                    opts.add_argument('--disable-background-networking')
                    opts.add_argument('--disable-default-apps')
                    opts.add_argument('--disable-sync')
                    opts.add_argument('--disable-component-update')
                    opts.add_argument('--no-first-run')
                    opts.add_argument('--no-default-browser-check')
                    opts.add_argument('--disable-logging')
                    opts.add_argument('--log-level=3')
                    opts.add_argument('--disable-hang-monitor')
                    opts.add_argument('--disable-popup-blocking')
                    opts.add_argument('--disable-prompt-on-repost')
                    opts.add_argument('--disable-domain-reliability')
                    opts.add_argument('--disable-component-extensions-with-background-pages')
                    
                    profile_dir = f'/tmp/chrome_profile_stable_{int(time.time())}_{random.randint(10000, 99999)}'
                    opts.add_argument(f'--user-data-dir={profile_dir}')
                    
                    opts.add_argument('--disable-blink-features=AutomationControlled')
                    opts.add_argument('--window-size=1920,1080')
                    # НЕ используем --single-process и --no-zygote:
                    # Chrome 145 крашится на cian.ru в single-process mode
                    
                    opts.page_load_strategy = 'eager'
                    
                    # version_main — передаём обнаруженную версию Chrome
                    chrome_major = self._detect_chrome_version()
                    log.info(f"🔍 Версия Chrome: {chrome_major or 'auto'}")
                    
                    self.driver = uc.Chrome(
                        options=opts,
                        **({"headless": "new"} if use_headless else {}),
                        version_main=chrome_major,
                        keep_alive=True,  
                        service_args=[
                            '--verbose',
                            '--log-path=/tmp/chromedriver_stable.log',
                            '--whitelisted-ips=',
                        ]
                    )
                    
                    self.driver.set_page_load_timeout(120)
                    self.driver.implicitly_wait(30)
                    
                    log.info("✅ Драйвер создан, начинаем тестирование...")
                    
                    try:
                        handles = self.driver.window_handles
                        log.info(f"📱 Найдено {len(handles)} окон")
                        
                        route_url = "https://api.ipify.org?format=json"
                        log.info("🔌 Проверка фактического маршрута: %s", route_url)
                        self.driver.get(route_url)
                        time.sleep(2)

                        route_source = self.driver.page_source or ""
                        ip_match = re.search(r'"ip"\s*:\s*"([0-9a-fA-F:.]+)"', route_source)
                        if not ip_match:
                            raise Exception(
                                f"Не удалось подтвердить сетевой маршрут: {route_source[:160]}"
                            )
                        log.info("✅ Exit IP Chrome: %s", ip_match.group(1))

                        log.info("🔧 Тест CIAN...")
                        try:
                            self.driver.get("https://www.cian.ru/")
                            time.sleep(5)

                            cian_source = self.driver.page_source or ""
                            cian_lower = cian_source.lower()
                            if not cian_source.strip() or 'cian' not in cian_lower:
                                raise Exception("CIAN test returned an empty or unrelated page")
                            if self.has_captcha(cian_source):
                                raise Exception("CIAN returned captcha/WAF block")

                            log.info("✅ CIAN загружен успешно (HTML=%s)", len(cian_source))
                            self.first_tab = self.driver.current_window_handle
                            log.info(f"📱 Главная вкладка: {self.first_tab}")
                            log.info("✅ Драйвер Chrome успешно инициализирован и протестирован")
                            return

                        except Exception as cian_error:
                            log.error(f"❌ Ошибка теста CIAN: {cian_error}")
                            raise
                            
                    except Exception as test_error:
                        log.error(f"❌ Драйвер не прошел тестирование: {test_error}")
                        
                        try:
                            self.driver.quit()
                            time.sleep(3)
                        except:
                            pass
                        
                        if attempt < max_attempts - 1:
                            log.info(f"🔄 Повторная попытка через 10 секунд...")
                            time.sleep(10)
                            continue
                        else:
                            raise Exception("All driver creation attempts failed")
                            
                except Exception as e:
                    log.error(f"❌ Ошибка создания драйвера (попытка {attempt + 1}): {e}")
                    
                    if attempt < max_attempts - 1:
                        log.info(f"🔄 Повторная попытка через 15 секунд...")
                        time.sleep(15)
                        continue
                    else:
                        log.error("❌ Все попытки создания драйвера провалены")
                        raise Exception("Driver creation failed after all attempts")
            
        except Exception as e:
            log.error(f"❌ Критическая ошибка инициализации драйвера: {e}")
            raise
    
    def load_static_district_mapping(self) -> None:
        log.info("🔍 Загрузка статичного маппинга районов...")
        
        cian_districts_data = [
            {"id":4,"name":"ЦАО","type":"Okrug","childs":[{"id":13,"name":"Арбат","type":"Raion"},{"id":14,"name":"Басманный","type":"Raion"},{"id":15,"name":"Замоскворечье","type":"Raion"},{"id":16,"name":"Красносельский","type":"Raion"},{"id":17,"name":"Мещанский","type":"Raion"},{"id":18,"name":"Пресненский","type":"Raion"},{"id":19,"name":"Таганский","type":"Raion"},{"id":20,"name":"Тверской","type":"Raion"},{"id":21,"name":"Хамовники","type":"Raion"},{"id":22,"name":"Якиманка","type":"Raion"}]},
            {"id":5,"name":"САО","type":"Okrug","childs":[{"id":23,"name":"Аэропорт","type":"Raion"},{"id":24,"name":"Беговой","type":"Raion"},{"id":25,"name":"Бескудниковский","type":"Raion"},{"id":26,"name":"Войковский","type":"Raion"},{"id":27,"name":"Восточное Дегунино","type":"Raion"},{"id":28,"name":"Головинский","type":"Raion"},{"id":29,"name":"Дмитровский","type":"Raion"},{"id":30,"name":"Западное Дегунино","type":"Raion"},{"id":31,"name":"Коптево","type":"Raion"},{"id":32,"name":"Левобережный","type":"Raion"},{"id":33,"name":"Молжаниновский","type":"Raion"},{"id":34,"name":"Савеловский","type":"Raion"},{"id":35,"name":"Сокол","type":"Raion"},{"id":36,"name":"Тимирязевский","type":"Raion"},{"id":37,"name":"Ховрино","type":"Raion"},{"id":38,"name":"Хорошевский","type":"Raion"}]},
            {"id":6,"name":"СВАО","type":"Okrug","childs":[{"id":39,"name":"Алексеевский","type":"Raion"},{"id":40,"name":"Алтуфьевский","type":"Raion"},{"id":41,"name":"Бабушкинский","type":"Raion"},{"id":42,"name":"Бибирево","type":"Raion"},{"id":43,"name":"Бутырский","type":"Raion"},{"id":44,"name":"Лианозово","type":"Raion"},{"id":45,"name":"Лосиноостровский","type":"Raion"},{"id":46,"name":"Марфино","type":"Raion"},{"id":47,"name":"Марьина роща","type":"Raion"},{"id":48,"name":"Останкинский","type":"Raion"},{"id":49,"name":"Отрадное","type":"Raion"},{"id":50,"name":"Ростокино","type":"Raion"},{"id":51,"name":"Свиблово","type":"Raion"},{"id":53,"name":"Северное Медведково","type":"Raion"},{"id":52,"name":"Северный","type":"Raion"},{"id":54,"name":"Южное Медведково","type":"Raion"},{"id":55,"name":"Ярославский","type":"Raion"}]},
            {"id":7,"name":"ВАО","type":"Okrug","childs":[{"id":56,"name":"Богородское","type":"Raion"},{"id":57,"name":"Вешняки","type":"Raion"},{"id":59,"name":"Восточное Измайлово","type":"Raion"},{"id":58,"name":"Восточный","type":"Raion"},{"id":60,"name":"Гольяново","type":"Raion"},{"id":61,"name":"Ивановское","type":"Raion"},{"id":62,"name":"Измайлово","type":"Raion"},{"id":63,"name":"Косино-Ухтомский","type":"Raion"},{"id":64,"name":"Метрогородок","type":"Raion"},{"id":65,"name":"Новогиреево","type":"Raion"},{"id":66,"name":"Новокосино","type":"Raion"},{"id":67,"name":"Перово","type":"Raion"},{"id":68,"name":"Преображенское","type":"Raion"},{"id":69,"name":"Северное Измайлово","type":"Raion"},{"id":70,"name":"Соколиная гора","type":"Raion"},{"id":71,"name":"Сокольники","type":"Raion"}]},
            {"id":8,"name":"ЮВАО","type":"Okrug","childs":[{"id":72,"name":"Выхино-Жулебино","type":"Raion"},{"id":73,"name":"Капотня","type":"Raion"},{"id":74,"name":"Кузьминки","type":"Raion"},{"id":75,"name":"Лефортово","type":"Raion"},{"id":76,"name":"Люблино","type":"Raion"},{"id":77,"name":"Марьино","type":"Raion"},{"id":78,"name":"Некрасовка","type":"Raion"},{"id":79,"name":"Нижегородский","type":"Raion"},{"id":80,"name":"Печатники","type":"Raion"},{"id":81,"name":"Рязанский","type":"Raion"},{"id":82,"name":"Текстильщики","type":"Raion"},{"id":83,"name":"Южнопортовый","type":"Raion"}]},
            {"id":9,"name":"ЮАО","type":"Okrug","childs":[{"id":84,"name":"Бирюлево Восточное","type":"Raion"},{"id":85,"name":"Бирюлево Западное","type":"Raion"},{"id":86,"name":"Братеево","type":"Raion"},{"id":87,"name":"Даниловский","type":"Raion"},{"id":88,"name":"Донской","type":"Raion"},{"id":89,"name":"Зябликово","type":"Raion"},{"id":90,"name":"Москворечье-Сабурово","type":"Raion"},{"id":91,"name":"Нагатино-Садовники","type":"Raion"},{"id":92,"name":"Нагатинский затон","type":"Raion"},{"id":93,"name":"Нагорный","type":"Raion"},{"id":94,"name":"Орехово-Борисово Северное","type":"Raion"},{"id":95,"name":"Орехово-Борисово Южное","type":"Raion"},{"id":96,"name":"Царицыно","type":"Raion"},{"id":97,"name":"Чертаново Северное","type":"Raion"},{"id":98,"name":"Чертаново Центральное","type":"Raion"},{"id":99,"name":"Чертаново Южное","type":"Raion"}]},
            {"id":10,"name":"ЮЗАО","type":"Okrug","childs":[{"id":100,"name":"Академический","type":"Raion"},{"id":101,"name":"Гагаринский","type":"Raion"},{"id":102,"name":"Зюзино","type":"Raion"},{"id":103,"name":"Коньково","type":"Raion"},{"id":104,"name":"Котловка","type":"Raion"},{"id":105,"name":"Ломоносовский","type":"Raion"},{"id":106,"name":"Обручевский","type":"Raion"},{"id":107,"name":"Северное Бутово","type":"Raion"},{"id":108,"name":"Теплый Стан","type":"Raion"},{"id":109,"name":"Черемушки","type":"Raion"},{"id":110,"name":"Южное Бутово","type":"Raion"},{"id":111,"name":"Ясенево","type":"Raion"}]},
            {"id":11,"name":"ЗАО","type":"Okrug","childs":[{"id":112,"name":"Внуково","type":"Raion"},{"id":113,"name":"Дорогомилово","type":"Raion"},{"id":114,"name":"Крылатское","type":"Raion"},{"id":115,"name":"Кунцево","type":"Raion"},{"id":116,"name":"Можайский","type":"Raion"},{"id":117,"name":"Ново-Переделкино","type":"Raion"},{"id":118,"name":"Очаково-Матвеевское","type":"Raion"},{"id":119,"name":"Проспект Вернадского","type":"Raion"},{"id":120,"name":"Раменки","type":"Raion"},{"id":121,"name":"Солнцево","type":"Raion"},{"id":122,"name":"Тропарево-Никулино","type":"Raion"},{"id":123,"name":"Филевский парк","type":"Raion"},{"id":124,"name":"Фили-Давыдково","type":"Raion"},{"id":349,"name":"Конезавод","type":"Poselenie"},{"id":348,"name":"Рублёво-Архангельское","type":"Poselenie"},{"id":350,"name":"Сколково","type":"Poselenie"}]},
            {"id":1,"name":"СЗАО","type":"Okrug","childs":[{"id":125,"name":"Куркино","type":"Raion"},{"id":126,"name":"Митино","type":"Raion"},{"id":127,"name":"Покровское-Стрешнево","type":"Raion"},{"id":128,"name":"Северное Тушино","type":"Raion"},{"id":129,"name":"Строгино","type":"Raion"},{"id":130,"name":"Хорошево-Мневники","type":"Raion"},{"id":131,"name":"Щукино","type":"Raion"},{"id":132,"name":"Южное Тушино","type":"Raion"}]},
            {"id":151,"name":"ЗелАО","type":"Okrug","childs":[{"id":154,"name":"Крюково","type":"Raion"},{"id":355,"name":"Матушкино","type":"Raion"},{"id":152,"name":"Матушкино-Савёлки","type":"Raion"},{"id":153,"name":"Панфиловский","type":"Raion"},{"id":356,"name":"Савёлки","type":"Raion"},{"id":357,"name":"Силино","type":"Raion"},{"id":358,"name":"Старое Крюково","type":"Raion"}]},
            {"id":325,"name":"НАО (Новомосковский)","type":"Okrug","childs":[{"id":328,"name":"Внуковское","type":"Poselenie"},{"id":327,"name":"Воскресенское","type":"Poselenie"},{"id":329,"name":"Десёновское","type":"Poselenie"},{"id":330,"name":"Кокошкино","type":"Poselenie"},{"id":331,"name":"Марушкинское","type":"Poselenie"},{"id":332,"name":"Московский","type":"Poselenie"},{"id":333,"name":"Мосрентген","type":"Poselenie"},{"id":334,"name":"Рязановское","type":"Poselenie"},{"id":335,"name":"Сосенское","type":"Poselenie"},{"id":336,"name":"Филимонковское","type":"Poselenie"},{"id":337,"name":"Щербинка","type":"Poselenie"}]},
            {"id":4334,"name":"Новая Москва","type":"Raion"},
            {"id":326,"name":"ТАО (Троицкий)","type":"Okrug","childs":[{"id":338,"name":"Вороновское","type":"Poselenie"},{"id":339,"name":"Киевский","type":"Poselenie"},{"id":340,"name":"Клёновское","type":"Poselenie"},{"id":341,"name":"Краснопахорское","type":"Poselenie"},{"id":342,"name":"Михайлово-Ярцевское","type":"Poselenie"},{"id":343,"name":"Новофёдоровское","type":"Poselenie"},{"id":344,"name":"Первомайское","type":"Poselenie"},{"id":345,"name":"Роговское","type":"Poselenie"},{"id":346,"name":"Троицк","type":"Poselenie"},{"id":347,"name":"Щаповское","type":"Poselenie"}]}
        ]
        
        districts_count = 0
        for okrug in cian_districts_data:
            if 'childs' in okrug:
                for district in okrug['childs']:
                    district_name = district.get('name', '').strip()
                    district_id = district.get('id')
                    
                    if district_name and district_id:
                        normalized_name = district_name.lower()
                        self.moscow_districts[normalized_name] = district_id
                        self.add_normalized_variants(normalized_name, district_id)
                        districts_count += 1
        
        self.mo_cities = {
            'балашиха': {'subdomain': 'balashikha', 'region_id': 1752},
            'люберцы': {'subdomain': 'lyubertsy', 'region_id': 1753},
            'красногорск': {'subdomain': 'krasnogorsk', 'region_id': 1754},
            'одинцово': {'subdomain': 'odintsovo', 'region_id': 1755},
            'королёв': {'subdomain': 'korolev', 'region_id': 1756},
            'мытищи': {'subdomain': 'mitishy', 'region_id': 1757},
            'химки': {'subdomain': 'khimki', 'region_id': 1758},
            'подольск': {'subdomain': 'podolsk', 'region_id': 1759},
            'домодедово': {'subdomain': 'domodedovo', 'region_id': 1760},
            'щёлково': {'subdomain': 'schelkovo', 'region_id': 1761},
            'егорьевск': {'subdomain': 'egorievsk', 'region_id': 1762},
            'серпухов': {'subdomain': 'serpukhov', 'region_id': 1763},
            'электросталь': {'subdomain': 'elektrostal', 'region_id': 1764},
            'коломна': {'subdomain': 'kolomna', 'region_id': 1765},
            'жуковский': {'subdomain': 'zhukovsky', 'region_id': 1766},
            'орехово-зуево': {'subdomain': 'orekhovo-zuevo', 'region_id': 1767},
            'ногинск': {'subdomain': 'noginsk', 'region_id': 1768},
            'клин': {'subdomain': 'klin', 'region_id': 1769},
            'воскресенск': {'subdomain': 'voskresensk', 'region_id': 1770},
            'дмитров': {'subdomain': 'dmitrov', 'region_id': 1771},
            'пушкино': {'subdomain': 'pushkino', 'region_id': 1772},
            'реутов': {'subdomain': 'reutov', 'region_id': 1773},
            'долгопрудный': {'subdomain': 'dolgoprudny', 'region_id': 1774},
            'видное': {'subdomain': 'vidnoe', 'region_id': 1775},
        }
        
        log.info(f"✅ Загружено {districts_count} районов и {len(self.mo_cities)} городов МО")
        log.info(f"📊 Всего вариантов названий: {len(self.moscow_districts)}")
    
    def add_normalized_variants(self, normalized_name: str, district_id: int) -> None:
        
        district_normalized = re.sub(r'(?:ский|ський|цкий|кий)$', '', normalized_name)
        if district_normalized != normalized_name:
            self.moscow_districts[district_normalized] = district_id
        
        special_variants = {
            'черемушки': ['черёмушки'],
            'филевский парк': ['филёвский парк'],
            'западное дегунино': ['дегунино'],
            'восточное дегунино': ['дегунино'],
            'ново-переделкино': ['переделкино'],
            'соколиная гора': ['соколиная'],
            'марьина роща': ['марьина'],
            'выхино-жулебино': ['выхино', 'жулебино'],
            'орехово-борисово северное': ['орехово-борисово'],
            'орехово-борисово южное': ['орехово-борисово'],
            'чертаново северное': ['чертаново'],
            'чертаново центральное': ['чертаново'],
            'чертаново южное': ['чертаново'],
            'бирюлево восточное': ['бирюлево'],
            'бирюлево западное': ['бирюлево'],
            'москворечье-сабурово': ['москворечье', 'сабурово'],
            'нагатино-садовники': ['нагатино', 'садовники'],
            'очаково-матвеевское': ['очаково', 'матвеевское'],
            'тропарево-никулино': ['тропарево', 'никулино'],
            'фили-давыдково': ['фили', 'давыдково'],
            'хорошево-мневники': ['хорошево', 'мневники'],
            'покровское-стрешнево': ['покровское', 'стрешнево'],
            'косино-ухтомский': ['косино', 'ухтомский'],
            'проспект вернадского': ['вернадского'],
            'северное тушино': ['тушино'],
            'южное тушино': ['тушино'],
            'северное медведково': ['медведково'],
            'южное медведково': ['медведково'],
            'северное бутово': ['бутово'],
            'южное бутово': ['бутово'],
            'северное измайлово': ['измайлово'],
            'восточное измайлово': ['измайлово'],
            'матушкино-савёлки': ['матушкино', 'савёлки'],
            'старое крюково': ['крюково'],
        }
        
        if normalized_name in special_variants:
            for variant in special_variants[normalized_name]:
                self.moscow_districts[variant] = district_id
    
    def find_district_id_static(self, district: str) -> Optional[int]:
        if not district:
            return None
        
        search_district = district.lower().strip()
        
        if search_district in self.moscow_districts:
            district_id = self.moscow_districts[search_district]
            log.info(f"✅ Найден район: '{district}' → {district_id}")
            return district_id
        
        for district_name, district_id in self.moscow_districts.items():
            if search_district in district_name or district_name in search_district:
                log.info(f"✅ Найден район (частично): '{district}' ~ '{district_name}' → {district_id}")
                return district_id
        
        search_clean = re.sub(r'(?:ский|ський|цкий|кий)$', '', search_district)
        if search_clean != search_district:
            for district_name, district_id in self.moscow_districts.items():
                district_clean = re.sub(r'(?:ский|ський|цкий|кий)$', '', district_name)
                if search_clean == district_clean:
                    log.info(f"✅ Найден район (без окончаний): '{district}' → {district_id}")
                    return district_id
        
        if ' ' in search_district:
            first_word = search_district.split()[0]
            for district_name, district_id in self.moscow_districts.items():
                if first_word in district_name:
                    log.info(f"✅ Найден район (первое слово): '{district}' → {district_id}")
                    return district_id
        
        log.warning(f"❌ Район '{district}' не найден")
        return None
    
    def _apply_cian_city_aliases(self, city: str) -> str:
        """Нормализует название МО-города по CIAN-алиасам (балашихинский→балашиха и т.п.)."""
        if not city:
            return city
        city_norm = city.lower().strip().replace("ё", "е")
        aliases = {
            "балашихинский": "балашиха",
            "люберецкий": "люберцы",
            "красногорский": "красногорск",
            "одинцовский": "одинцово",
            "королевский": "королёв",
            "королев": "королёв",
            "мытищинский": "мытищи",
            "химкинский": "химки",
            "подольский": "подольск",
            "домодедовский": "домодедово",
            "щелковский": "щёлково",
            "щёлковский": "щёлково",
            "егорьевский": "егорьевск",
            "серпуховский": "серпухов",
            "коломенский": "коломна",
            "жуковский": "жуковский",
            "орехово-зуевский": "орехово-зуево",
            "ногинский": "ногинск",
            "клинский": "клин",
            "воскресенский": "воскресенск",
            "дмитровский": "дмитров",
            "пушкинский": "пушкино",
            "реутовский": "реутов",
            "долгопрудненский": "долгопрудный",
            "ленинский": "видное",
            "чеховский": "чехов",
            "зарайский": "зарайск",
            "шаховской": "шаховская",
            "истринский": "истра",
        }
        return aliases.get(city_norm, city.lower().strip())

    def _extract_district_and_city_v2(self, address: str) -> Tuple[str, str]:
        """v2-ветвь: делегирует в GeocoderService.parse_structured + CIAN-алиасы."""
        from core.geocoder import GeocoderService
        parsed = GeocoderService().parse_structured(address)
        city = self._apply_cian_city_aliases(parsed.city) if parsed.city else ""
        district = parsed.locality or parsed.district or ""
        # Если city=московская_область (нет г.о.) — нормализуем
        if city == "московская_область":
            city = ""
        return district.lower().strip(), city

    def extract_district_and_city(self, address: str) -> Tuple[str, str]:
        from core.feature_flags import feature_flags
        if feature_flags.mo_address_normalization_v2:
            return self._extract_district_and_city_v2(address)

        if not address:
            return "", ""

        address_lower = address.lower().strip()
        # Нормализация нужна для "королев" -> "королёв" и подобных случаев.
        address_normalized = address_lower.replace("ё", "е")

        city_aliases: Dict[str, str] = {}
        for city_name in self.mo_cities.keys():
            city_aliases[city_name] = city_name
            city_aliases[city_name.replace("ё", "е")] = city_name
        city_aliases.update({
            "балашихинский": "балашиха",
            "люберецкий": "люберцы",
            "красногорский": "красногорск",
            "одинцовский": "одинцово",
            "королевский": "королёв",
            "королев": "королёв",
            "мытищинский": "мытищи",
            "химкинский": "химки",
            "подольский": "подольск",
            "домодедовский": "домодедово",
            "щелковский": "щёлково",
            "щёлковский": "щёлково",
            "егорьевский": "егорьевск",
            "серпуховский": "серпухов",
            "коломенский": "коломна",
            "жуковский": "жуковский",
            "орехово-зуевский": "орехово-зуево",
            "ногинский": "ногинск",
            "клинский": "клин",
            "воскресенский": "воскресенск",
            "дмитровский": "дмитров",
            "пушкинский": "пушкино",
            "реутовский": "реутов",
            "долгопрудненский": "долгопрудный",
            "ленинский": "видное",
            "ленинский городской округ": "видное",
        })

        def _rough_city_key(text: str) -> str:
            normalized = (text or "").strip().lower().replace("ё", "е")
            normalized = re.sub(r"[^а-яa-z0-9\-]+", "", normalized)
            normalized = re.sub(r"(ский|цкий|ской|ий|ый)$", "", normalized)
            normalized = re.sub(r"[аеёиоуыэюяй]+$", "", normalized)
            return normalized

        def _match_mo_city(text: str) -> str:
            text = (text or "").strip().lower().replace("ё", "е")
            if not text:
                return ""

            for alias, canonical in city_aliases.items():
                if re.search(rf"(^|[,\s]){re.escape(alias)}([,\s]|$)", text):
                    return canonical
            for alias, canonical in city_aliases.items():
                if alias in text:
                    return canonical
            rough_text = _rough_city_key(text)
            if rough_text:
                for alias, canonical in city_aliases.items():
                    if _rough_city_key(alias) == rough_text:
                        return canonical
            return ""

        city = ""
        if "москва" in address_normalized:
            city = "москва"
        elif "зеленоград" in address_normalized:
            city = "москва"
        elif (
            "вн.тер.г." in address_normalized
            or re.search(r"\b(?:цао|сао|свао|вао|ювао|юао|юзао|зао|сзао|зелао|нао|тао)\b", address_normalized)
        ):
            city = "москва"
        else:
            has_mo_marker = (
                "московская область" in address_normalized
                or "обл московская" in address_normalized
                or "московская обл" in address_normalized
                or "м.о." in address_normalized
                or "мо," in address_normalized
            )

            if has_mo_marker:
                city_patterns = [
                    r"городской округ\s+([а-яa-z0-9ё\-]+)",
                    r"([а-яa-z0-9ё\-]+)\s+городской округ",
                    r"город\s+([а-яa-z0-9ё\-]+)",
                    r"г\.?\s+([а-яa-z0-9ё\-]+)",
                ]

                for pattern in city_patterns:
                    match = re.search(pattern, address_normalized)
                    if match:
                        city = _match_mo_city(match.group(1))
                        if city:
                            break

                if not city:
                    city = _match_mo_city(address_normalized)
                if not city:
                    city = "московская_область"
            else:
                # Адреса вида "Люберцы, ул. ...", где регион не указан явно.
                city = _match_mo_city(address_normalized)

        district = ""
        if city == "москва":
            patterns = [
                r"вн\.тер\.г\.\s*муниципальный округ\s+([^,]+)",
                r"муниципальный округ\s+([^,]+)",
                r"поселение\s+([^,]+)",
                r"район\s+([^,]+?)(?=\s*,|\s+ул|\s+пер|\s+б-р|\s+пр-кт|\s+пр-т|\s+проспект|\s+шоссе|\s+наб|\s+набережная|\s+дом|$)",
                r"([а-яё\-\s]+?)\s+район(?=\s*,|\s+ул|\s+пер|\s+б-р|\s+пр-кт|\s+пр-т|\s+проспект|\s+шоссе|\s+наб|\s+набережная|\s+дом|$)",
                r"(?:цао|сао|свао|вао|ювао|юао|юзао|зао|сзао|зелао|нао|тао)[,\s]+([а-яё\-\s]+?)(?=\s*,|\s+ул|\s+пер|\s+б-р|\s+пр-кт|\s+пр-т|\s+проспект|\s+шоссе|\s+наб)",
            ]
        elif city == "московская_область" or city in self.mo_cities.keys():
            # Для МО устойчивый fallback: район = город.
            district = city if city in self.mo_cities else ""
            patterns = [
                r"городской округ\s+([а-яё\-]+)",
                r"([а-яё\-]+)\s+городской округ",
                r"г\.?\s+([а-яё\-]+)",
                r"город\s+([а-яё\-]+)",
                r"район\s+([^,]+)",
            ]
        else:
            patterns = []

        cleanup_patterns = [
            r"\s+дом\s+.*",
            r"\s+д\.?\s+.*",
            r"\s+ул\.?\s+.*",
            r"\s+улица\s+.*",
            r"\s+пер\.?\s+.*",
            r"\s+переулок\s+.*",
            r"\s+б-р\s+.*",
            r"\s+бульвар\s+.*",
            r"\s+пр-кт\s+.*",
            r"\s+пр-т\s+.*",
            r"\s+проспект\s+.*",
            r"\s+проезд\s+.*",
            r"\s+шоссе\s+.*",
            r"\s+наб\.?\s+.*",
            r"\s+набережная\s+.*",
            r"\s+микрорайон\s+.*",
            r"\s+мкр\.?\s+.*",
            r"\s+строение\s+.*",
            r"\s+стр\.?\s+.*",
        ]

        for pattern in patterns:
            match = re.search(pattern, address_lower)
            if not match:
                continue

            district_candidate = match.group(1).strip(" .,\t")
            for cleanup in cleanup_patterns:
                district_candidate = re.sub(cleanup, "", district_candidate).strip(" .,\t")

            if not district_candidate:
                continue

            if district_candidate.startswith(("ул", "улица", "пер", "переулок", "пр-", "проспект", "б-р", "бульвар")):
                continue

            if city in self.mo_cities:
                matched_mo = _match_mo_city(district_candidate)
                district = matched_mo or city
            else:
                district = district_candidate
            break

        # Доп. fallback для формата "Москва, Арбат, 10".
        if city == "москва" and not district:
            for part in [p.strip(" .,\t") for p in address_lower.split(",") if p.strip()]:
                if not part or part == "москва":
                    continue
                if part in {"россия", "рф", "цао", "сао", "свао", "вао", "ювао", "юао", "юзао", "зао", "сзао", "зелао", "нао", "тао"}:
                    continue
                if re.match(r"^\d", part):
                    continue
                if re.search(
                    r"\b(?:ул\.?|улица|пер\.?|переулок|б-р|бульвар|пр-кт|пр-т|проспект|шоссе|наб\.?|набережная|проезд)\b",
                    part,
                ):
                    continue

                part_clean = re.sub(r"\b(?:район|р-н|муниципальный округ|округ)\b", "", part).strip()
                if not part_clean:
                    continue

                if part_clean in self.moscow_districts:
                    district = part_clean
                    break

                for district_name in self.moscow_districts.keys():
                    if part_clean in district_name or district_name in part_clean:
                        district = district_name
                        break
                if district:
                    break

        return district, city
    

    def find_street_id(self, street_name: str, city: str = "") -> Optional[int]:
        if not street_name:
            return None

        # Check cache to avoid redundant expensive geocoding calls
        cache_key = f"{street_name.lower().strip()}:{city.lower().strip()}"
        if cache_key in self._street_id_cache:
            cached = self._street_id_cache[cache_key]
            log.info(f"📍 Кэш улицы: '{street_name}' → {cached}")
            return cached

        result = self._find_street_id_impl(street_name, city)
        self._street_id_cache[cache_key] = result
        return result

    def _find_street_id_impl(self, street_name: str, city: str = "") -> Optional[int]:
        """
        Стратегия поиска street_id:
        1) локальный SQLite/JSON реестр;
        2) внешний resolver-сервис (если задан CIAN_STREET_RESOLVER_URL);
        3) прямой вызов CIAN API через HTTP/Selenium (если включено).
        """
        normalized_street = normalize_street_name(street_name)
        normalized_city = normalize_city_name(city)
        if not normalized_street:
            return None

        # 1) локальный lookup
        if self.street_registry:
            local_id = self.street_registry.find(normalized_street, normalized_city)
            if local_id:
                log.info(
                    f"✅ street_id из локального реестра: '{street_name}'"
                    f" ({normalized_city or 'any'}) -> {local_id}"
                )
                return local_id

        # 2) внешний resolver-service
        external = self._find_street_id_via_external_service(normalized_street, normalized_city)
        if external:
            street_id, full_name = external
            self._persist_street_mapping(
                street_name=full_name or street_name,
                street_id=street_id,
                city=normalized_city,
                source="external_service",
                original_name=street_name,
            )
            return street_id

        # 3) прямой CIAN API (если не отключён)
        if not self._direct_street_lookup_enabled():
            log.info("⛔ Прямой CIAN street lookup отключён (CIAN_ENABLE_DIRECT_STREET_LOOKUP=false)")
            return None

        direct = self._find_street_id_via_cian_http(normalized_street, normalized_city)
        if not direct and self.driver is not None:
            direct = self._find_street_id_via_cian_selenium(normalized_street, normalized_city)

        if direct:
            street_id, full_name = direct
            self._persist_street_mapping(
                street_name=full_name or street_name,
                street_id=street_id,
                city=normalized_city,
                source="cian_direct",
                original_name=street_name,
            )
            return street_id

        return None

    @staticmethod
    def _direct_street_lookup_enabled() -> bool:
        flag = os.getenv("CIAN_ENABLE_DIRECT_STREET_LOOKUP", "true").strip().lower()
        return flag not in {"0", "false", "no", "off"}

    def _persist_street_mapping(
        self,
        street_name: str,
        street_id: int,
        city: str,
        source: str,
        original_name: str = "",
    ) -> None:
        if not self.street_registry:
            return
        try:
            self.street_registry.upsert(
                street_name=street_name,
                street_id=street_id,
                city=city,
                source=source,
                original_name=original_name or street_name,
            )
        except Exception as e:
            log.warning(f"⚠️ Не удалось сохранить street_id в реестр: {e}")

    def _find_street_id_via_external_service(
        self,
        street_name: str,
        city: str,
    ) -> Optional[Tuple[int, str]]:
        resolver_url = os.getenv("CIAN_STREET_RESOLVER_URL", "").strip()
        if not resolver_url:
            return None

        endpoint = (
            resolver_url
            if resolver_url.endswith("/resolve")
            else f"{resolver_url.rstrip('/')}/resolve"
        )
        timeout = float(os.getenv("CIAN_STREET_RESOLVER_TIMEOUT_SEC", "12"))
        payload = {"street": street_name, "city": city}
        headers = {"Content-Type": "application/json"}
        token = os.getenv("CIAN_STREET_RESOLVER_TOKEN", "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"

        try:
            response = requests.post(endpoint, json=payload, headers=headers, timeout=timeout)
            if response.status_code != 200:
                log.warning(
                    "⚠️ Resolver service HTTP %s for '%s' (%s)",
                    response.status_code, street_name, city,
                )
                return None

            data = response.json() if response.content else {}
            raw_id = data.get("street_id") or data.get("id")
            if not raw_id:
                return None
            street_id = int(raw_id)
            full_name = str(data.get("full_name") or data.get("street") or street_name)
            log.info(f"✅ street_id из resolver-service: '{street_name}' -> {street_id}")
            return street_id, full_name
        except Exception as e:
            log.warning(f"⚠️ Ошибка resolver-service '{endpoint}': {e}")
            return None

    @staticmethod
    def _select_geocoding_item(geocoding_response: dict) -> Optional[dict]:
        if not geocoding_response or "items" not in geocoding_response:
            return None

        for item in geocoding_response.get("items", []):
            if item.get("text", "").startswith("Россия, Моск") and item.get("kind") == "street":
                return item
        for item in geocoding_response.get("items", []):
            if item.get("text", "").startswith("Россия, Моск"):
                return item
        return None

    @staticmethod
    def _extract_street_from_details(details: list) -> Optional[Tuple[int, str]]:
        if not details:
            return None

        street_markers = [
            "улица", "переулок", "проспект", "проезд",
            "шоссе", "бульвар", "площадь", "набережная",
        ]

        for idx in range(len(details) - 1, -1, -1):
            item = details[idx]
            if not isinstance(item, dict):
                continue
            if "id" in item and "fullName" in item:
                full_name = str(item["fullName"])
                if any(marker in full_name.lower() for marker in street_markers):
                    return int(item["id"]), full_name

        last = details[-1] if isinstance(details[-1], dict) else {}
        if "id" in last:
            return int(last["id"]), str(last.get("fullName", ""))
        return None

    def find_location_id_by_coords(self, lat: float, lon: float) -> Optional[int]:
        """Возвращает CIAN location[0] ID для координат через geocoded-for-search API.

        Использует Selenium-драйвер (post_json) чтобы обойти anti-bot защиту CIAN.
        Возвращает None при любой ошибке — вызывающий код корректно откатывается.
        """
        cache_key = f"{lat:.4f}:{lon:.4f}"
        if cache_key in self._location_id_cache:
            return self._location_id_cache[cache_key]

        if self.driver is None:
            self._location_id_cache[cache_key] = None
            return None

        street_markers = {"улица", "переулок", "проспект", "проезд", "шоссе", "бульвар", "площадь", "набережная"}
        try:
            api_result = self.post_json(
                CIAN_GEOCODE_FOR_SEARCH,
                {"lat": lat, "lng": lon, "kind": "street"},
            )
            details = api_result.get("details", [])
            for item in reversed(details):
                if not isinstance(item, dict) or "id" not in item:
                    continue
                full_name = str(item.get("fullName", "")).lower()
                if not any(m in full_name for m in street_markers):
                    location_id = int(item["id"])
                    log.info(
                        "📍 CIAN location[0]=%d (%s) для (%.4f,%.4f)",
                        location_id, item.get("fullName", ""), lat, lon,
                    )
                    self._location_id_cache[cache_key] = location_id
                    return location_id
        except Exception as exc:
            log.debug("⚠️ find_location_id_by_coords (%.4f,%.4f): %s", lat, lon, exc)

        self._location_id_cache[cache_key] = None
        return None

    def _find_street_id_via_cian_http(
        self,
        street_name: str,
        city: str = "",
    ) -> Optional[Tuple[int, str]]:
        geocode_query = f"{street_name} {city}".strip() if city else street_name
        timeout = float(os.getenv("CIAN_STREET_HTTP_TIMEOUT_SEC", "12"))
        proxy = os.getenv("CIAN_STREET_HTTP_PROXY", "").strip()
        user_agent = os.getenv(
            "CIAN_STREET_HTTP_UA",
            (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
            ),
        )

        session = requests.Session()
        session.headers.update(
            {
                "User-Agent": user_agent,
                "Accept": "application/json, text/plain, */*",
                "Referer": "https://www.cian.ru/",
                "Origin": "https://www.cian.ru",
            }
        )
        if proxy:
            session.proxies.update({"http": proxy, "https": proxy})

        try:
            geocode_resp = session.get(
                "https://www.cian.ru/api/geo/geocode-cached/",
                params={"request": geocode_query},
                timeout=timeout,
            )
            geocode_resp.raise_for_status()
            geocode_json = geocode_resp.json()
        except Exception as e:
            log.warning(f"⚠️ HTTP geocode-cached failed for '{geocode_query}': {e}")
            return None

        geocoding_item = self._select_geocoding_item(geocode_json)
        if not geocoding_item:
            return None

        coords = geocoding_item.get("coordinates", [0, 0])
        lon, lat = coords[0], coords[1]
        if not lon or not lat:
            return None

        try:
            details_resp = session.post(
                CIAN_GEOCODE_FOR_SEARCH,
                data={"lat": lat, "lng": lon, "kind": "street"},
                timeout=timeout,
            )
            details_resp.raise_for_status()
            details_json = details_resp.json()
        except Exception as e:
            log.warning(f"⚠️ HTTP geocoded-for-search failed for '{street_name}': {e}")
            return None

        details = details_json.get("details", [])
        return self._extract_street_from_details(details)

    def _find_street_id_via_cian_selenium(
        self,
        street_name: str,
        city: str = "",
    ) -> Optional[Tuple[int, str]]:
        if self.driver is None:
            return None

        geocode_query = f"{street_name} {city}".strip() if city else street_name
        log.info(f"🔍 Selenium street lookup: '{street_name}' (query='{geocode_query}')")

        try:
            geocoding_response = self.get_json(CIAN_GEOCODE.format(urllib.parse.quote(geocode_query)))
            geocoding_item = self._select_geocoding_item(geocoding_response)
            if not geocoding_item:
                return None

            coords = geocoding_item.get("coordinates", [0, 0])
            lon, lat = coords[0], coords[1]
            if not lon or not lat:
                return None

            api_result = self.post_json(
                CIAN_GEOCODE_FOR_SEARCH,
                {"lat": lat, "lng": lon, "kind": "street"},
            )
            if not api_result:
                return None
            details = api_result.get("details", [])
            return self._extract_street_from_details(details)
        except Exception as e:
            log.warning(f"⚠️ Selenium street lookup failed for '{street_name}': {e}")
            return None

    
    def create_search_url(self, district: str, city: str, offer_type: str, lot_area: float, street_name: str, page: int = 1, skip_area_filter: bool = False, segment_key: str = "office", lot_coords: Optional[tuple] = None) -> Optional[str]:
        district_clean = district.lower().strip() if district else ""
        city_clean = city.lower().strip() if city else ""
        normalized_segment_key = (segment_key or "").strip().lower() or "office"
        segment_spec = SEGMENT_QUERY_SPECS.get(normalized_segment_key)
        if not segment_spec:
            log.warning(
                "⛔ Segment '%s' is not configured for live CIAN search; refusing office fallback",
                normalized_segment_key,
            )
            return None

        base_params = {
            'deal_type': offer_type,
            'engine_version': '2',
            'offer_type': segment_spec["offer_type"],
        }

        # Add area filter unless explicitly skipped (for wider fallback search)
        if not skip_area_filter:
            min_ratio = float(CONFIG.get("analogs_area_min_ratio", 0.5))
            max_ratio = float(CONFIG.get("analogs_area_max_ratio", 1.5))
            min_area = int(lot_area * min_ratio)
            max_area = int(lot_area * max_ratio)
            base_params['minarea'] = str(min_area)
            base_params['maxarea'] = str(max_area)

        if page > 1:
            base_params['p'] = str(page)

        base_params.update(segment_spec.get("params", {}))
        base_params.update(segment_spec.get("params_by_deal", {}).get(offer_type, {}))

        base_domain = None

        district_id = None
        if district_clean:
            district_id = self.find_district_id_static(district_clean)
            if district_id:
                base_params['district[0]'] = str(district_id)
                base_domain = "www.cian.ru" if city_clean in {"москва", "московская_область"} else f"{self.mo_cities.get(city_clean, {}).get('subdomain', 'www')}.cian.ru"
                if city_clean in self.mo_cities and 'region_id' in self.mo_cities[city_clean]:
                    base_params['region'] = str(self.mo_cities[city_clean]['region_id'])
                elif city_clean == "московская_область":
                    base_params['region'] = str(MOSCOW_OBLAST_REGION_ID)
                params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                url = f"https://{base_domain}/cat.php?{params_str}"
                return url
            else:
                log.info(f"📍 Район '{district}' не найден в маппинге, пробуем улицу")
                if city_clean in self.mo_cities:
                    city_info = self.mo_cities[city_clean]
                    base_domain = f"{city_info['subdomain']}.cian.ru"
                    if 'region_id' in city_info:
                        base_params['region'] = str(city_info['region_id'])
                    # Try to narrow search by street when district not found
                    if street_name:
                        street_id = self.find_street_id(street_name.lower().strip(), city_clean)
                        if street_id:
                            base_params['street[0]'] = str(street_id)
                            log.info(f"📍 Район '{district}' не найден → улица '{street_name}' (ID: {street_id})")
                        else:
                            log.info(f"📍 Улица '{street_name}' тоже не найдена → поиск по всему городу '{city_clean}'")
                    if lot_coords and not skip_area_filter and 'street[0]' not in base_params:
                        _lon, _lat = lot_coords
                        _loc_id = self.find_location_id_by_coords(_lat, _lon)
                        if _loc_id:
                            base_params['location[0]'] = str(_loc_id)
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
                elif city_clean == "москва":
                    base_domain = "www.cian.ru"
                    base_params['region'] = '1'
                    # Try to narrow search by street when district not found
                    if street_name:
                        street_id = self.find_street_id(street_name.lower().strip(), city_clean)
                        if street_id:
                            base_params['street[0]'] = str(street_id)
                            log.info(f"📍 Район '{district}' не найден → улица '{street_name}' (ID: {street_id})")
                        else:
                            log.info(f"📍 Улица '{street_name}' тоже не найдена → поиск по всей Москве")
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
                elif city_clean == "московская_область":
                    base_domain = "www.cian.ru"
                    base_params['region'] = str(MOSCOW_OBLAST_REGION_ID)
                    if street_name:
                        log.info(f"📍 Улица '{street_name}' тоже не найдена → поиск по всей Московской области")
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url

        if street_name:
            if city_clean == "москва":
                street_id = self.find_street_id(street_name.lower().strip(), city_clean)
                if street_id:
                    base_params['street[0]'] = str(street_id)
                    base_domain = "www.cian.ru"
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
                else:
                    base_domain = "www.cian.ru"
                    base_params['region'] = '1'
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
            elif city_clean in self.mo_cities:
                street_id = self.find_street_id(street_name.lower().strip(), city_clean)
                if street_id:
                    city_info = self.mo_cities[city_clean]
                    base_domain = f"{city_info['subdomain']}.cian.ru"
                    base_params['street[0]'] = str(street_id)
                    if 'region_id' in city_info:
                        base_params['region'] = str(city_info['region_id'])
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
                else:
                    city_info = self.mo_cities[city_clean]
                    base_domain = f"{city_info['subdomain']}.cian.ru"
                    if 'region_id' in city_info:
                        base_params['region'] = str(city_info['region_id'])
                    if lot_coords and not skip_area_filter:
                        _lon, _lat = lot_coords
                        _loc_id = self.find_location_id_by_coords(_lat, _lon)
                        if _loc_id:
                            base_params['location[0]'] = str(_loc_id)
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
            elif city_clean == "московская_область":
                base_domain = "www.cian.ru"
                base_params['region'] = str(MOSCOW_OBLAST_REGION_ID)
                params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                url = f"https://{base_domain}/cat.php?{params_str}"
                return url

        # Fallback: search by city/region only (no district, no street)
        if city_clean == "москва":
            base_domain = "www.cian.ru"
            base_params['region'] = '1'
            log.info(f"📍 Fallback: поиск по всей Москве (без района и улицы)")
            params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
            url = f"https://{base_domain}/cat.php?{params_str}"
            return url
        elif city_clean == "московская_область":
            base_domain = "www.cian.ru"
            base_params['region'] = str(MOSCOW_OBLAST_REGION_ID)
            log.info(f"📍 Fallback: поиск по всей Московской области (без района и улицы)")
            params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
            url = f"https://{base_domain}/cat.php?{params_str}"
            return url
        elif city_clean in self.mo_cities:
            city_info = self.mo_cities[city_clean]
            base_domain = f"{city_info['subdomain']}.cian.ru"
            if 'region_id' in city_info:
                base_params['region'] = str(city_info['region_id'])
            if lot_coords and not skip_area_filter:
                _lon, _lat = lot_coords
                _loc_id = self.find_location_id_by_coords(_lat, _lon)
                if _loc_id:
                    base_params['location[0]'] = str(_loc_id)
            log.info(f"📍 Fallback: поиск по всему городу '{city_clean}' (без района и улицы)")
            params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
            url = f"https://{base_domain}/cat.php?{params_str}"
            return url

        log.warning(f"❌ Не удалось определить стратегию поиска для района '{district}', города '{city}', улицы '{street_name}'")
        return None


    def post_json(self, url: str, body: dict, retries: int = 0) -> dict:
        try:
            self.driver.execute_script(
                """
                function post(path, params) {
                    const f=document.createElement('form');
                    f.method='post';
                    f.action=path;
                    
                    for(const k in params){
                        const i=document.createElement('input');
                        i.type='hidden';
                        i.name=k;
                        i.value=params[k];
                        f.appendChild(i);
                    }
                    
                    document.body.appendChild(f);
                    f.submit();
                } 
                
                post(arguments[1], arguments[0]);
                """, 
                body, url
            )
            
            # Wait for response with explicit wait (up to 10 seconds)
            from selenium.webdriver.support.ui import WebDriverWait
            from selenium.webdriver.support import expected_conditions as EC
            
            try:
                WebDriverWait(self.driver, 10).until(
                    EC.presence_of_element_located((By.TAG_NAME, 'pre'))
                )
            except Exception as wait_err:
                log.warning(f"⏱️ Timeout ожидания <pre> на {url}: {wait_err}")
            
        except Exception as e:
            log.error(f"Ошибка при отправке POST-запроса на {url}: {e}")
            # Не вызываем initialize_driver() — driver управляется через ChromeSingleton.
            # При мёртвом драйвере вызывающий код сам сделает chrome.restart().
            return {}
            
        try:
            raw = self.driver.find_element(By.TAG_NAME, 'pre').text
            if not raw.strip():
                log.error(f"❌ Пустой <pre> на {url}")
                return {}
            return orjson.loads(raw)
        except NoSuchElementException:
            try:
                page = self.driver.page_source
                log.error(f"❌ <pre> не найден на {url}. HTML начало: {page[:500]}...")
                # Капча — не повторяем, это бесполезно
                if "captcha" in page.lower() or "капча" in page.lower():
                    log.warning("🛑 post_json: капча на %s, retry пропущен", url)
                    return {}
            except Exception:
                pass
            if retries < 3:
                time.sleep(2)
                return self.post_json(url, body, retries + 1)
            log.error(f"Не удалось найти элемент с JSON-ответом на {url}")
            return {}
        except Exception as e:
            log.error(f"Ошибка при обработке JSON-ответа: {e}")
            return {}

    def get_json(self, url: str, retries: int = 0) -> dict:
        try:
            self.driver.get(url)
            
            # Wait for <pre> element with explicit wait (up to 10 seconds)
            from selenium.webdriver.support.ui import WebDriverWait
            from selenium.webdriver.support import expected_conditions as EC
            
            try:
                WebDriverWait(self.driver, 10).until(
                    EC.presence_of_element_located((By.TAG_NAME, 'pre'))
                )
            except Exception as wait_err:
                log.warning(f"⏱️ Timeout ожидания <pre> на {url}: {wait_err}")
                
        except Exception as e:
            log.error(f"Ошибка при загрузке JSON с {url}: {e}")
            if retries < 3:
                self.initialize_driver()
                return self.get_json(url, retries + 1)
            return {}
            
        try:
            raw = self.driver.find_element(By.TAG_NAME, 'pre').text
            if not raw.strip():
                log.error(f"❌ Пустой <pre> на {url}")
                return {}
            return orjson.loads(raw)
        except Exception as e:
            log.warning(f"Ошибка при парсинге JSON: {e}")
            if retries < 3:
                time.sleep(2)
                return self.get_json(url, retries + 1)
            return {}

    def extract_street_name(self, address: str) -> Optional[str]:
        if not address:
            return None

        def _looks_like_locality(candidate: str) -> bool:
            normalized = (candidate or "").strip().lower()
            locality_prefixes = (
                "городской округ ",
                "го ",
                "г о ",
                "г.о. ",
                "г. о. ",
                "муниципальный округ ",
                "дер. ",
                "деревня ",
                "д. ",
                "д ",
                "село ",
                "с. ",
                "с ",
                "пос. ",
                "пос ",
                "поселок ",
                "посёлок ",
                "пгт ",
                "рп ",
                "рабочий поселок ",
                "рабочий посёлок ",
                "микрорайон ",
                "мкр ",
                "мкр. ",
                "квартал ",
                "территория ",
                "тер. ",
                "промышленная зона ",
                "промзона ",
                "индустриальный парк ",
                "логистический парк ",
            )
            return any(normalized.startswith(prefix) for prefix in locality_prefixes)

        patterns = [
            r'улица\s+([^,]+)',
            r'ул\.?\s+([^,]+)',
            r'проспект\s+([^,]+)',
            r'пр-т\.?\s+([^,]+)',
            r'пр-кт\.?\s+([^,]+)',
            r'бульвар\s+([^,]+)',
            r'проезд\s+([^,]+)',
            r'б-р\.?\s+([^,]+)',
            r'набережная\s+([^,]+)',
            r'наб\.?\s+([^,]+)',
            r'переулок\s+([^,]+)',
            r'пер\.?\s+([^,]+)',
            r'шоссе\s+([^,]+)',
            r'ш\.?\s+([^,]+)',
            r'([^,\s]+)\s+улица',


        ]
        
        for pattern in patterns:
            match = re.search(pattern, address, re.IGNORECASE)
            if match:
                street = match.group(1).strip()
                street = re.sub(r'\s+д\.?\s*\d+.*', '', street)
                if _looks_like_locality(street):
                    return None
                return street

        # Fallback для компактных адресов вида "Москва, Тверская, 12"
        # или "Люберцы, Барыкина, 3", где нет явного префикса "ул.".
        address_lower = address.lower()
        _district, detected_city = self.extract_district_and_city(address_lower)
        parts = [p.strip() for p in address.split(',') if p.strip()]
        skip_tokens = {
            "москва", "московская область", "обл московская", "россия", "рф",
            "цао", "сао", "свао", "вао", "ювао", "юао", "юзао", "зао", "сзао", "зелао", "нао", "тао",
        }

        for part in parts:
            part_lower = part.lower().strip()
            if not part_lower or part_lower in skip_tokens:
                continue
            if part_lower in self.mo_cities:
                continue
            if detected_city and part_lower == detected_city.lower():
                continue
            if re.match(r'^\d', part_lower):
                continue
            if re.search(
                r'\b(район|округ|поселение|микрорайон|мкр|деревня|село|пос[её]лок|'
                r'пгт|рп|квартал|территория|промышленная зона|промзона|'
                r'индустриальный парк|логистический парк)\b',
                part_lower,
            ):
                continue
            if re.match(r'^(д\.|дер\.|пос\.|с\.|тер\.)', part_lower):
                continue
            if not re.search(r'[а-яёa-z]', part_lower):
                continue

            # Отбрасываем служебные хвосты и номер дома
            candidate = re.sub(r'\s+д\.?\s*\d+.*', '', part, flags=re.IGNORECASE).strip()
            candidate = re.sub(r'\s+\d+[а-яa-z/\-]*\s*$', '', candidate, flags=re.IGNORECASE).strip()
            if len(candidate) >= 3:
                # Для Москвы не берём совпадение с названием района, если он уже явно извлечён.
                district, city = self.extract_district_and_city(address_lower)
                if city == "москва" and district and candidate.lower() == district.lower():
                    continue
                if _looks_like_locality(candidate):
                    continue
                return candidate

        return None
    
    def has_captcha(self, page_source):
        """Проверка на капчу (включая Yandex SmartCaptcha)"""
        page_lower = (page_source or "").lower()

        # CIAN may return a WAF page instead of a captcha page.  Treat both as
        # the same unavailable access state so fallback searches do not turn a
        # block into a misleading "0 offers" result.
        access_block_markers = (
            "cian_waf_block",
            "подозрительный трафик",
            "вы не робот",
            "подтвердите, что вы не робот",
            # "cian-captcha" убран: это код интерсептора cianCaptchaInterceptor на
            # каждой нормальной странице CIAN (не блок). Реальный челлендж ловим ниже
            # по <title>captcha и smartcaptcha.yandexcloud.net.
            "доступ ограничен",
            "доступ заблокирован",
            "access denied",
            "access is blocked",
        )
        if any(marker in page_lower for marker in access_block_markers):
            return True

        # Быстрая проверка — если в title есть "Captcha", это капча
        if '<title>captcha' in page_lower:
            return True

        # Проверка SmartCaptcha (Yandex) — один маркер достаточен
        if 'smartcaptcha.yandexcloud.net' in page_lower:
            return True
        
        # Старые маркеры — нужно 2+ совпадения
        captcha_markers = [
            "captcha.yandex.net/image",
            'id="captcha-form"',
            'name="captcha"',
            'class="captcha"',
            "Подтвердите, что вы не робот"
        ]
        
        matches = sum(1 for marker in captcha_markers if marker.lower() in page_lower)
        return matches >= 2
    
    def refresh_session(self, force_recreate: bool = False):
        """
        Перезагрузка сессии браузера с агрессивной очисткой.
        
        Args:
            force_recreate: Если True, сразу пересоздаём драйвер без попытки мягкого восстановления
        """
        log.info("🔄 Перезагрузка сессии браузера...")
        
        old_driver = self.driver
        
        try:
            # Если не форсируем пересоздание, пробуем мягкое восстановление
            if not force_recreate and old_driver:
                try:
                    # Устанавливаем короткий таймаут на операции
                    old_driver.set_page_load_timeout(10)
                    old_driver.set_script_timeout(5)
                    
                    # Сначала очищаем лишние вкладки
                    try:
                        tabs = old_driver.window_handles
                        if len(tabs) > 1:
                            main_tab = tabs[0]
                            for tab in tabs[1:]:
                                try:
                                    old_driver.switch_to.window(tab)
                                    old_driver.close()
                                except:
                                    pass
                            old_driver.switch_to.window(main_tab)
                            log.info(f"🧹 Закрыто {len(tabs) - 1} лишних вкладок")
                    except:
                        pass
                    
                    # Очищаем память браузера
                    try:
                        old_driver.execute_script("window.localStorage.clear(); window.sessionStorage.clear();")
                    except:
                        pass
                    
                    old_driver.refresh()
                    time.sleep(2)
                    
                    current_url = old_driver.current_url
                    if current_url:
                        log.info("✅ Драйвер восстановлен мягким обновлением")
                        return True
                        
                except Exception as e:
                    log.warning(f"⚠️ Мягкое восстановление не удалось: {e}")
            
            log.info("🔄 Создаем новый драйвер (полное пересоздание)...")
            
            if self._external_driver:
                # Перезапускаем через ChromeSingleton
                try:
                    from parser.chrome_singleton import get_chrome
                    chrome = get_chrome()
                    chrome.restart(reason="refresh_session")
                    self.driver = chrome.get_driver()
                    log.info("✅ Chrome перезапущен через singleton")
                    return True
                except Exception as e:
                    log.error(f"❌ Не удалось перезапустить через singleton: {e}")
                    return False
            
            # ВАЖНО: НЕ вызываем quit() - он может зависнуть!
            # Просто обнуляем ссылку и убиваем процессы через pkill
            self.driver = None
            
            # Принудительно убиваем все зависшие Chrome процессы
            self._force_kill_chrome_processes()
            time.sleep(2)  # Даём время на очистку
            
            # Очищаем временные файлы
            self._cleanup_temp_files()
            
            # Создаём новый драйвер
            self.initialize_driver()
            
            log.info("✅ Сессия браузера полностью перезагружена")
            return True
            
        except Exception as e:
            log.error(f"❌ Ошибка при перезагрузке сессии: {e}")
            
            try:
                log.info("🆘 Экстренное восстановление драйвера...")
                if self._external_driver:
                    from parser.chrome_singleton import get_chrome
                    chrome = get_chrome()
                    chrome.restart(reason="emergency_refresh")
                    self.driver = chrome.get_driver()
                    log.info("✅ Экстренное восстановление через singleton")
                    return True
                self.driver = None
                self._force_kill_chrome_processes()
                time.sleep(5)
                self._cleanup_temp_files()
                time.sleep(2)
                self.initialize_driver()
                log.info("✅ Экстренное восстановление успешно")
                return True
            except Exception as emergency_error:
                log.error(f"❌ Экстренное восстановление провалено: {emergency_error}")
                return False
    
    def _cleanup_temp_files(self):
        """Очистка временных файлов Chrome"""
        import glob
        try:
            temp_patterns = [
                '/tmp/chrome_profile_*',
                '/tmp/undetected_chromedriver*',
                '/tmp/.com.google.Chrome*',
                '/tmp/Crashpad*',
            ]
            
            cleaned = 0
            for pattern in temp_patterns:
                for temp_file in glob.glob(pattern):
                    try:
                        if os.path.isfile(temp_file):
                            os.remove(temp_file)
                            cleaned += 1
                        elif os.path.isdir(temp_file):
                            shutil.rmtree(temp_file, ignore_errors=True)
                            cleaned += 1
                    except:
                        pass
            
            if cleaned > 0:
                log.info(f"🧹 Очищено {cleaned} временных файлов Chrome")
                        
        except Exception as e:
            log.debug(f"Ошибка очистки временных файлов: {e}")
    
    def _force_kill_chrome_processes(self):
        """
        Принудительно убивает все Chrome/Chromium процессы.
        Использует агрессивные методы с таймаутами для гарантированной очистки.
        """
        killed_count = 0
        
        # Метод 1: pkill с SIGKILL (самый надежный в Docker)
        try:
            import subprocess
            subprocess.run(['pkill', '-9', '-f', 'chromium'], capture_output=True, timeout=3)
            subprocess.run(['pkill', '-9', '-f', 'chrome'], capture_output=True, timeout=3)
            subprocess.run(['pkill', '-9', '-f', 'chromedriver'], capture_output=True, timeout=3)
            log.info("🔪 Chrome процессы очищены через pkill -9")
        except subprocess.TimeoutExpired:
            log.warning("⚠️ pkill превысил таймаут, используем killall")
            try:
                import os
                os.system('killall -9 chromium 2>/dev/null')
                os.system('killall -9 chrome 2>/dev/null')
            except:
                pass
        except Exception as e:
            log.debug(f"pkill недоступен: {e}")
        
        # Метод 2: psutil (дополнительная очистка)
        if PSUTIL_AVAILABLE:
            try:
                for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
                    try:
                        name = proc.info['name'].lower() if proc.info['name'] else ''
                        if 'chrom' in name:
                            proc.kill()  # SIGKILL
                            killed_count += 1
                    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                        continue
                
                if killed_count > 0:
                    log.info(f"🔪 Убито {killed_count} Chrome процессов через psutil")
            except Exception as e:
                log.debug(f"Ошибка psutil: {e}")

    def close_popups(self) -> bool:
        """Быстрое закрытие попапов через JavaScript"""
        try:
            closed = self.driver.execute_script("""
                var closed = 0;
                
                // Клик по кнопкам закрытия
                var selectors = [
                    'button[data-name="CookiesAgreementButton"]',
                    '[data-name="ModalClose"]',
                    'button[aria-label="Закрыть"]',
                    'button[aria-label="close"]'
                ];
                
                selectors.forEach(function(sel) {
                    document.querySelectorAll(sel).forEach(function(el) {
                        try {
                            if (el.offsetParent !== null) {
                                el.click();
                                closed++;
                            }
                        } catch(e) {}
                    });
                });
                
                // Удаляем overlay и модальные окна
                document.querySelectorAll('[class*="overlay"], [class*="modal-backdrop"]').forEach(function(el) {
                    if (getComputedStyle(el).position === 'fixed') el.remove();
                });
                
                document.querySelectorAll('[role="dialog"], [class*="modal"]').forEach(function(el) {
                    if (getComputedStyle(el).position === 'fixed') el.style.display = 'none';
                });
                
                // Возвращаем скролл
                document.body.style.overflow = 'auto';
                document.documentElement.style.overflow = 'auto';
                
                return closed;
            """)
            if closed and closed > 0:
                log.info(f"🧹 Закрыто попапов: {closed}")
            return closed > 0 if closed else False
        except Exception as e:
            log.debug(f"close_popups error: {e}")
            return False
    
    def scroll_page_fully(self) -> int:
        """Полный скролл страницы для подгрузки динамического контента"""
        try:
            last_height = self.driver.execute_script("return document.body.scrollHeight")
            scroll_count = 0
            max_scrolls = 10
            
            while scroll_count < max_scrolls:
                # Скроллим вниз
                self.driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
                time.sleep(1.5)  # Ждем подгрузки
                
                # Проверяем высоту
                new_height = self.driver.execute_script("return document.body.scrollHeight")
                scroll_count += 1
                
                if new_height == last_height:
                    break
                last_height = new_height
            
            # Возвращаемся наверх
            self.driver.execute_script("window.scrollTo(0, 0);")
            time.sleep(0.5)
            
            log.info(f"📜 Прокрутка: {scroll_count} скроллов, высота {last_height}px")
            return scroll_count
        except Exception as e:
            log.warning(f"Ошибка скролла: {e}")
            return 0

    def close_app_download_modal(self):
        """Закрытие модального окна 'Скачать приложение' (из старого проекта)"""
        try:
            log.debug("🔍 Проверка модального окна приложения...")
            
            close_script = """
                // Ищем кнопки с текстом "Продолжить", "Закрыть", "Остаться на сайте"
                let buttons = document.querySelectorAll('button, a, div[role="button"]');
                for (let btn of buttons) {
                    let text = btn.textContent.toLowerCase();
                    if (text.includes('продолжить') || 
                        text.includes('закрыть') || 
                        text.includes('остаться на сайте') ||
                        text.includes('остаться')) {
                        btn.click();
                        return 'clicked_button';
                    }
                }
                
                // Пытаемся найти оверлей и кликнуть
                let overlays = document.querySelectorAll('.overlay, .modal-overlay, [class*="overlay"]');
                if (overlays.length > 0) {
                    overlays[0].click();
                    return 'clicked_overlay';
                }
                
                // Ищем крестики закрытия
                let closeButtons = document.querySelectorAll('[aria-label="Закрыть"], [class*="close"], .modal-close');
                if (closeButtons.length > 0) {
                    closeButtons[0].click();
                    return 'clicked_close';
                }
                
                return 'not_found';
            """
            
            result = self.driver.execute_script(close_script)
            
            if result != 'not_found':
                log.info(f"✅ Модальное окно закрыто ({result})")
                time.sleep(1)
                return True
            
            log.debug("ℹ️ Модальное окно не найдено (или уже закрыто)")
            return False
            
        except Exception as e:
            log.debug(f"Ошибка при закрытии модального окна: {e}")
            return False

    def get_page(self, url: str, retries: int = 0) -> str:
        """Загрузка страницы — логика 1:1 из старого проекта."""
        try:
            log.info(f"🔍 Загрузка: {url}")

            self.driver.set_page_load_timeout(CIAN_PAGE_LOAD_TIMEOUT_SEC)
            self.driver.get(url)
            
            try:
                WebDriverWait(self.driver, 15).until(
                    lambda d: d.execute_script('return document.readyState') == 'complete'
                )
                
                # ВАЖНО: Закрываем модальное окно приложения (как в старом проекте)
                time.sleep(2)  # Даем время модальному окну появиться
                self.close_app_download_modal()
                time.sleep(1)
                
                if "cat.php" in url:
                    links_wait_timeout = get_listing_links_wait_timeout(url)
                    # Ждем загрузки объявлений - проверяем ТОЛЬКО наличие ссылок
                    # НЕ проверяем "ничего не найдено" — эта строка есть в JS-конфиге всегда!
                    try:
                        log.info(
                            "⏳ Ждём ссылки CIAN до %ss: %s",
                            links_wait_timeout,
                            url,
                        )
                        WebDriverWait(self.driver, links_wait_timeout).until(
                            lambda d: len(d.find_elements(By.CSS_SELECTOR, 
                                'a[href*="/commercial/"]')) > 0
                        )
                    except TimeoutException:
                        # Если после timeout нет ссылок — быстро идём в fallback path
                        log.warning(f"⚠️ Не найдено объявлений на странице: {url}")
                        pass
                    
                    # Скроллим для загрузки всех карточек (простой 2x800px как в старом проекте)
                    self.driver.execute_script("window.scrollBy(0, 800)")
                    time.sleep(1)
                    self.driver.execute_script("window.scrollBy(0, 800)")
                    time.sleep(1)
                
                if self.has_captcha(self.driver.page_source):
                    log.warning("⚠️ Обнаружена капча! Перезагружаем сессию...")
                    self.refresh_session()
                    if retries < 2:
                        time.sleep(5 + random.uniform(0, 3))
                        return self.get_page(url, retries + 1)
                
                return self.driver.page_source
                
            except TimeoutException:
                if len(self.driver.page_source) > 5000:
                    return self.driver.page_source
        
        except Exception as e:
            log.error(f"❌ Ошибка загрузки {url}: {e}")
            
        if retries < 3:
            log.info(f"🔄 Повторная попытка {retries+1}/3")
            if self._external_driver:
                # Внешний driver умер — перезапускаем через ChromeSingleton
                try:
                    from parser.chrome_singleton import get_chrome
                    chrome = get_chrome()
                    chrome.restart(reason=f"session died in get_page (retry {retries+1})")
                    self.driver = chrome.get_driver()
                    log.info("✅ Chrome перезапущен через singleton, новый driver получен")
                except Exception as restart_err:
                    log.error(f"❌ Не удалось перезапустить Chrome: {restart_err}")
                time.sleep(5 + random.uniform(0, 3))
            else:
                self.initialize_driver()
                time.sleep(5)
            return self.get_page(url, retries + 1)
        else:
            log.error(f"❌ Не удалось загрузить страницу после 3 попыток")
            return ""
    
    def extract_offer_links(self, search_soup: BeautifulSoup) -> List[str]:
        """
        Извлекает ссылки на объявления из страницы поиска.
        Логика 1:1 из старого проекта: PRIMARY = CommercialOfferCard
        """
        offer_links = []
        
        # Сначала пробуем найти карточки объявлений (PRIMARY — как в старом проекте)
        cards = search_soup.select('[data-name="CommercialOfferCard"]')
        if cards:
            log.info(f"✅ Найдено {len(cards)} карточек CommercialOfferCard")
            for card in cards:
                link = card.select_one('a[href*="/commercial/"]')
                if link:
                    offer_links.append(link)
        else:
            # Fallback: пробуем другие селекторы (как в старом проекте)
            log.warning("⚠️ CommercialOfferCard не найдены, пробуем fallback селекторы")
            selectors = [
                '[data-name="HorizontalCard"] a[href*="/commercial/"]',
                'a[data-name="CommercialTitle"]',
                '[data-testid="offer-card"] a',
                'div[data-name="OfferPreview"] a',
                'a[href*="/sale/commercial/"]',
                'a[href*="/rent/commercial/"]',
                'a[href*="/commercial/"]',
            ]
            
            for selector in selectors:
                try:
                    links = search_soup.select(selector)
                    if links:
                        log.info(f"✅ Найдено {len(links)} ссылок: {selector}")
                        offer_links.extend(links)
                        break
                except Exception as e:
                    log.warning(f"❌ Ошибка селектора {selector}: {e}")
                    continue
        
        # Фильтруем и нормализуем ссылки (как в старом проекте)
        unique_urls = set()
        unique_offer_ids = set()
        result = []
        
        for link in offer_links:
            try:
                href = link.get('href', '')
                if not href or '/commercial/' not in href:
                    continue
                
                # Нормализация URL
                if href.startswith('/'):
                    href = f"https://www.cian.ru{href}"
                elif not href.startswith('http'):
                    href = f"https://www.cian.ru/{href}"
                
                # Убираем параметры и якоря
                href = href.split('?')[0].split('#')[0]
                
                # Нормализуем хвост слэша
                href = href.rstrip("/")

                # Фильтруем: должен быть полноценный URL с ID объявления
                if len(href.split('/')) <= 5:
                    continue

                offer_id_match = re.search(r"/commercial/(\d+)$", href)
                offer_id = offer_id_match.group(1) if offer_id_match else ""

                if offer_id and offer_id in unique_offer_ids:
                    continue
                if href in unique_urls:
                    continue

                unique_urls.add(href)
                if offer_id:
                    unique_offer_ids.add(offer_id)
                result.append(href)
            except Exception as e:
                log.warning(f"❌ Ошибка обработки ссылки: {e}")
                continue
        
        log.info(f"📋 Извлечено {len(result)} уникальных ссылок на объявления")
        return result
    
    def extract_total_offers_count(self, search_soup: BeautifulSoup) -> int:
        """ИСПРАВЛЕНО: Более точное извлечение общего количества объявлений"""
        try:
            count_selectors = [
                'h1 span',
                'h1',
                '.search-results-count',
                '[data-testid="offers-count"]',
                '.offers-count',
                '[data-mark="search-results-count"]',
                '.search-results-head h1 span',
                '.search-results-head h1',
                '.search-title span',
                '.search-title'
            ]
            
            for selector in count_selectors:
                elements = search_soup.select(selector)
                for element in elements:
                    text = element.get_text(strip=True)
                    if text:
                        numbers = re.findall(r'\d+(?:\s+\d+)*', text.replace('\xa0', ' '))
                        for num_str in numbers:
                            try:
                                clean_num = num_str.replace(' ', '').replace('\xa0', '')
                                total_count = int(clean_num)
                                if 1 <= total_count <= 50000:  
                                    log.info(f"📊 Найден счетчик в {selector}: {total_count}")
                                    return total_count
                            except ValueError:
                                continue
            
            meta_selectors = [
                'meta[name="description"]',
                'meta[property="og:description"]',
                'title'
            ]
            
            for selector in meta_selectors:
                element = search_soup.select_one(selector)
                if element:
                    content = element.get('content') if element.name == 'meta' else element.get_text()
                    if content:
                        patterns = [
                            r'(\d+(?:\s+\d+)*)\s*объявлени',
                            r'(\d+(?:\s+\d+)*)\s*предложени',
                            r'найдено\s*(\d+(?:\s+\d+)*)',
                            r'всего\s*(\d+(?:\s+\d+)*)'
                        ]
                        
                        for pattern in patterns:
                            matches = re.findall(pattern, content, re.IGNORECASE)
                            for match in matches:
                                try:
                                    clean_num = match.replace(' ', '').replace('\xa0', '')
                                    total_count = int(clean_num)
                                    if 1 <= total_count <= 50000:
                                        log.info(f"📊 Найден счетчик в мета-данных: {total_count}")
                                        return total_count
                                except ValueError:
                                    continue
            
            scripts = search_soup.find_all('script', string=True)
            for script in scripts:
                if script.string and ('total' in script.string or 'count' in script.string):
                    try:
                        json_matches = re.findall(r'"(?:total|count|found)":\s*(\d+)', script.string)
                        for match in json_matches:
                            total_count = int(match)
                            if 1 <= total_count <= 50000:
                                log.info(f"📊 Найден счетчик в JSON: {total_count}")
                                return total_count
                    except Exception:
                        continue
            
            pagination_info = self._extract_pagination_info(search_soup)
            if pagination_info:
                offers_per_page = 28
                total_pages = pagination_info.get('total_pages', 1)
                offers_on_current_page = len(self.extract_offer_links(search_soup))
                
                if total_pages > 1:
                    estimated_total = total_pages * offers_per_page
                    log.info(f"📊 Оценка по пагинации: {estimated_total} ({total_pages} стр. × {offers_per_page})")
                    return estimated_total
            
            offers_on_page = len(self.extract_offer_links(search_soup))
            if offers_on_page > 0:
                next_page_selectors = [
                    '[data-mark="pagination-next"]',
                    '.pagination-next',
                    '.pager-next',
                    'a[aria-label="Следующая страница"]'
                ]
                
                has_next_page = False
                for selector in next_page_selectors:
                    if search_soup.select_one(selector):
                        has_next_page = True
                        break
                
                if has_next_page:
                    estimated_total = offers_on_page * 2
                    log.info(f"📊 Оценка по объявлениям на странице: {estimated_total} (есть следующая страница)")
                    return estimated_total
                else:
                    log.info(f"📊 Только одна страница: {offers_on_page} объявлений")
                    return offers_on_page
            
            log.warning("❌ Не удалось определить количество объявлений")
            return 0
            
        except Exception as e:
            log.error(f"❌ Ошибка подсчета объявлений: {e}")
            return 0

    def _extract_pagination_info(self, soup: BeautifulSoup) -> Optional[Dict[str, int]]:
        try:
            pagination_selectors = [
                '[data-mark="pagination"] [data-mark="pagination-button"]',
                '.pagination a',
                '.pagination span',
                '.pager a',
                '.pager span',
                '[data-testid="pagination"] button',
                '[data-testid="pagination"] span',
                '.pagination-item',
                '.page-number'
            ]
            
            max_page = 0
            
            for selector in pagination_selectors:
                elements = soup.select(selector)
                if elements:
                    log.debug(f"Найдено {len(elements)} элементов пагинации: {selector}")
                    
                    for element in elements:
                        text = element.get_text(strip=True)
                        
                        if text.isdigit():
                            page_num = int(text)
                            if page_num > max_page:
                                max_page = page_num
                                log.debug(f"Найдена страница: {page_num}")
                        
                        href = element.get('href', '')
                        if href and 'p=' in href:
                            page_match = re.search(r'p=(\d+)', href)
                            if page_match:
                                page_num = int(page_match.group(1))
                                if page_num > max_page:
                                    max_page = page_num
                                    log.debug(f"Найдена страница в href: {page_num}")
            
            all_links = soup.find_all('a', href=True)
            for link in all_links:
                href = link.get('href', '')
                if 'p=' in href:
                    page_match = re.search(r'p=(\d+)', href)
                    if page_match:
                        page_num = int(page_match.group(1))
                        if page_num > max_page:
                            max_page = page_num
            
            page_text = soup.get_text()
            page_patterns = [
                r'страница\s+\d+\s+из\s+(\d+)',
                r'page\s+\d+\s+of\s+(\d+)',
                r'из\s+(\d+)\s+страниц',
                r'всего\s+(\d+)\s+страниц'
            ]
            
            for pattern in page_patterns:
                match = re.search(pattern, page_text, re.IGNORECASE)
                if match:
                    total_pages = int(match.group(1))
                    if total_pages > max_page:
                        max_page = total_pages
                        log.debug(f"Найдено страниц в тексте: {total_pages}")
            
            if max_page > 0:
                log.info(f"📄 Найдена пагинация: максимальная страница {max_page}")
                return {'total_pages': max_page}
            
            return None
            
        except Exception as e:
            log.debug(f"Ошибка извлечения пагинации: {e}")
            return None
    
    """    def calculate_smart_pagination(self, total_offers: int, target_offers: int = 20, max_pages: int = 5) -> Tuple[int, int]:
        offers_per_page = 28  # Обычно на CIAN
        
        if total_offers <= 0:
            return 1, 1
        
        if total_offers <= target_offers:
            # Если объявлений мало, берем все
            pages_needed = min(max_pages, max(1, (total_offers + offers_per_page - 1) // offers_per_page))
            return pages_needed, 1
        
        # Если объявлений много, используем умную стратегию
        if total_offers > target_offers * 3:
            # Очень много объявлений - берем каждую N-ю страницу
            total_pages = max(1, (total_offers + offers_per_page - 1) // offers_per_page)
            pages_to_process = min(max_pages, max(1, target_offers // offers_per_page))
            step = max(1, total_pages // pages_to_process) if pages_to_process > 0 else 1
            log.info(f"🧠 УМНАЯ ПАГИНАЦИЯ: {total_offers} объявлений → {pages_to_process} страниц с шагом {step}")
            return pages_to_process, step
        else:
            # Среднее количество - берем подряд, но ограничиваем
            pages_needed = min(max_pages, max(1, (target_offers + offers_per_page - 1) // offers_per_page))
            return pages_needed, 1"""

    def calculate_smart_pagination(self, total_offers: int, target_offers: int = 999999, max_pages: int = 999) -> Tuple[int, int]:
        offers_per_page = 28
        
        if total_offers <= 0:
            log.warning("⚠️ Нет объявлений для пагинации")
            return 1, 1
        
        real_total_pages = max(1, (total_offers + offers_per_page - 1) // offers_per_page)
        
        log.info(f"📊 Входные данные: {total_offers} объявлений, {real_total_pages} страниц")
        
        if real_total_pages <= 20:
            pages_to_process = min(max_pages, real_total_pages)
            step = 1
            log.info(f"🎯 СТРАТЕГИЯ 1: Берем все {pages_to_process} страниц подряд")
        else:
            pages_to_process = min(max_pages, 20)  
            step = max(1, real_total_pages // pages_to_process)
            log.info(f"🎯 СТРАТЕГИЯ 2: Берем {pages_to_process} страниц из {real_total_pages} с шагом {step}")
    
        return pages_to_process, step
        
    
    def _is_target_offer_type(self, offer: Offer) -> bool:
        type_keywords = [
            "офис", "офисное помещение", "помещение свободного назначения", "торговая площадь", "торговое помещение"
        ]
        title_lower = getattr(offer, "title", "").lower()
        return any(k in title_lower for k in type_keywords)

    def extract_offer_data(self, offer_page: str, offer_url: str, lot_uuid: str, offer_type: str, lot_area: float = None) -> Optional[Offer]:
        try:
            offer_soup = BeautifulSoup(offer_page, 'lxml')
            if self._is_offer_unavailable(offer_soup):
                log.info(f"⛔ Пропуск неактуального объявления: {offer_url}")
                return None

            title = ""
            title_tag = offer_soup.find('title')
            if title_tag:
                title = title_tag.get_text().strip()

            script_tag = None
            offer_info = None
            
            for script in offer_soup.find_all("script"):
                if script.string and "window._cianConfig['frontend-offer-card']" in script.string:
                    script_tag = script
                    break
            
            if script_tag:
                try:
                    config_json_string = (
                        script_tag.string.strip().split(".concat(", 1)[1].rsplit(");", 1)[0]
                    )
                    config_json = json.loads(config_json_string)
                    
                    for block in config_json:
                        if block.get("key") == "defaultState":
                            offer_info = block.get("value")
                            break
                except Exception as e:
                    log.warning(f"⚠️ Ошибка извлечения JSON: {e}")
            
            area = self.extract_area_smart(offer_soup, offer_info)
            
            if not area:
                log.warning(f"❌ Площадь не найдена: {offer_url}")
                return None
                
            min_offer_area = float(os.getenv("CIAN_MIN_OFFER_AREA_M2", "10"))
            if area < min_offer_area:
                log.warning(
                    f"❌ Площадь {area} м² меньше минимальной ({min_offer_area}): {offer_url}"
                )
                return None
            
            if lot_area:
                hard_max_ratio = float(CONFIG.get("analogs_area_hard_max_ratio", 2.0))
                min_area = lot_area / hard_max_ratio if hard_max_ratio > 0 else 0.0
                max_area = lot_area * hard_max_ratio
                
                if not (min_area <= area <= max_area):
                    log.info(f"❌ Площадь {area} м² не подходит для лота {lot_area} м²")
                    return None
            
            address = ""
            price = 0.0
            price_per_sqm = 0.0
            
            if offer_info:
                try:
                    offer_data = offer_info.get("offerData", {}).get("offer", {})
                    address = offer_info.get("adfoxOffer", {}).get("response", {}).get("data", {}).get("unicomLinkParams", {}).get("puid14", "")
                    price, price_per_sqm = self._extract_offer_pricing(
                        offer_data=offer_data,
                        offer_soup=offer_soup,
                        offer_type=offer_type,
                        area=area,
                    )
                except Exception as e:
                    log.warning(f"Ошибка при извлечении цен из JSON: {e}")
            
            if price == 0:
                if offer_type == "rent":
                    price = self._extract_rent_total_from_html(offer_soup)
                else:
                    price = self._extract_price_from_html(offer_soup)
                if price > 0:
                    log.info(f"Цена найдена в HTML: {price:,.0f} ₽")
            
            if price_per_sqm == 0:
                if offer_type == "rent":
                    price_per_sqm = self._extract_rent_price_per_sqm_from_html(offer_soup)
                else:
                    price_per_sqm = self._extract_price_per_sqm_from_html(offer_soup)
                if price_per_sqm > 0:
                    log.info(f"Цена за м² найдена в HTML: {price_per_sqm:,.0f} ₽/м²")
            
            if offer_type == "rent" and price > 0 and area > 0:
                # Внутри системы аренда хранится только в помесячных значениях.
                price_per_sqm = price / area
                log.info(f"Rent цена за м² нормализована: {price_per_sqm:,.0f} ₽/м²/мес")
            elif price_per_sqm == 0 and price > 0 and area > 0:
                price_per_sqm = price / area
                log.info(f"Цена за м² рассчитана: {price_per_sqm:,.0f} ₽/м²")
            
            if not address:
                address = self._extract_address_from_html(offer_soup)
            
            if not address or len(address) < 10:
                log.warning(f"❌ Адрес слишком короткий или отсутствует: '{address}'")
                return None
            
            if self.is_title_not_address(address):
                log.warning(f"❌ Адрес похож на заголовок объявления: '{address}'")
                return None
            
            offer = Offer(
                id=offer_url.split('/')[-2] if offer_url.endswith('/') else offer_url.split('/')[-1],
                title = title,
                lot_uuid=str(lot_uuid),  
                address=address or "Адрес не указан",
                area=area,
                price=price,
                url=offer_url,
                type=offer_type
            )
            
            offer.price_per_sqm = price_per_sqm

            
            log.info(f"✅ СОЗДАНО объявление {offer.id}:")
            log.info(f"   lot_uuid: '{offer.lot_uuid}' (тип: {type(offer.lot_uuid)})")
            log.info(f"   address: {offer.address}")
            log.info(f"   area: {offer.area} м²")
            log.info(f"   price: {offer.price:,.0f} ₽")
            log.info(f"   price_per_sqm: {offer.price_per_sqm:,.0f} ₽/м²")
            log.info(f"   type: '{offer.type}'")
            
            if not offer.lot_uuid:
                log.error(f"❌ ФИНАЛЬНАЯ ПРОВЕРКА ПРОВАЛЕНА: пустой UUID")
                return None
            
            return offer
            
        except Exception as e:
            log.error(f"❌ Ошибка создания объявления {offer_url}: {e}")
            return None

    @staticmethod
    def _is_offer_unavailable(offer_soup: BeautifulSoup) -> bool:
        """Отсеивает карточки, снятые с публикации/удалённые."""
        if offer_soup is None:
            return True

        title = (offer_soup.title.get_text(" ", strip=True).lower() if offer_soup.title else "")
        body_text = offer_soup.get_text(" ", strip=True).lower()
        haystack = f"{title} {body_text[:5000]}"

        unavailable_markers = [
            "снято с публикации",
            "объявление снято",
            "объявление удалено",
            "объявление не найдено",
            "объявление в архиве",
            "архивное объявление",
            "страница не найдена",
            "объект не найден",
        ]
        return any(marker in haystack for marker in unavailable_markers)

    def _add_geocoding_and_distance(self, offer: Offer, lot_uuid: str, address: str) -> None:
        try:
            from parser.main_v2 import yandex_geocode_address, calculate_distance_vincenty
            
            current_distance = getattr(offer, 'distance_to_lot', 0.0)
            
            if current_distance is None or current_distance == 0.0:
                log.info(f"🔄 ОБЯЗАТЕЛЬНЫЙ расчет расстояния для объявления {offer.id}")
                
                offer_coords = yandex_geocode_address(offer.address)
                
                if offer_coords:
                    offer.coordinates = offer_coords
                    log.debug(f"✅ Геокодирование: {offer.address} → {offer_coords}")
                    
                    lot_coords = self._get_lot_coordinates(lot_uuid, address)
                    
                    if lot_coords:
                        log.debug(f"✅ Координаты лота: {lot_coords}")
                        
                        distance_km = calculate_distance_vincenty(lot_coords, offer_coords)
                        offer.distance_to_lot = distance_km
                        try:
                            from parser.offers_cache import OffersCache
                            cache = OffersCache()
                            cache.update_offer_distance(offer.id, offer.distance_to_lot)
                        except Exception as e:
                            import logging
                            logging.warning(f"Не удалось обновить distance_to_lot в кэше: {e}")
                        
                        log.info(f"✅ РАССТОЯНИЕ РАССЧИТАНО: {offer.id} = {distance_km:.2f} км")
                    else:
                        log.warning(f"❌ Не удалось получить координаты лота {lot_uuid}")
                        offer.distance_to_lot = 0.0  # None-like: будет пересчитан или отфильтрован
                        log.info(f"⚠️ Расстояние не рассчитано (нет координат лота): {offer.id}")
                else:
                    log.warning(f"❌ Не удалось геокодировать: {offer.address}")
                    offer.distance_to_lot = 0.0  # None-like: будет пересчитан или отфильтрован
                    log.info(f"⚠️ Расстояние не рассчитано (геокод не удался): {offer.id}")
            else:
                log.debug(f"💾 Расстояние уже есть: {offer.id} = {current_distance:.2f} км")

        except Exception as e:
            log.error(f"❌ Ошибка рассчета расстояния для {offer.address}: {e}")
            offer.distance_to_lot = 0.0  # None-like: не загрязняем radius-фильтр фантомным значением
            log.info(f"⚠️ Расстояние не рассчитано (исключение): {offer.id}")

    def _get_lot_coordinates(self, lot_uuid: str, address: str) -> Optional[Tuple[float, float]]:
        try:
            if not hasattr(self, '_lot_coords_cache'):
                self._lot_coords_cache = {}
            
            if lot_uuid in self._lot_coords_cache:
                return self._lot_coords_cache[lot_uuid]
            
            from parser.google_sheets import find_lot_by_uuid
            
            from parser.main_v2 import yandex_geocode_address
            coords = yandex_geocode_address(address)
            
            if coords:
                self._lot_coords_cache[lot_uuid] = coords
                log.info(f"✅ Координаты лота кешированы: {lot_uuid} → {coords}")
                return coords
            else:
                log.warning(f"❌ Не удалось геокодировать адрес лота: {address}")
            
            return None
            
        except Exception as e:
            log.error(f"❌ Ошибка получения координат лота {lot_uuid}: {e}")
            return None

    
    def _extract_price_from_html(self, soup) -> float:
        log.debug("--- Поиск цены в HTML ---")
        
        price_selectors = [
            '[data-testid="price-amount"]',
            '.price-amount',
            '[data-name="PriceAmount"]',
            '.object-summary-description-price',
            '.price-value',
            '[data-testid="object-summary-description-price"]'
        ]
        
        for selector in price_selectors:
            elements = soup.select(selector)
            for element in elements:
                text = element.get_text().strip()
                log.debug(f"Проверка {selector}: {text}")
                
                price_patterns = [
                    r'([\d\s]+)\s*₽',
                    r'([\d\s]+)\s*руб',
                    r'(\d+(?:\s+\d+)*)\s*₽',
                ]
                
                for pattern in price_patterns:
                    match = re.search(pattern, text.replace('\u00a0', ' '))
                    if match:
                        try:
                            price_str = match.group(1).replace(' ', '').replace('\u00a0', '')
                            price = float(price_str)
                            if 10000 <= price <= 1000000000:  # Разумные пределы
                                log.info(f"Цена из HTML {selector}: {price:,.0f}")
                                return price
                        except ValueError:
                            continue
        
        title = soup.find('title')
        if title:
            title_text = title.get_text()
            price_match = re.search(r'(\d+(?:\s+\d+)*)\s*руб', title_text)
            if price_match:
                try:
                    price_str = price_match.group(1).replace(' ', '').replace('\u00a0', '')
                    price = float(price_str)
                    if 10000 <= price <= 1000000000:
                        log.info(f"Цена из заголовка: {price:,.0f}")
                        return price
                except ValueError:
                    pass
        
        log.debug("Цена в HTML не найдена")
        return 0

    @staticmethod
    def _safe_positive_float(value: Any) -> float:
        try:
            number = float(value or 0)
        except (TypeError, ValueError):
            return 0.0
        return number if number > 0 else 0.0

    @staticmethod
    def _parse_price_text(text: str) -> float:
        cleaned = (
            (text or "")
            .replace("\u00a0", " ")
            .replace(" ", "")
            .replace(",", ".")
            .strip()
        )
        if not cleaned:
            return 0.0
        try:
            return float(cleaned)
        except ValueError:
            return 0.0

    def _extract_rent_total_from_html(self, soup) -> float:
        page_text = soup.get_text(" ", strip=True).replace("\u00a0", " ")
        patterns = [
            r"([\d\s]+)\s*₽\s*/\s*мес",
            r"([\d\s]+)\s*₽\s*в\s*месяц",
            r"([\d\s]+)\s*руб\.?\s*/\s*мес",
        ]
        for pattern in patterns:
            matches = re.findall(pattern, page_text, flags=re.IGNORECASE)
            for match in matches:
                price = self._parse_price_text(match)
                if 1_000 <= price <= 1_000_000_000:
                    log.info(f"Rent цена из HTML: {price:,.0f} ₽/мес")
                    return price
        return 0.0

    def _extract_rent_price_per_sqm_from_html(self, soup) -> float:
        page_text = soup.get_text(" ", strip=True).replace("\u00a0", " ")

        monthly_patterns = [
            r"([\d\s]+)\s*₽\s*/\s*м²\s*/\s*мес",
            r"([\d\s]+)\s*₽\s*/\s*м²\s*в\s*месяц",
        ]
        for pattern in monthly_patterns:
            matches = re.findall(pattern, page_text, flags=re.IGNORECASE)
            for match in matches:
                price_per_sqm = self._parse_price_text(match)
                if 50 <= price_per_sqm <= 1_000_000:
                    log.info(f"Rent цена за м² из HTML: {price_per_sqm:,.0f} ₽/м²/мес")
                    return price_per_sqm

        annual_patterns = [
            r"цена\s+за\s+метр[^\d]{0,40}([\d\s]+)\s*₽\s*в\s*год",
            r"([\d\s]+)\s*₽\s*/\s*м²\s*/\s*год",
            r"([\d\s]+)\s*₽\s*в\s*год",
        ]
        for pattern in annual_patterns:
            matches = re.findall(pattern, page_text, flags=re.IGNORECASE)
            for match in matches:
                annual_price_per_sqm = self._parse_price_text(match)
                if 600 <= annual_price_per_sqm <= 12_000_000:
                    monthly_price_per_sqm = annual_price_per_sqm / 12.0
                    if 50 <= monthly_price_per_sqm <= 1_000_000:
                        log.info(
                            "Rent цена за м² из HTML (годовая): %s ₽/м²/год -> %s ₽/м²/мес",
                            f"{annual_price_per_sqm:,.0f}",
                            f"{monthly_price_per_sqm:,.0f}",
                        )
                        return monthly_price_per_sqm
        return 0.0

    def _extract_offer_pricing(
        self,
        offer_data: Dict[str, Any],
        offer_soup: BeautifulSoup,
        offer_type: str,
        area: float,
    ) -> Tuple[float, float]:
        price = 0.0
        price_per_sqm = 0.0

        if offer_type == "rent":
            json_month_total = self._safe_positive_float(offer_data.get("priceTotalPerMonthRur", 0))
            json_total = self._safe_positive_float(offer_data.get("priceTotalRur", 0))
            html_month_total = self._extract_rent_total_from_html(offer_soup)

            for source_name, candidate in (
                ("priceTotalPerMonthRur", json_month_total),
                ("priceTotalRur", json_total),
                ("html_total", html_month_total),
            ):
                if candidate >= 1_000:
                    price = candidate
                    log.info("Rent общая цена из %s: %s ₽/мес", source_name, f"{candidate:,.0f}")
                    break

            json_ppsm_month = self._safe_positive_float(offer_data.get("pricePerMeterPerMonthRur", 0))
            json_ppsm_generic = self._safe_positive_float(offer_data.get("pricePerMeterRur", 0))
            html_ppsm_month = self._extract_rent_price_per_sqm_from_html(offer_soup)

            if price > 0 and area > 0:
                derived_monthly_ppsm = price / area
                if derived_monthly_ppsm >= 50:
                    price_per_sqm = derived_monthly_ppsm
                    log.info(
                        "Rent цена за м² рассчитана из общей цены: %s ₽/м²/мес",
                        f"{derived_monthly_ppsm:,.0f}",
                    )

            if price_per_sqm == 0:
                for source_name, candidate in (
                    ("pricePerMeterPerMonthRur", json_ppsm_month),
                    ("html_ppsm", html_ppsm_month),
                ):
                    if candidate >= 50:
                        price_per_sqm = candidate
                        log.info("Rent цена за м² из %s: %s ₽/м²/мес", source_name, f"{candidate:,.0f}")
                        break

            if price_per_sqm == 0 and json_ppsm_generic >= 600:
                monthly_ppsm = json_ppsm_generic / 12.0 if json_ppsm_generic > 15_000 else json_ppsm_generic
                if monthly_ppsm >= 50:
                    price_per_sqm = monthly_ppsm
                    log.info(
                        "Rent цена за м² из pricePerMeterRur: %s ₽ -> %s ₽/м²/мес",
                        f"{json_ppsm_generic:,.0f}",
                        f"{monthly_ppsm:,.0f}",
                    )

            if price == 0 and price_per_sqm > 0 and area > 0:
                price = price_per_sqm * area
                log.info("Rent общая цена рассчитана из цены за м²: %s ₽/мес", f"{price:,.0f}")

            if price < 1_000:
                price = 0.0
            if price_per_sqm < 50:
                price_per_sqm = 0.0

            log.info(
                "Цены rent normalized: общая=%s ₽/мес, за м²=%s ₽/м²/мес",
                f"{price:,.0f}",
                f"{price_per_sqm:,.0f}",
            )
            return price, price_per_sqm

        price = self._safe_positive_float(offer_data.get("priceTotalRur", 0))
        if price == 0:
            price = self._safe_positive_float(offer_data.get("priceTotalPerMonthRur", 0))
        price_per_sqm = self._safe_positive_float(offer_data.get("pricePerMeterRur", 0))

        if price == 0:
            price = self._extract_price_from_html(offer_soup)
            if price > 0:
                log.info(f"Цена найдена в HTML: {price:,.0f} ₽")

        if price_per_sqm == 0:
            price_per_sqm = self._extract_price_per_sqm_from_html(offer_soup)
            if price_per_sqm > 0:
                log.info(f"Цена за м² найдена в HTML: {price_per_sqm:,.0f} ₽/м²")

        if price_per_sqm == 0 and price > 0 and area > 0:
            price_per_sqm = price / area

        log.info(f"Цены sale normalized: общая={price:,.0f} ₽, за м²={price_per_sqm:,.0f} ₽/м²")
        return price, price_per_sqm

    def _extract_price_per_sqm_from_html(self, soup) -> float:
        log.debug("--- Поиск цены за м² в HTML ---")
        
        price_selectors = [
            '[data-testid="price-per-meter"]',
            '.price-per-meter',
            '[data-name="PricePerMeter"]',
            '.object-summary-description-price',
            '.price-per-unit'
        ]
        
        for selector in price_selectors:
            elements = soup.select(selector)
            for element in elements:
                text = element.get_text().strip()
                log.debug(f"Проверка {selector}: {text}")
                
                price_match = re.search(r'([\d\s]+)\s*₽\s*/\s*м²', text.replace('\u00a0', ' '))
                if price_match:
                    try:
                        price_str = price_match.group(1).replace(' ', '').replace('\u00a0', '')
                        price_per_sqm = float(price_str)
                        if 1000 <= price_per_sqm <= 1000000:
                            log.info(f"Цена за м² из HTML {selector}: {price_per_sqm:,.0f}")
                            return price_per_sqm
                    except ValueError:
                        continue
        
        page_text = soup.get_text()
        price_patterns = [
            r'(\d+(?:\s+\d+)*)\s*₽\s*/\s*м²',
            r'(\d+(?:\s+\d+)*)\s*₽/м²',
            r'(\d+(?:\s+\d+)*)\s*руб\./м²',
        ]
        
        for pattern in price_patterns:
            matches = re.findall(pattern, page_text)
            for match in matches:
                try:
                    price_str = match.replace(' ', '').replace('\u00a0', '')
                    price_per_sqm = float(price_str)
                    if 1000 <= price_per_sqm <= 1000000:
                        log.info(f"Цена за м² из текста: {price_per_sqm:,.0f}")
                        return price_per_sqm
                except ValueError:
                    continue
        
        log.debug("Цена за м² в HTML не найдена")
        return 0

    def _extract_address_from_html(self, soup) -> str:
        log.debug("--- Поиск адреса в HTML ---")
        
        breadcrumbs = soup.find_all('span', class_='breadcrumbs')
        if breadcrumbs:
            address = breadcrumbs[-1].get_text().strip()
            log.info(f"Адрес из breadcrumbs: {address}")
            return address
        
        title = soup.find('title')
        if title:
            title_text = title.get_text()
            addr_match = re.search(r'м²\s+(.+?),\s+Москва', title_text)
            if addr_match:
                address = f"Москва, {addr_match.group(1).strip()}"
                log.info(f"Адрес из заголовка: {address}")
                return address
        
        description = soup.find('meta', {'name': 'description'})
        if description:
            desc_text = description.get('content', '')
            addr_match = re.search(r'площадью\s+\d+[.,]?\d*\s*м²\s+(.+?),\s+Москва', desc_text)
            if addr_match:
                address = f"Москва, {addr_match.group(1).strip()}"
                log.info(f"Адрес из описания: {address}")
                return address
        
        log.debug("Адрес в HTML не найден")
        return ""

    def is_title_not_address(self, address: str) -> bool:
        if not address:
            return True
        
        title_keywords = [
            'снять', 'сдать', 'аренда', 'продажа', 'купить', 'продать',
            'офис', 'помещение', 'склад', 'торговая', 'производство',
            'м²', 'кв.м', 'кв м', 'метр', 'площадь'
        ]
        
        address_lower = address.lower()
        
        title_word_count = sum(1 for keyword in title_keywords if keyword in address_lower)
        
        if title_word_count >= 2:
            log.warning(f"Адрес похож на заголовок (найдено {title_word_count} ключевых слов): {address}")
            return True
        
        return False
    
    def extract_area_smart(self, soup, offer_info=None):
        title_area = self._extract_area_from_titles(soup)
        if title_area:
            return title_area
        
        json_area = self._extract_area_from_json(soup, offer_info)
        if json_area:
            return json_area
        
        field_area = self._extract_area_from_specific_fields(soup)
        if field_area:
            return field_area
        
        return None

    @staticmethod
    def _normalize_area_value(raw_value: str, unit: str) -> Optional[float]:
        try:
            value = float((raw_value or "").replace(",", "."))
        except (AttributeError, ValueError):
            return None

        unit_norm = (unit or "").strip().lower().replace(" ", "")
        if unit_norm in {"м²", "м2", "кв.м", "квм"}:
            area = value
        elif unit_norm.startswith("сот"):
            area = value * 100.0
        elif unit_norm == "га":
            area = value * 10_000.0
        else:
            return None

        if 50 <= area <= 500_000:
            return area
        return None
    
    def _extract_area_from_titles(self, soup):
        title_sources = [
            ("title", soup.find('title')),
            ("og:title", soup.find('meta', {'property': 'og:title'})),
            ("description", soup.find('meta', {'name': 'description'})),
        ]
        
        for source_name, element in title_sources:
            if not element:
                continue
                
            text = element.get('content') if source_name != 'title' else element.get_text()
            if not text:
                continue
                
            patterns = [
                r'от\s*(\d+(?:[,\.]\d+)?)\s*до\s*(\d+(?:[,\.]\d+)?)\s*(м²|м2|кв\.?\s*м|сот\.?|соток|га)',
                r'(\d+(?:[,\.]\d+)?)\s*(м²|м2|кв\.?\s*м|сот\.?|соток|га)',
            ]
            
            for pattern in patterns:
                matches = re.findall(pattern, text, re.IGNORECASE)
                for match in matches:
                    if isinstance(match, tuple) and len(match) == 3:
                        try:
                            area1 = self._normalize_area_value(match[0], match[2])
                            area2 = self._normalize_area_value(match[1], match[2])
                            if area1 and area2:
                                return max(area1, area2)
                        except (TypeError, ValueError):
                            continue
                    elif isinstance(match, tuple) and len(match) == 2:
                        area = self._normalize_area_value(match[0], match[1])
                        if area:
                            return area
        
        return None
    
    def _extract_area_from_json(self, soup, offer_info):
        if offer_info:
            try:
                offer_payload = offer_info.get("offerData", {}).get("offer", {})
                for key in ("totalArea", "area", "landArea", "plotArea", "parcelArea"):
                    json_area = offer_payload.get(key)
                    if json_area:
                        area = float(json_area)
                        if 50 <= area <= 500_000:
                            return area
            except (ValueError, TypeError):
                pass
        
        return None
    
    def _extract_area_from_specific_fields(self, soup):
        area_selectors = [
            '[data-testid="areas-table"] .area',
            '.area-value',
            '[data-name="AreaValue"]',
            '.object-area',
        ]
        
        for selector in area_selectors:
            elements = soup.select(selector)
            for element in elements:
                text = element.get_text().strip()
                area_match = re.search(
                    r'(\d+(?:[,\.]\d+)?)\s*(м²|м2|кв\.?\s*м|сот\.?|соток|га)',
                    text,
                    re.IGNORECASE,
                )
                if area_match:
                    area = self._normalize_area_value(area_match.group(1), area_match.group(2))
                    if area:
                        return area
        
        return None


    def filter_cian_offers_for_nonresidential(self, offers: list[Offer]) -> list[Offer]:
        return [o for o in offers if self._is_target_offer_type(o)]
    
    def parse_offers_from_address(self, address: str, lot_property_category: str, lot_area: float = 300.0, lot_uuid: str = "", max_pages: int = 999, target_offers: int = 999) -> Tuple[List[Offer], List[Offer]]:
       
        log.info(f"🚀 Парсинг для адреса: {address}")
        log.info(f"📐 Площадь лота: {lot_area} м², цель: {target_offers} объявлений")

        district, city = self.extract_district_and_city(address)
        if not city:
            log.error("❌ Не удалось определить город")
            return [], []

        street_name = self.extract_street_name(address)
        log.warning(f"УЛИЦА ИЗВЛЕЧЕННАЯ {street_name}")
        
        if (city == "москва" and not district) or (city == "московская_область" and not district):
            log.warning(f"❌ ПРОПУСК: нельзя парсить объявления по всей {city.title()} (адрес: '{address}')")
            return [], []

        log.info(f"📍 Район: '{district}', Город: '{city}'")

        sale_offers = []
        rent_offers = []


        

        for offer_type in ['sale', 'rent']:
            type_name = 'продажа' if offer_type == 'sale' else 'аренда'
            log.info(f"🔍 Поиск {type_name}...")



            search_url = self.create_search_url(district, city, offer_type, lot_area, street_name)


            if not search_url:
                log.warning(f"❌ Не удалось создать URL для {type_name}")
                continue

            search_page = self.get_page(search_url)


            if not search_page:
                log.warning(f"❌ Не удалось загрузить страницу поиска")
                continue
            
            # Debug: размер страницы и ключевые слова
            log.info(f"📄 Размер HTML: {len(search_page)} символов")
            page_lower = search_page.lower()
            if "captcha" in page_lower or "капча" in page_lower:
                log.warning("⚠️ Обнаружена CAPTCHA!")
            if "заблокирован" in page_lower or "blocked" in page_lower:
                log.warning("⚠️ Возможна блокировка!")

            search_soup = BeautifulSoup(search_page, 'lxml')
            
            # Сначала пробуем извлечь ссылки
            page_offer_urls = self.extract_offer_links(search_soup)
            
            # Только если ссылок нет И есть текст "ничего не найдено" - пропускаем
            if not page_offer_urls:
                if "по вашему запросу ничего не найдено" in page_lower:
                    log.info(f"ℹ️ Нет результатов для {type_name}")
                    continue
                else:
                    log.warning(f"⚠️ Ссылки не найдены, но и сообщения 'ничего не найдено' нет")

            total_offers = self.extract_total_offers_count(search_soup)

            pages_to_process, page_step = self.calculate_smart_pagination(total_offers, target_offers, max_pages)

            log.info(f"📊 {type_name}: {total_offers} объявлений → {pages_to_process} страниц с шагом {page_step}")

            # Используем уже извлечённые ссылки с первой страницы
            all_offer_urls = list(page_offer_urls) if page_offer_urls else []
            log.info(f"📋 С первой страницы получено {len(all_offer_urls)} ссылок")

            for page_num in range(2, pages_to_process + 1):
                actual_page = 1 + (page_num - 1) * page_step

                log.info(f"📄 Обработка страницы {actual_page} ({page_num}/{pages_to_process})")

                page_url = self.create_search_url(district, city, offer_type, lot_area, street_name, actual_page)
                page_content = self.get_page(page_url)
                if not page_content:
                    continue
                page_soup = BeautifulSoup(page_content, 'lxml')

                page_links = self.extract_offer_links(page_soup)

                if not page_links:
                    log.warning(f"❌ Нет ссылок на странице {actual_page}")
                    continue

                all_offer_urls.extend(page_links)
                log.info(f"📋 Получено {len(page_links)} ссылок со страницы {actual_page}")

                if len(all_offer_urls) >= target_offers:
                    log.info(f"🎯 Достигнута цель: {len(all_offer_urls)} ссылок")
                    break

                time.sleep(random.uniform(3, 6))

            if len(all_offer_urls) > target_offers:
                all_offer_urls = all_offer_urls[:target_offers]
                log.info(f"✂️ Ограничено до {target_offers} объявлений")

            from parser.threaded_parser import threaded_processor

            offers = threaded_processor.process_offers_batch(
                all_offer_urls, self, lot_uuid, offer_type, lot_area, batch_size=4
            )


            if offer_type == 'sale':
                sale_offers.extend(offers)
            else:
                rent_offers.extend(offers)
            
        log.info(f"🎉 Парсинг завершен: {len(sale_offers)} продажа, {len(rent_offers)} аренда")
        return sale_offers, rent_offers

    def parse_offers_for_type(self, district: str, city: str, offer_type: str, lot_area: float, lot_uuid: str, max_pages: int, address: str) -> List[Offer]:
        try:
            address_for_cache = f"г. {city.title()}, район {district.title()}" if district else f"г. {city.title()}"
            
            street_name = self.extract_street_name(address)
            cached_offers = offers_cache.get_cached_offers(address_for_cache, lot_area, offer_type)
            if cached_offers:
                offers_with_distance = sum(1 for offer in cached_offers if getattr(offer, 'distance_to_lot', 0.0) > 0.0)
                
                if offers_with_distance > 0:
                    log.info(f"💾 Используем кеш для {offer_type}: {len(cached_offers)} объявлений ({offers_with_distance} с расстояниями)")
                    return cached_offers
                else:
                    log.info(f"🔄 Кеш найден, но без расстояний - пересчитываем {offer_type}")
            
            search_url = self.create_search_url(district, city, offer_type, lot_area, street_name=street_name, page=1)
            if not search_url:
                log.warning(f"❌ Не удалось создать URL для {offer_type}")
                return []
            
            log.info(f"🔍 Поиск {offer_type}: {search_url}")
            
            search_page = self.get_page(search_url)
            if not search_page:
                log.warning(f"❌ Не удалось загрузить страницу поиска для {offer_type}")
                return []
            
            if "по вашему запросу ничего не найдено" in search_page.lower():
                log.info(f"ℹ️ Нет результатов для {offer_type}")
                return []
            
            search_soup = BeautifulSoup(search_page, 'lxml')
            
            offer_urls = self.extract_offer_links(search_soup)
            if not offer_urls:
                log.warning(f"❌ Не найдены ссылки на объявления для {offer_type}")
                return []
            
            log.info(f"📋 Найдено {len(offer_urls)} ссылок на объявления {offer_type}")
            
            offers = self.parse_individual_offers(offer_urls, lot_uuid, offer_type, lot_area)
            log.info(f"📄 Спарсено {len(offers)} объявлений")
            
            offers_with_distance = 0
            offers_need_geocoding = 0
            
            for offer in offers:
                current_distance = getattr(offer, 'distance_to_lot', 0.0)
                
                if current_distance == 0.0:
                    self._add_geocoding_and_distance(offer, lot_uuid, address)
                    
                    final_distance = getattr(offer, 'distance_to_lot', 0.0)
                    if final_distance > 0.0:
                        offers_with_distance += 1
                        log.debug(f"   ✅ {offer.id}: рассчитано расстояние {final_distance:.2f} км")
                    else:
                        offers_need_geocoding += 1
                        log.debug(f"   ⚠️ {offer.id}: не удалось рассчитать расстояние")
                else:
                    offers_with_distance += 1
                    log.debug(f"   💾 {offer.id}: уже есть расстояние {current_distance:.2f} км")
            
            log.info(f"📊 После расчета расстояний: {offers_with_distance} с расстоянием, {offers_need_geocoding} без расстояния")
            
            try:
                offers_cache.cache_offers(address_for_cache, lot_area, offer_type, offers)
                log.info(f"✅ Кеширование {offer_type} завершено для адреса: {address_for_cache}")
            except Exception as cache_error:
                log.error(f"❌ Ошибка кеширования: {cache_error}")
            
            log.info(f"✅ Обработано {len(offers)} объявлений {offer_type}")
            return offers
            
        except Exception as e:
            log.error(f"❌ Ошибка в parse_offers_for_type для {offer_type}: {e}")
            return []
            
    def _parse_single_offer(self, offer_url: str, lot_uuid: str, offer_type: str, lot_area: float) -> Optional[Offer]:
        try:
            offer_page = self.get_page(offer_url)
            if not offer_page:
                return None
            
            offer = self.extract_offer_data(offer_page, offer_url, lot_uuid, offer_type, lot_area)
            if offer:
                try:
                    offer.district, city_offer = self.extract_district_and_city(offer.address)
                except Exception as e:
                    log.warning(f"❌ Ошибка определения района: {e}")
                    offer.district = "Неизвестно"
                
                return offer
            return None
            
        except Exception as e:
            log.error(f"❌ Ошибка парсинга объявления {offer_url}: {e}")
            return None

    def parse_individual_offers_with_district_filter(self, offer_urls: List[str], lot_uuid: str, offer_type: str, lot_area: float, lot_district: str) -> List[Offer]:
        offers = []
        
        log.info(f"🔍 Парсинг {len(offer_urls)} объявлений БЕЗ фильтрации по району")
        
        for i, url in enumerate(offer_urls, 1):
            try:
                log.info(f"📄 Объявление {i}/{len(offer_urls)}: {url}")
                
                offer_page = self.get_page(url)
                if not offer_page:
                    continue
                
                offer = self.extract_offer_data(offer_page, url, lot_uuid, offer_type, lot_area)
                if offer:
                    offer.district, city_offer = self.extract_district_and_city(offer.address)
                    log.info(f"🏘️ Объявление {i}: район '{offer_district}'")
                    
                    offers.append(offer)
                    log.info(f"✅ Объявление {i} обработано и ПРИНЯТО")
                else:
                    log.warning(f"❌ Объявление {i} не обработано")
                
                time.sleep(random.uniform(2, 4))
                
            except Exception as e:
                log.error(f"❌ Ошибка парсинга объявления {i}: {e}")
                continue
        
        log.info(f"🎉 Обработано {len(offers)} объявлений")
        return offers
        
    
    def parse_individual_offers(self, offer_urls: List[str], lot_uuid: str, offer_type: str, lot_area: float) -> List[Offer]:
        offers = []
        
        log.info(f"🔍 Парсинг {len(offer_urls)} объявлений...")
        
        for i, url in enumerate(offer_urls, 1):
            try:
                log.info(f"📄 Объявление {i}/{len(offer_urls)}: {url}")
                
                offer_page = self.get_page(url)
                if not offer_page:
                    continue
                
                offer = self.extract_offer_data(offer_page, url, lot_uuid, offer_type, lot_area)
                if offer:
                    offers.append(offer)
                    log.info(f"✅ Объявление {i} обработано")
                else:
                    log.warning(f"❌ Объявление {i} не обработано")
                
                time.sleep(random.uniform(2, 4))
                
            except Exception as e:
                log.error(f"❌ Ошибка парсинга объявления {i}: {e}")
                continue
        
        log.info(f"🎉 Обработано {len(offers)} объявлений")
        return offers
    
    def __del__(self):
        try:
            if self.driver and not getattr(self, '_external_driver', False):
                self.driver.quit()
        except:
            pass
