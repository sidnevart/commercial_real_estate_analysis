"""
Новая версия парсера CIAN с статичным маппингом районов и умной пагинацией
"""

import os
import signal
import time
import logging
import shutil
import random
import json
import re
from typing import List, Tuple, Dict, Optional, Any
from bs4 import BeautifulSoup
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import undetected_chromedriver as uc
from selenium.common.exceptions import NoSuchElementException, TimeoutException
from fake_useragent import UserAgent
from parser.offers_cache import offers_cache
from parser.threaded_parser import threaded_processor
from fuzzywuzzy import process, fuzz
from core.models import Lot, Offer
from pathlib import Path 
import orjson



try:
    import psutil
    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("cian_parser_v2")

CIAN_MAIN_URL = "https://cian.ru/"
CIAN_DISTRICTS = "https://www.cian.ru/api/geo/get-districts-tree/?locationId=1"
CIAN_GEOCODE = "https://www.cian.ru/api/geo/geocode-cached/?request={}"
CIAN_GEOCODE_FOR_SEARCH = "https://www.cian.ru/api/geo/geocoded-for-search/"

moscow_district_name_to_cian_id: dict[str, int] | None = None

class CianParserV2:
    def __init__(self):
        self.driver = None
        self.first_tab = None
        self.moscow_districts = {}
        self.mo_cities = {}
        self._address_filter_cache = {}
        
        self.initialize_driver()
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

    def get_page_with_driver(self, driver, url: str) -> Optional[str]:
        try:
            log.debug(f"🔍 Загрузка с внешним драйвером: {url}")
            
            driver.get(url)
            
            time.sleep(random.uniform(2, 4))
            
            # Закрытие попапов на странице объявления
            self._close_popups_with_driver(driver)
            
            page_source = driver.page_source
            
            if any(block_word in page_source.lower() for block_word in 
                ['captcha', 'blocked', 'доступ ограничен', 'проверка безопасности']):
                log.warning(f"⚠️ Обнаружена блокировка на {url}")
                return None
            
            return page_source
            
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
            os.environ['DISPLAY'] = ':99'  
            os.environ['XVFB_WHD'] = '1920x1080x24'
            
            opts = uc.ChromeOptions()
            
            # Проверяем нужен ли headless режим (по умолчанию - да)
            use_headless = os.environ.get('CIAN_HEADLESS', 'true').lower() != 'false'
            if use_headless:
                opts.add_argument('--headless')
                os.environ['CHROME_HEADLESS'] = '1'
                log.info("🖥️ Запуск в headless режиме")
            else:
                log.info("👁️ Запуск с видимым браузером (для отладки)")
            
            opts.add_argument('--no-sandbox')
            opts.add_argument('--disable-dev-shm-usage')
            opts.add_argument('--disable-gpu')
            opts.add_argument('--disable-extensions')
            opts.add_argument('--disable-plugins')
            # opts.add_argument('--disable-images')  # Оставляем изображения для корректной загрузки
            # НЕ отключаем JavaScript - он нужен для CIAN!
            opts.add_argument('--disable-web-security')
            opts.add_argument('--allow-running-insecure-content')
            opts.add_argument('--ignore-certificate-errors')
            opts.add_argument('--ignore-ssl-errors')
            opts.add_argument('--ignore-certificate-errors-spki-list')
            opts.add_argument('--disable-background-timer-throttling')
            opts.add_argument('--disable-renderer-backgrounding')
            opts.add_argument('--disable-backgrounding-occluded-windows')
            opts.add_argument('--disable-features=VizDisplayCompositor')
            opts.add_argument('--disable-ipc-flooding-protection')
            opts.add_argument('--disable-background-networking')
            opts.add_argument('--disable-default-apps')
            opts.add_argument('--disable-sync')
            opts.add_argument('--disable-component-update')
            opts.add_argument('--disable-software-rasterizer')
            opts.add_argument('--disable-dev-tools')
            opts.add_argument('--no-first-run')
            opts.add_argument('--no-default-browser-check')
            opts.add_argument('--disable-logging')
            opts.add_argument('--disable-log-file')
            opts.add_argument('--silent')
            opts.add_argument('--log-level=3')
            
            opts.add_argument('--max-old-space-size=2048')
            opts.add_argument('--memory-pressure-off')
            opts.add_argument('--disable-background-timer-throttling')
            opts.add_argument('--disable-renderer-backgrounding')
            opts.add_argument('--disable-backgrounding-occluded-windows')
            opts.add_argument('--disable-features=TranslateUI')
            opts.add_argument('--disable-hang-monitor')
            opts.add_argument('--disable-client-side-phishing-detection')
            opts.add_argument('--disable-popup-blocking')
            opts.add_argument('--disable-prompt-on-repost')
            opts.add_argument('--disable-domain-reliability')
            opts.add_argument('--disable-component-extensions-with-background-pages')
            
            opts.add_argument("--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
            
            profile_dir = f'/tmp/chrome_profile_stable_{int(time.time())}_{random.randint(10000, 99999)}'
            opts.add_argument(f'--user-data-dir={profile_dir}')
            
            opts.add_argument('--disable-blink-features=AutomationControlled')
            opts.add_argument('--disable-features=VizDisplayCompositor')
            opts.add_argument('--process-per-site')
            opts.add_argument('--single-process')  
            opts.add_argument('--no-zygote')
            opts.add_argument('--disable-features=VizDisplayCompositor')
            
            opts.page_load_strategy = 'eager'  
            
            max_attempts = 3
            for attempt in range(max_attempts):
                try:
                    log.info(f"🔧 Попытка создания драйвера {attempt + 1}/{max_attempts}...")
                    
                    self.driver = uc.Chrome(
                        options=opts,
                        version_main=None,
                        keep_alive=True,  
                        service_args=[
                            '--verbose',
                            '--log-path=/tmp/chromedriver_stable.log',
                            '--whitelisted-ips=',
                            '--disable-background-networking',
                            '--disable-client-side-phishing-detection'
                        ]
                    )
                    
                    self.driver.set_page_load_timeout(30)  # Уменьшено с 120 до 30 для стабильности
                    self.driver.implicitly_wait(10)  # Уменьшено с 30 до 10 для стабильности  
                    
                    log.info("✅ Драйвер создан, начинаем тестирование...")
                    
                    try:
                        handles = self.driver.window_handles
                        log.info(f"📱 Найдено {len(handles)} окон")
                        
                        test_url = "https://httpbin.org/user-agent"
                        log.info(f"🔧 Тест загрузки: {test_url}")
                        
                        self.driver.get(test_url)
                        time.sleep(5)  
                        
                        current_url = self.driver.current_url
                        page_source = self.driver.page_source
                        
                        if current_url and len(page_source) > 100:
                            log.info(f"✅ Тест успешен: {current_url}")
                            log.info(f"📄 Размер страницы: {len(page_source)} символов")
                            
                            log.info("🔧 Тест CIAN...")
                            try:
                                self.driver.get("https://www.cian.ru/")
                                time.sleep(5)
                                
                                cian_source = self.driver.page_source
                                if len(cian_source) > 1000 and 'cian' in cian_source.lower():
                                    log.info("✅ CIAN загружен успешно")
                                    
                                    self.first_tab = self.driver.current_window_handle
                                    log.info(f"📱 Главная вкладка: {self.first_tab}")
                                    
                                    log.info("✅ Драйвер Chrome успешно инициализирован и протестирован")
                                    return  
                                    
                                else:
                                    log.warning("⚠️ CIAN загрузился некорректно")
                                    raise Exception("CIAN test failed")
                                    
                            except Exception as cian_error:
                                log.error(f"❌ Ошибка теста CIAN: {cian_error}")
                                raise
                        else:
                            log.error(f"❌ Тест провален: URL={current_url}, размер={len(page_source)}")
                            raise Exception("Driver test failed")
                            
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
    
    def extract_district_and_city(self, address: str) -> Tuple[str, str]:
        address_lower = address.lower()
        
        city = ""
        if "москва" in address_lower:
            city = "москва"
        elif "зеленоград" in address_lower:
            city = "москва"
        elif "московская область" in address_lower or "м.о." in address_lower:
            for city_name in self.mo_cities.keys():
                if city_name in address_lower:
                    city = city_name
                    break
            if not city:
                city = "московская_область"
        
        district = ""
        if city == "москва" or city == "зеленоград" or city == "московская_область":
            patterns = [
                r'муниципальный округ\s+([^,]+)',
                r'вн\.тер\.г\.\s*муниципальный округ\s+([^,]+)',
                r'округ\s+([^,]+)',
                r'район\s+([^,]+)',
                r'([^,\s]+)\s+район',
                r'г.о\s+([^,]+)',
                r'м.о\s+([^,]+)'


            ]
            
            for pattern in patterns:
                match = re.search(pattern, address_lower)
                if match:
                    district = match.group(1).strip()
                    district = re.sub(r'\s+дом\s+.*', '', district)
                    district = re.sub(r'\s+ул\s+.*', '', district)
                    district = re.sub(r'\s+пер\s+.*', '', district)
                    district = re.sub(r'\s+б-р\s+.*', '', district)
                    district = re.sub(r'\s+пр-кт\s+.*', '', district)
                    district = re.sub(r'\s+г\s+.*', '', district)
                    district = district.strip()
                    break
        
        return district, city
    

    def find_street_id(self, street_name: str, city: str = "") -> Optional[int]:
        if not street_name:
            return None
        
        try:
            log.info(f"🔍 Поиск улицы '{street_name}' через геокодирование")
            
            geocoding_response = self.get_json(CIAN_GEOCODE.format(street_name))
            
            if not geocoding_response or "items" not in geocoding_response:
                log.warning(f"No geocoding results for street: {street_name}")
                return None
            
            geocoding_result = None
            for item in geocoding_response.get("items", []):
                item_text = item.get("text", "")
                if item_text.startswith("Россия, Моск"):
                    geocoding_result = item
                    break
            
            if not geocoding_result:
                log.warning(f"No Moscow/MO results for street: {street_name}")
                return None
            
            lon, lat = geocoding_result.get("coordinates", [0, 0])
            
            if lon == 0 or lat == 0:
                log.warning(f"Invalid coordinates for street: {street_name}")
                return None
            
            api_result = self.post_json(
                CIAN_GEOCODE_FOR_SEARCH,
                {"lat": lat, "lng": lon, "kind": "street"}
            )
            
            if not api_result or "details" not in api_result:
                log.warning(f"No street details for: {street_name}")
                return None
            
            details = api_result["details"]
            
            for i in range(len(details)-1, -1, -1):
                if "id" in details[i] and "fullName" in details[i]:
                    name_lower = details[i]["fullName"].lower()
                    
                    street_markers = ["улица", "переулок", "проспект", "проезд", 
                                    "шоссе", "бульвар", "площадь", "набережная"]
                    
                    if any(marker in name_lower for marker in street_markers):
                        street_id = details[i]["id"]
                        street_name_full = details[i]["fullName"]
                        
                        log.info(f"✅ Найдена улица: {street_name_full} (ID: {street_id})")
                        return street_id
            
            if details and "id" in details[-1]:
                street_id = details[-1]["id"]
                street_name_full = details[-1].get("fullName", "Unknown")
                
                log.info(f"✅ Используем как улицу: {street_name_full} (ID: {street_id})")
                return street_id
                
        except Exception as e:
            log.error(f"❌ Ошибка поиска улицы '{street_name}': {e}")
        
        return None

    
    def create_search_url(self, district: str, city: str, offer_type: str, lot_area: float, street_name: str, page: int = 1) -> Optional[str]:
        district_clean = district.lower().strip() if district else ""
        city_clean = city.lower().strip() if city else ""

        min_area = int(lot_area / 2)
        max_area = int(lot_area * 2)

        base_params = {
            'deal_type': offer_type,
            'engine_version': '2',
            'offer_type': 'offices',
            'minarea': str(min_area),
            'maxarea': str(max_area),
        }

        if page > 1:
            base_params['p'] = str(page)

        office_types = ['1', '2', '3', '4', '5', '7', '11']
        for i, otype in enumerate(office_types):
            base_params[f'office_type[{i}]'] = otype

        base_domain = None

        district_id = None
        if district_clean:
            district_id = self.find_district_id_static(district_clean)
            if district_id:
                base_params['district[0]'] = str(district_id)
                base_domain = "www.cian.ru" if city_clean == "москва" else f"{self.mo_cities.get(city_clean, {}).get('subdomain', 'www')}.cian.ru"
                if city_clean in self.mo_cities and 'region_id' in self.mo_cities[city_clean]:
                    base_params['region'] = str(self.mo_cities[city_clean]['region_id'])
                params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                url = f"https://{base_domain}/cat.php?{params_str}"
                return url
            else:
                if city_clean in self.mo_cities:
                    city_info = self.mo_cities[city_clean]
                    base_domain = f"{city_info['subdomain']}.cian.ru"
                    if 'region_id' in city_info:
                        base_params['region'] = str(city_info['region_id'])
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url
                elif city_clean == "москва":
                    base_domain = "www.cian.ru"
                    base_params['region'] = '1'
                    params_str = '&'.join([f'{k}={v}' for k, v in base_params.items() if v is not None])
                    url = f"https://{base_domain}/cat.php?{params_str}"
                    return url

        if street_name:
            if city_clean == "москва":
                street_id = self.find_street_id(street_name.lower().strip())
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
            time.sleep(2)  
            
        except Exception as e:
            log.error(f"Ошибка при отправке POST-запроса на {url}: {e}")
            if retries < 3:
                self.initialize_driver()
                time.sleep(3)
                return self.post_json(url, body, retries + 1)
            return {}
            
        try:
            raw = self.driver.find_element(By.TAG_NAME, 'pre').text
            return orjson.loads(raw)
        except NoSuchElementException:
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
            time.sleep(2)  
        except Exception as e:
            log.error(f"Ошибка при загрузке JSON с {url}: {e}")
            if retries < 3:
                self.initialize_driver()
                return self.get_json(url, retries + 1)
            return {}
            
        try:
            raw = self.driver.find_element(By.TAG_NAME, 'pre').text
            return orjson.loads(raw)
        except Exception as e:
            log.warning(f"Ошибка при парсинге JSON: {e}")
            if retries < 3:
                time.sleep(2)
                return self.get_json(url, retries + 1)
            return {}

    def extract_street_name(self, address: str) -> Optional[str]:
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
            r'д\.?\s+([^,]+)',
            r'([^,\s]+)\s+улица',


        ]
        
        for pattern in patterns:
            match = re.search(pattern, address, re.IGNORECASE)
            if match:
                street = match.group(1).strip()
                street = re.sub(r'\s+д\.?\s*\d+.*', '', street)
                return street
        
        return None
    
    def has_captcha(self, page_source):
        """Проверка на капчу"""
        captcha_markers = [
            "captcha.yandex.net/image",
            'id="captcha-form"',
            'name="captcha"',
            'class="captcha"',
            "Подтвердите, что вы не робот"
        ]
        
        matches = sum(1 for marker in captcha_markers if marker in page_source)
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

    def get_page(self, url: str, retries: int = 0) -> str:
        try:
            log.info(f"🔍 Загрузка: {url}")
            
            self.driver.set_page_load_timeout(60)
            self.driver.get(url)
            
            try:
                WebDriverWait(self.driver, 15).until(
                    lambda d: d.execute_script('return document.readyState') == 'complete'
                )
                log.info("✅ Страница загружена (readyState=complete)")
                
                # Закрываем попапы сразу после загрузки
                self.close_popups()
                
                if "cat.php" in url:
                    # Ждем появления карточек ИЛИ сообщения "ничего не найдено"
                    log.info("⏳ Ожидание карточек объявлений...")
                    try:
                        WebDriverWait(self.driver, 15).until(
                            lambda d: len(d.find_elements(By.CSS_SELECTOR, 
                                '[data-name="OfferCard"], [data-name="OfferPreview"], a[href*="/commercial/"]')) > 0 or
                            "по вашему запросу ничего не найдено" in d.page_source.lower()
                        )
                    except TimeoutException:
                        log.warning("⚠️ Таймаут ожидания карточек")
                    
                    # Подсчитываем что видим
                    cards = self.driver.find_elements(By.CSS_SELECTOR, 
                        '[data-name="OfferCard"], [data-name="OfferPreview"], a[href*="/commercial/"]')
                    log.info(f"📊 До скролла найдено элементов: {len(cards)}")
                    
                    # Полный скролл для подгрузки всего контента
                    self.scroll_page_fully()
                    
                    # Ещё раз закрываем попапы после динамической загрузки
                    self.close_popups()
                    
                    # Подсчитываем после скролла
                    cards_after = self.driver.find_elements(By.CSS_SELECTOR, 
                        '[data-name="OfferCard"], [data-name="OfferPreview"], a[href*="/commercial/"]')
                    log.info(f"📊 После скролла найдено элементов: {len(cards_after)}")
                
                if self.has_captcha(self.driver.page_source):
                    log.warning("⚠️ Обнаружена капча! Перезагружаем сессию...")
                    self.refresh_session()
                    if retries < 2:
                        time.sleep(5 + random.uniform(0, 3))
                        return self.get_page(url, retries + 1)
                
                return self.driver.page_source
                
            except TimeoutException:
                log.warning(f"⚠️ Таймаут загрузки, но страница есть: {len(self.driver.page_source)} символов")
                if len(self.driver.page_source) > 5000:
                    return self.driver.page_source
        
        except Exception as e:
            log.error(f"❌ Ошибка загрузки {url}: {e}")
            
        if retries < 3:
            log.info(f"🔄 Повторная попытка {retries+1}/3")
            self.initialize_driver()
            time.sleep(5)
            return self.get_page(url, retries + 1)
        else:
            log.error(f"❌ Не удалось загрузить страницу после 3 попыток")
            return ""
    
    def extract_offer_links(self, search_soup: BeautifulSoup) -> List[str]:
        offer_links = []
        
        # Логируем размер HTML для отладки
        html_len = len(str(search_soup))
        log.info(f"🔍 Анализ HTML: {html_len} символов")
        
        # Проверяем наличие ключевых элементов
        all_links = search_soup.find_all('a', href=True)
        commercial_links = [a for a in all_links if '/commercial/' in a.get('href', '')]
        log.info(f"📊 Всего ссылок: {len(all_links)}, с /commercial/: {len(commercial_links)}")
        
        selectors = [
            'a[data-name="CommercialTitle"]',
            'a[href*="/commercial/"]',
            'div[data-name="OfferPreviewIntersectionObserverComponent"] a',
            '[data-testid="offer-card"] a',
            'div[data-name="OfferPreview"] a',
            'div[data-name="OfferCard"] a',
            'article a[href*="/commercial/"]',
        ]
        
        for selector in selectors:
            try:
                links = search_soup.select(selector)
                log.debug(f"Селектор {selector}: {len(links)} совпадений")
                if links:
                    log.info(f"✅ Найдено {len(links)} ссылок: {selector}")
                    offer_links.extend(links)
                    break
            except Exception as e:
                log.warning(f"❌ Ошибка селектора {selector}: {e}")
                continue
        
        # Если по селекторам ничего не нашли, берём все commercial ссылки
        if not offer_links and commercial_links:
            log.info(f"⚠️ Селекторы не сработали, используем все /commercial/ ссылки: {len(commercial_links)}")
            offer_links = commercial_links
        
        unique_urls = set()
        result = []
        
        for link in offer_links:
            try:
                href = link.get('href', '')
                if href and '/commercial/' in href:
                    if href.startswith('/'):
                        href = f"https://www.cian.ru{href}"
                    elif not href.startswith('http'):
                        href = f"https://www.cian.ru/{href}"
                    
                    href = href.split('?')[0].split('#')[0]
                    
                    if href not in unique_urls and len(href) > 20:
                        unique_urls.add(href)
                        result.append(href)
            except Exception as e:
                log.warning(f"❌ Ошибка обработки ссылки: {e}")
                continue
        
        log.info(f"📋 Извлечено {len(result)} уникальных ссылок")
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
                
            if area < 60:
                log.warning(f"❌ Площадь {area} м² меньше минимальной: {offer_url}")
                return None
            
            if lot_area:
                min_area = lot_area / 2
                max_area = lot_area * 2
                
                if not (min_area <= area <= max_area):
                    log.info(f"❌ Площадь {area} м² не подходит для лота {lot_area} м²")
                    return None
            
            address = ""
            price = 0
            price_per_sqm = 0
            
            if offer_info:
                try:
                    offer_data = offer_info.get("offerData", {}).get("offer", {})
                    
                    address = offer_info.get("adfoxOffer", {}).get("response", {}).get("data", {}).get("unicomLinkParams", {}).get("puid14", "")
                    
                    price = offer_data.get("priceTotalRur", offer_data.get("priceTotalPerMonthRur", 0))
                    
                    price_per_sqm = offer_data.get("pricePerMeterRur", offer_data.get("pricePerMeterPerMonthRur", 0))
                    
                    if not price_per_sqm and price > 0 and area > 0:
                        price_per_sqm = price / area
                        
                    log.info(f"Цены из JSON: общая={price:,.0f} ₽, за м²={price_per_sqm:,.0f} ₽/м²")
                    
                except Exception as e:
                    log.warning(f"Ошибка при извлечении цен из JSON: {e}")
            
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
            
            if not offer.lot_uuid or len(str(offer.lot_uuid)) < 10:
                log.error(f"❌ ФИНАЛЬНАЯ ПРОВЕРКА ПРОВАЛЕНА: некорректный UUID '{offer.lot_uuid}'")
                return None
            
            return offer
            
        except Exception as e:
            log.error(f"❌ Ошибка создания объявления {offer_url}: {e}")
            return None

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
                        offer.distance_to_lot = 5.0  
                        log.info(f"⚠️ Установлено примерное расстояние: {offer.id} = 5.0 км")
                else:
                    log.warning(f"❌ Не удалось геокодировать: {offer.address}")
                    offer.distance_to_lot = 5.0  
                    log.info(f"⚠️ Установлено примерное расстояние: {offer.id} = 5.0 км")
            else:
                log.debug(f"💾 Расстояние уже есть: {offer.id} = {current_distance:.2f} км")
                        
        except Exception as e:
            log.error(f"❌ Ошибка рассчета расстояния для {offer.address}: {e}")
            offer.distance_to_lot = 5.0
            log.info(f"⚠️ Установлено fallback расстояние: {offer.id} = 5.0 км")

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
                r'от\s*(\d+(?:[,\.]\d+)?)\s*до\s*(\d+(?:[,\.]\d+)?)\s*м²',
                r'(\d+(?:[,\.]\d+)?)\s*м²',
                r'(\d+(?:[,\.]\d+)?)м²',
                r'(\d+(?:[,\.]\d+)?)\s*кв\.?\s*м',
            ]
            
            for pattern in patterns:
                matches = re.findall(pattern, text, re.IGNORECASE)
                for match in matches:
                    if isinstance(match, tuple) and len(match) == 2:
                        try:
                            area1 = float(match[0].replace(',', '.'))
                            area2 = float(match[1].replace(',', '.'))
                            return max(area1, area2)
                        except ValueError:
                            continue
                    else:
                        try:
                            area = float(match.replace(',', '.') if isinstance(match, str) else match)
                            if 50 <= area <= 5000:
                                return area
                        except (ValueError, AttributeError):
                            continue
        
        return None
    
    def _extract_area_from_json(self, soup, offer_info):
        if offer_info:
            try:
                json_area = offer_info.get("offerData", {}).get("offer", {}).get("totalArea")
                if json_area:
                    return float(json_area)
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
                area_match = re.search(r'(\d+(?:[,\.]\d+)?)', text)
                if area_match:
                    try:
                        area = float(area_match.group(1).replace(',', '.'))
                        if 50 <= area <= 5000:
                            return area
                    except ValueError:
                        continue
        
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
            if self.driver:
                self.driver.quit()
        except:
            pass