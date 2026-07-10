"""
Пул драйверов Chrome для многопоточного парсинга
"""
import logging
import time
import random
import os
import re
import sys
from typing import List, Optional
from threading import Lock, RLock
import undetected_chromedriver as uc
from fake_useragent import UserAgent
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.by import By
import shutil
from selenium.common.exceptions import TimeoutException
from parser.chrome_runtime import detect_chrome_major, should_use_headless

logger = logging.getLogger(__name__)

class DriverPool:
    
    def __init__(self, pool_size: int = 5):
        self.pool_size = pool_size
        self.drivers = []
        self.available_drivers = []
        self.lock = RLock()
        self.initialized = False
        
    def initialize_pool(self) -> None:
        if self.initialized:
            return
            
        logger.info(f"🚀 Инициализация пула из {self.pool_size} драйверов...")
        
        self._cleanup_chrome_processes()
        
        with self.lock:
            successful_drivers = 0
            max_attempts = self.pool_size * 2
            
            for i in range(max_attempts):
                if successful_drivers >= self.pool_size:
                    break
                    
                try:
                    driver = self._create_driver(successful_drivers)
                    if driver:
                        self.drivers.append(driver)
                        self.available_drivers.append(driver)
                        successful_drivers += 1
                        logger.info(f"✅ Драйвер #{successful_drivers} создан")
                    else:
                        logger.error(f"❌ Не удалось создать драйвер #{successful_drivers}")
                        
                    time.sleep(random.uniform(3, 6))
                    
                except Exception as e:
                    logger.error(f"❌ Ошибка создания драйвера #{successful_drivers}: {e}")
                    time.sleep(5)  
                    continue
            
            self.initialized = True
            logger.info(f"🎉 Пул инициализирован: {successful_drivers}/{self.pool_size} драйверов")
            
            if successful_drivers < 2:
                logger.warning(f"⚠️ Создано только {successful_drivers} драйверов из {self.pool_size}")
                logger.warning("⚠️ Рекомендуется использовать последовательную обработку")


    def maintain_pool(self) -> None:
        with self.lock:
            if not self.initialized:
                return
                
            logger.info("🔧 Проверка и восстановление пула...")
            
            broken_drivers = []
            for driver in self.drivers:
                try:
                    handles = driver.window_handles  
                    current_url = driver.current_url
                except Exception as e:
                    logger.warning(f"❌ Найден сломанный драйвер #{driver._pool_id}: {e}")
                    broken_drivers.append(driver)
            
            for broken_driver in broken_drivers:
                self._replace_broken_driver(broken_driver)
            
            if len(self.drivers) < self.pool_size // 2:
                logger.warning(f"⚠️ Слишком мало драйверов ({len(self.drivers)}), создаем новые...")
                
                while len(self.drivers) < self.pool_size:
                    try:
                        new_driver = self._create_driver(len(self.drivers))
                        if new_driver:
                            self.drivers.append(new_driver)
                            self.available_drivers.append(new_driver)
                            logger.info(f"✅ Создан новый драйвер #{new_driver._pool_id}")
                        else:
                            break
                    except Exception as e:
                        logger.error(f"❌ Не удалось создать новый драйвер: {e}")
                        break
            
            stats = self.get_stats()
            logger.info(f"🔧 Восстановление завершено: {stats}")
    
    def _create_driver(self, driver_id: int) -> Optional[uc.Chrome]:
        try:
            self._cleanup_chrome_processes()
            
            opts = uc.ChromeOptions()
            opts.add_argument(f"--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
            opts.add_argument('--disable-blink-features=AutomationControlled')
            opts.add_argument('--disable-dev-shm-usage')
            opts.add_argument('--no-sandbox')
            opts.add_argument('--disable-gpu')
            opts.add_argument('--disable-extensions')
            opts.add_argument('--disable-plugins')
            opts.add_argument('--disable-images')
            opts.add_argument('--disable-web-security')
            opts.add_argument('--allow-running-insecure-content')
            opts.add_argument('--ignore-certificate-errors')
            opts.add_argument('--ignore-ssl-errors')
            opts.add_argument('--ignore-certificate-errors-spki-list')
            opts.add_argument('--disable-background-timer-throttling')
            opts.add_argument('--disable-renderer-backgrounding')
            opts.add_argument('--disable-backgrounding-occluded-windows')
            
            profile_dir = f'/tmp/chrome_pool_{driver_id}_{int(time.time())}_{random.randint(1000, 9999)}'
            opts.add_argument(f'--user-data-dir={profile_dir}')
            opts.add_argument(f'--remote-debugging-port={9222 + driver_id}')
            
            opts.add_argument('--disable-features=VizDisplayCompositor')
            opts.add_argument('--max_old_space_size=4096')
            opts.add_argument('--disable-ipc-flooding-protection')
            opts.add_argument('--disable-background-networking')
            opts.add_argument('--disable-default-apps')
            opts.add_argument('--disable-sync')
            opts.add_argument('--disable-component-update')  
            opts.add_argument('--disable-software-rasterizer')  
            opts.add_argument('--disable-dev-tools')  
            opts.add_argument('--no-first-run')  
            opts.add_argument('--no-default-browser-check')  
            
            use_headless = should_use_headless()
            
            opts.page_load_strategy = 'normal'
            
            logger.info(f"🔧 Создание драйвера #{driver_id}...")
            
            driver_kwargs = {
                "options": opts,
                "version_main": detect_chrome_major(),
                "service_args": [
                    '--verbose',
                    f'--log-path=/tmp/chromedriver_{driver_id}.log',
                    '--whitelisted-ips='
                ],
                "keep_alive": True,
                "service_log_path": f'/tmp/chromedriver_service_{driver_id}.log',
            }
            if use_headless:
                driver_kwargs["headless"] = "new"
            elif sys.platform != "darwin":
                os.environ.setdefault("DISPLAY", ":99")

            driver = uc.Chrome(**driver_kwargs)
            
            driver.set_page_load_timeout(90)
            driver.implicitly_wait(15)
            
            try:
                logger.info(f"🔧 Быстрое тестирование драйвера #{driver_id}...")
                
                handles = driver.window_handles
                logger.info(f"✅ Драйвер #{driver_id}: найдено {len(handles)} окон")
                
                driver.get("https://api.ipify.org?format=json")
                time.sleep(2)

                route_source = driver.page_source or ""
                if re.search(r'"ip"\s*:\s*"([0-9a-fA-F:.]+)"', route_source):
                    logger.info(f"✅ Драйвер #{driver_id}: маршрут подтверждён")
                else:
                    raise RuntimeError("route healthcheck did not return an IP")
                
                logger.info(f"✅ Драйвер #{driver_id} создан и готов к работе")
                    
            except Exception as e:
                logger.error(f"❌ Драйвер #{driver_id} не прошел тестирование: {e}")
                try:
                    driver.quit()
                except:
                    pass
                raise
            
            driver._pool_id = driver_id
            
            return driver
            
        except Exception as e:
            logger.error(f"❌ Ошибка создания драйвера #{driver_id}: {e}")
            return None
    
    def _cleanup_chrome_processes(self):
        try:
            import psutil
            for process in psutil.process_iter(['pid', 'name', 'cmdline']):
                try:
                    if 'chrome' in process.info['name'].lower():
                        cmdline = ' '.join(process.info['cmdline'] or [])
                        if 'undetected_chromedriver' in cmdline:
                            process.kill()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
        except ImportError:
            pass
    
    def get_driver(self) -> Optional[uc.Chrome]:
        with self.lock:
            if not self.initialized:
                self.initialize_pool()
            
            for _ in range(len(self.available_drivers)):
                if not self.available_drivers:
                    break
                    
                driver = self.available_drivers.pop(0)
                
                try:
                    driver.window_handles
                    logger.debug(f"🔄 Выдан драйвер #{driver._pool_id}")
                    return driver
                except Exception as e:
                    logger.warning(f"❌ Драйвер #{driver._pool_id} не работает: {e}")
                    try:
                        new_driver = self._create_driver(driver._pool_id)
                        if new_driver:
                            if driver in self.drivers:
                                self.drivers.remove(driver)
                            self.drivers.append(new_driver)
                            logger.info(f"✅ Заменен нерабочий драйвер #{driver._pool_id}")
                            return new_driver
                    except Exception as create_error:
                        logger.error(f"❌ Не удалось создать замену: {create_error}")
                        continue
            
            logger.warning("⚠️ Нет доступных драйверов в пуле")
            return None
    
    def return_driver(self, driver: uc.Chrome) -> None:
        with self.lock:
            if driver and driver in self.drivers:
                try:
                    driver.current_url
                    self.available_drivers.append(driver)
                    logger.debug(f"🔄 Возвращен драйвер #{driver._pool_id}")
                except Exception as e:
                    logger.warning(f"❌ Драйвер #{driver._pool_id} неисправен: {e}")
                    self._replace_broken_driver(driver)
    
    def _replace_broken_driver(self, broken_driver: uc.Chrome) -> None:
        try:
            if broken_driver in self.drivers:
                self.drivers.remove(broken_driver)
                
            try:
                broken_driver.quit()
            except:
                pass
            
            driver_id = broken_driver._pool_id
            new_driver = self._create_driver(driver_id)
            
            if new_driver:
                self.drivers.append(new_driver)
                self.available_drivers.append(new_driver)
                logger.info(f"✅ Заменен сломанный драйвер #{driver_id}")
            else:
                logger.error(f"❌ Не удалось заменить драйвер #{driver_id}")
                
        except Exception as e:
            logger.error(f"❌ Ошибка замены драйвера: {e}")
    
    def get_stats(self) -> dict:
        with self.lock:
            return {
                'total_drivers': len(self.drivers),
                'available_drivers': len(self.available_drivers),
                'busy_drivers': len(self.drivers) - len(self.available_drivers),
                'pool_size': self.pool_size
            }
    
    def close_all(self) -> None:
        logger.info("🚪 Закрытие всех драйверов...")
        
        with self.lock:
            for driver in self.drivers:
                try:
                    driver.quit()
                except:
                    pass
            
            self.drivers.clear()
            self.available_drivers.clear()
            self.initialized = False
            
        logger.info("✅ Все драйверы закрыты")

    def log_stats(self) -> None:
        stats = self.get_stats()
        logger.info(f"📊 Статистика пула: {stats['available_drivers']}/{stats['total_drivers']} драйверов доступно")

    def health_check(self) -> bool:
        with self.lock:
            working_drivers = 0
            broken_drivers = []
            
            for driver in self.drivers:
                try:
                    handles = driver.window_handles
                    
                    working_drivers += 1
                    logger.debug(f"✅ Драйвер #{driver._pool_id} работает")
                    
                except Exception as e:
                    logger.warning(f"❌ Драйвер #{driver._pool_id} не работает: {e}")
                    broken_drivers.append(driver)
            
            for broken_driver in broken_drivers:
                if broken_driver in self.available_drivers:
                    self.available_drivers.remove(broken_driver)
            
            health_rate = working_drivers / len(self.drivers) if self.drivers else 0
            logger.info(f"💊 Здоровье пула: {working_drivers}/{len(self.drivers)} ({health_rate:.1%})")
            
            return health_rate > 0.3  
driver_pool = DriverPool(pool_size=2)
