# СОЗДАЕМ НОВЫЙ ФАЙЛ: parser/tab_based_parser.py

"""
Многопоточная обработка объявлений через вкладки в одном драйвере
С watchdog для предотвращения зависаний
"""
import asyncio
import concurrent.futures
import logging
import random
import time
import psutil
import os
import signal
import subprocess
from typing import List, Optional
from threading import Lock, Thread, Event
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import WebDriverException, TimeoutException
from core.models import Offer

logger = logging.getLogger(__name__)

# Максимальное время на обработку одного объявления (в секундах)
OFFER_PROCESSING_TIMEOUT = 30
# Максимальное время на один батч
BATCH_PROCESSING_TIMEOUT = 120
# Максимальное количество вкладок одновременно
MAX_CONCURRENT_TABS = 3
# Минимальная пауза между операциями с драйвером
MIN_DRIVER_PAUSE = 0.3
# Максимальное количество попыток для одного URL
MAX_URL_ATTEMPTS = 2


class DriverWatchdog:
    """Watchdog для мониторинга зависших операций драйвера"""
    
    def __init__(self, timeout: float, on_timeout_callback):
        self.timeout = timeout
        self.on_timeout = on_timeout_callback
        self._stop_event = Event()
        self._last_activity = time.time()
        self._thread: Optional[Thread] = None
        self._active = False
    
    def start(self):
        """Запуск watchdog"""
        self._stop_event.clear()
        self._last_activity = time.time()
        self._active = True
        self._thread = Thread(target=self._monitor, daemon=True)
        self._thread.start()
        logger.debug(f"🐕 Watchdog запущен с таймаутом {self.timeout}с")
    
    def stop(self):
        """Остановка watchdog"""
        self._active = False
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)
        logger.debug("🐕 Watchdog остановлен")
    
    def ping(self):
        """Обновление времени активности"""
        self._last_activity = time.time()
    
    def _monitor(self):
        """Мониторинг в отдельном потоке"""
        while not self._stop_event.wait(timeout=1):
            if not self._active:
                break
            elapsed = time.time() - self._last_activity
            if elapsed > self.timeout:
                logger.error(f"🐕⚠️ Watchdog: таймаут {elapsed:.1f}с > {self.timeout}с!")
                try:
                    self.on_timeout()
                except Exception as e:
                    logger.error(f"Ошибка в callback watchdog: {e}")
                self._last_activity = time.time()  # Reset после callback
                # Прерываем мониторинг после срабатывания - драйвер будет пересоздан
                break


class TabBasedProcessor:
    """Многопоточная обработка через вкладки в одном драйвере с watchdog и circuit breaker"""
    
    def __init__(self, parser_instance, max_tabs: int = MAX_CONCURRENT_TABS):
        self.parser = parser_instance
        self.max_tabs = max_tabs
        self.driver = parser_instance.driver
        self.tab_lock = Lock()
        self.processed_count = 0
        self.total_count = 0
        self.main_tab = None
        # Circuit breaker для переключения на последовательный режим
        self._consecutive_timeouts = 0
        self._max_timeouts_before_fallback = 2
        self._use_sequential_mode = False
        
    def process_offers_with_tabs(self, 
                                offer_urls: List[str],
                                lot_uuid: str,
                                offer_type: str,
                                lot_area: float,
                                batch_size: int = 6,
                                progress_callback=None) -> List[Offer]:
        logger.info(f"🚀 МНОГОВКЛАДОЧНАЯ ОБРАБОТКА: {len(offer_urls)} объявлений")
        
        # Проверяем circuit breaker - если было много зависаний, сразу идем в последовательный режим
        if self._use_sequential_mode:
            logger.warning("⚡ Circuit breaker активен - используем последовательный режим")
            return self._process_sequential_fallback(offer_urls, lot_uuid, offer_type, lot_area)
        
        try:
            self.driver.current_url
            self.main_tab = self.driver.current_window_handle
            logger.info(f"✅ Драйвер работает, главная вкладка: {self.main_tab}")
        except Exception as e:
            logger.error(f"❌ Драйвер не работает: {e}")
            
            if self._recover_driver_session():
                logger.info("✅ Сессия восстановлена, продолжаем обработку")
            else:
                logger.error("❌ Не удалось восстановить сессию, используем последовательную обработку")
                return self._process_sequential_fallback(offer_urls, lot_uuid, offer_type, lot_area)
        
        safe_batch_size = min(batch_size, 4)  
        batches = [offer_urls[i:i + safe_batch_size] for i in range(0, len(offer_urls), safe_batch_size)]
        
        logger.info(f"📊 Разбито на {len(batches)} батчей по {safe_batch_size} объявлений")
        
        all_offers = []
        successful_batches = 0
        failed_batches = 0
        
        for batch_idx, batch in enumerate(batches):
            # Проверяем circuit breaker после каждого батча
            if self._use_sequential_mode:
                remaining_urls = []
                for remaining_batch in batches[batch_idx:]:
                    remaining_urls.extend(remaining_batch)
                if remaining_urls:
                    logger.warning(f"⚡ Circuit breaker сработал, обрабатываем оставшиеся {len(remaining_urls)} URL последовательно")
                    sequential_offers = self._process_sequential_fallback(remaining_urls, lot_uuid, offer_type, lot_area)
                    all_offers.extend(sequential_offers)
                break
            
            logger.info(f"🔄 Обработка батча {batch_idx + 1}/{len(batches)} ({len(batch)} объявлений)")
            
            try:
                batch_start_time = time.time()
                
                try:
                    self.driver.current_url
                except Exception as e:
                    if self._is_session_lost(str(e)):
                        logger.warning(f"⚠️ Потеряна сессия перед батчем {batch_idx + 1}")
                        if not self._recover_driver_session():
                            logger.error(f"❌ Не удалось восстановить сессию для батча {batch_idx + 1}")
                            failed_batches += 1
                            continue
                    else:
                        raise e
                
                batch_offers = self._process_simple_batch_safe(batch, lot_uuid, offer_type, lot_area, batch_idx)
                
                batch_duration = time.time() - batch_start_time
                
                if batch_offers:
                    all_offers.extend(batch_offers)
                    successful_batches += 1
                    logger.info(f"✅ Батч {batch_idx + 1} завершен за {batch_duration:.1f}с: {len(batch_offers)} объявлений")
                    if progress_callback:
                        try:
                            progress_callback(list(all_offers))
                        except Exception as callback_error:
                            logger.warning(f"⚠️ Ошибка progress_callback для батча {batch_idx + 1}: {callback_error}")
                else:
                    logger.warning(f"⚠️ Батч {batch_idx + 1} не дал результатов")
                    failed_batches += 1
                    
                    if failed_batches >= 3:
                        logger.warning(f"⚠️ {failed_batches} батчей подряд не дали результатов, переходим к последовательной обработке")
                        
                        remaining_urls = []
                        for remaining_batch in batches[batch_idx + 1:]:
                            remaining_urls.extend(remaining_batch)
                        
                        if remaining_urls:
                            sequential_offers = self._process_sequential_fallback(remaining_urls, lot_uuid, offer_type, lot_area)
                            all_offers.extend(sequential_offers)
                            logger.info(f"🔄 Последовательно обработано {len(sequential_offers)} объявлений")
                    
                        break
                
            except Exception as e:
                logger.error(f"❌ Ошибка в батче {batch_idx + 1}: {e}")
                failed_batches += 1
                
                if self._is_session_lost(str(e)):
                    logger.warning(f"⚠️ Потеряна сессия в батче {batch_idx + 1}")
                    if not self._recover_driver_session():
                        logger.error(f"❌ Не удалось восстановить сессию, переходим к последовательной обработке")
                        
                        remaining_urls = []
                        for remaining_batch in batches[batch_idx:]:
                            remaining_urls.extend(remaining_batch)
                        
                        sequential_offers = self._process_sequential_fallback(remaining_urls, lot_uuid, offer_type, lot_area)
                        all_offers.extend(sequential_offers)
                        logger.info(f"🔄 Последовательно обработано {len(sequential_offers)} объявлений")
                        break



            
            if len(all_offers) > 0:
                failed_batches = 0

            self._cleanup_tabs()
            logger.info(f"🧹 Вкладки очищены после батча {batch_idx + 1}")
            mem = psutil.Process(os.getpid()).memory_info().rss / 1024 ** 2
            if mem > 2000:
                logger.warning(f"⚠️ Использование памяти {mem:.1f} MB, перезапускаем драйвер")
                parser_instance.refresh_session()
            
            if batch_idx < len(batches) - 1:
                pause_time = random.uniform(1, 3)  
                time.sleep(pause_time)


        
        success_rate = successful_batches / len(batches) * 100 if batches else 0
        logger.info(f"🎉 Многовкладочная обработка завершена: {len(all_offers)} объявлений ({success_rate:.1f}% батчей успешно)")
        
        return all_offers

    def _is_session_lost(self, error_message: str) -> bool:
        session_lost_indicators = [
            'invalid session id',
            'session not created',
            'chrome not reachable',
            'connection refused',
            'chrome process is not alive',
            'session deleted because of page crash',
            'target window already closed',
            'chrome crashed',
            'chrome has crashed',
            'browser process died',
            'session deleted',
            'no such window',
            'disconnected',
            'connection lost',
            'chrome process terminated',
            'session not found',
            'websocket connection closed',
            'chromedriver crashed',
            'chrome binary missing',
            'chrome process exited',
            'session timed out'
        ]
        
        error_lower = str(error_message).lower()
        return any(indicator in error_lower for indicator in session_lost_indicators)

    def check_driver_health(self) -> bool:
        try:
            handles = self.driver.window_handles
            current_url = self.driver.current_url
            
            if len(handles) >= 1:
                log.debug(f"✅ Драйвер здоров: {len(handles)} окон, URL: {current_url}")
                return True
            else:
                log.warning("⚠️ Драйвер нездоров: нет окон")
                return False
                
        except Exception as e:
            log.warning(f"⚠️ Проверка здоровья драйвера провалена: {e}")
            return False

    def ensure_driver_health(self):
        if not self.check_driver_health():
            log.warning("⚠️ Драйвер нездоров, восстанавливаем...")
            self.refresh_session()

    def _recover_driver_session(self) -> bool:
        logger.warning("🔄 Попытка восстановления потерянной сессии драйвера...")
        
        recovery_attempts = 0
        max_recovery_attempts = 3
        
        while recovery_attempts < max_recovery_attempts:
            try:
                recovery_attempts += 1
                logger.info(f"🔄 Попытка восстановления {recovery_attempts}/{max_recovery_attempts}")
                
                try:
                    if hasattr(self, 'driver') and self.driver:
                        self.driver.quit()
                        time.sleep(3)
                except:
                    pass
                
                success = self.parser.refresh_session()
                
                if success:
                    self.driver = self.parser.driver
                    
                    self.driver.current_url
                    self.main_tab = self.driver.current_window_handle
                    
                    logger.info("✅ Сессия драйвера восстановлена")
                    return True
                else:
                    logger.warning(f"⚠️ Попытка {recovery_attempts} не удалась")
                    if recovery_attempts < max_recovery_attempts:
                        time.sleep(10) 
                        continue
                        
            except Exception as e:
                logger.error(f"❌ Ошибка при восстановлении сессии (попытка {recovery_attempts}): {e}")
                
                if recovery_attempts < max_recovery_attempts:
                    logger.info(f"🔄 Ждем 15 секунд перед повторной попыткой...")
                    time.sleep(15)
                    continue
        
        logger.error("❌ Все попытки восстановления сессии провалены")
        return False


    def _process_simple_batch_safe(self, batch_urls: List[str], lot_uuid: str, offer_type: str, lot_area: float, batch_idx: int) -> List[Offer]:
        """Безопасная обработка батча с watchdog и строгими таймаутами"""
        logger.info(f"📂 Безопасная обработка батча {batch_idx} ({len(batch_urls)} объявлений)")
        
        offers = []
        session_recovery_attempts = 0
        max_recovery_attempts = 2
        batch_start_time = time.time()
        
        # Создаем watchdog для обнаружения зависаний
        def on_batch_timeout():
            logger.error(f"🐕💥 Батч {batch_idx} завис! Принудительная очистка драйвера...")
            self._emergency_cleanup()
        
        watchdog = DriverWatchdog(timeout=BATCH_PROCESSING_TIMEOUT, on_timeout_callback=on_batch_timeout)
        watchdog.start()
        
        try:
            for i, url in enumerate(batch_urls):
                # Проверяем общий таймаут батча
                if time.time() - batch_start_time > BATCH_PROCESSING_TIMEOUT - 10:
                    logger.warning(f"⏰ Батч {batch_idx} близок к таймауту, прекращаем обработку")
                    break
                
                offer = self._process_single_url_with_timeout(
                    url=url,
                    lot_uuid=lot_uuid,
                    offer_type=offer_type,
                    lot_area=lot_area,
                    index=i,
                    total=len(batch_urls),
                    watchdog=watchdog
                )
                
                if offer:
                    offers.append(offer)
                
                # Ping watchdog после каждого URL
                watchdog.ping()
                
                # Небольшая пауза между URL
                time.sleep(MIN_DRIVER_PAUSE)
        
        except Exception as e:
            logger.error(f"❌ Критическая ошибка в батче {batch_idx}: {e}")
        
        finally:
            watchdog.stop()
            # Очистка вкладок после батча
            self._safe_cleanup_tabs()
        
        return offers
    
    def _process_single_url_with_timeout(self, url: str, lot_uuid: str, offer_type: str, 
                                          lot_area: float, index: int, total: int,
                                          watchdog: DriverWatchdog) -> Optional[Offer]:
        """Обработка одного URL с таймаутом и восстановлением"""
        
        for attempt in range(MAX_URL_ATTEMPTS):
            start_time = time.time()
            watchdog.ping()
            
            try:
                logger.debug(f"🔄 Объявление {index+1}/{total}: {url} (попытка {attempt + 1})")
                
                # Проверяем здоровье драйвера
                if not self._quick_driver_check():
                    logger.warning(f"⚠️ Драйвер нездоров, восстанавливаем...")
                    if not self._recover_driver_session():
                        logger.error("❌ Не удалось восстановить драйвер")
                        return None
                
                # Устанавливаем агрессивные таймауты
                self.driver.set_page_load_timeout(OFFER_PROCESSING_TIMEOUT)
                self.driver.set_script_timeout(10)
                
                # Открываем новую вкладку
                self.driver.execute_script("window.open('about:blank');")
                new_tab = self.driver.window_handles[-1]
                self.driver.switch_to.window(new_tab)
                
                watchdog.ping()
                
                # Загружаем страницу
                self.driver.get(url)
                time.sleep(random.uniform(0.3, 0.7))
                
                watchdog.ping()
                
                # Получаем контент
                page_source = self.driver.page_source
                
                offer = None
                if len(page_source) > 1000:
                    offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                    if offer:
                        logger.debug(f"✅ Объявление {index+1} обработано за {time.time() - start_time:.1f}с")
                else:
                    logger.warning(f"⚠️ Объявление {index+1}: страница слишком мала ({len(page_source)} символов)")
                
                # Закрываем вкладку
                self._safe_close_tab(new_tab)
                
                return offer
                
            except TimeoutException as te:
                logger.warning(f"⏱️ Таймаут для объявления {index+1}: {te}")
                self._safe_close_current_tab()
                if attempt < MAX_URL_ATTEMPTS - 1:
                    time.sleep(1)
                    continue
                    
            except WebDriverException as we:
                error_msg = str(we).lower()
                logger.error(f"❌ WebDriverException для объявления {index+1}: {we}")
                
                # Проверяем критические ошибки
                if self._is_session_lost(error_msg):
                    logger.warning("⚠️ Сессия потеряна, восстанавливаем...")
                    self._recover_driver_session()
                else:
                    self._safe_close_current_tab()
                    
                if attempt < MAX_URL_ATTEMPTS - 1:
                    time.sleep(2)
                    continue
                    
            except Exception as e:
                logger.error(f"❌ Неожиданная ошибка для объявления {index+1}: {e}")
                self._safe_close_current_tab()
                
                if attempt < MAX_URL_ATTEMPTS - 1:
                    time.sleep(1)
                    continue
        
        logger.error(f"❌ Все попытки исчерпаны для объявления {index+1}")
        return None
    
    def _quick_driver_check(self) -> bool:
        """Быстрая проверка здоровья драйвера"""
        try:
            _ = self.driver.current_url
            return True
        except:
            return False
    
    def _safe_close_tab(self, tab_handle: str):
        """Безопасное закрытие конкретной вкладки"""
        try:
            current_tabs = self.driver.window_handles
            if tab_handle in current_tabs and len(current_tabs) > 1:
                self.driver.switch_to.window(tab_handle)
                self.driver.close()
            
            # Возвращаемся на главную вкладку
            remaining_tabs = self.driver.window_handles
            if self.main_tab in remaining_tabs:
                self.driver.switch_to.window(self.main_tab)
            elif remaining_tabs:
                self.main_tab = remaining_tabs[0]
                self.driver.switch_to.window(self.main_tab)
        except Exception as e:
            logger.debug(f"Ошибка при закрытии вкладки: {e}")
    
    def _safe_close_current_tab(self):
        """Безопасное закрытие текущей вкладки"""
        try:
            tabs = self.driver.window_handles
            if len(tabs) > 1:
                self.driver.close()
                remaining = self.driver.window_handles
                if remaining:
                    self.driver.switch_to.window(remaining[0])
                    self.main_tab = remaining[0]
        except Exception as e:
            logger.debug(f"Ошибка при закрытии текущей вкладки: {e}")
    
    def _safe_cleanup_tabs(self):
        """Безопасная очистка всех вкладок кроме главной"""
        try:
            all_tabs = self.driver.window_handles
            if len(all_tabs) <= 1:
                return
            
            for tab in all_tabs:
                if tab != self.main_tab:
                    try:
                        self.driver.switch_to.window(tab)
                        self.driver.close()
                    except:
                        pass
            
            # Возвращаемся на главную
            remaining = self.driver.window_handles
            if remaining:
                if self.main_tab in remaining:
                    self.driver.switch_to.window(self.main_tab)
                else:
                    self.main_tab = remaining[0]
                    self.driver.switch_to.window(self.main_tab)
                    
        except Exception as e:
            logger.warning(f"Ошибка очистки вкладок: {e}")
    
    def _emergency_cleanup(self):
        """
        Экстренная очистка при зависании - НЕБЛОКИРУЮЩАЯ версия.
        Использует subprocess для гарантированного убийства Chrome без зависаний.
        """
        logger.warning("🆘 Экстренная очистка драйвера (неблокирующая)...")
        
        # 1. СНАЧАЛА убиваем ВСЕ Chrome процессы через pkill (самый надежный способ)
        try:
            import subprocess
            # Убиваем все Chrome процессы агрессивно с таймаутом 3 секунды
            subprocess.run(['pkill', '-9', '-f', 'chromium'], capture_output=True, timeout=3)
            subprocess.run(['pkill', '-9', '-f', 'chrome'], capture_output=True, timeout=3)
            subprocess.run(['pkill', '-9', '-f', 'chromedriver'], capture_output=True, timeout=3)
            logger.info("🔪 Все Chrome процессы принудительно убиты через pkill")
        except subprocess.TimeoutExpired:
            logger.warning("⚠️ pkill зависло, пробуем kill -9")
            try:
                os.system('killall -9 chromium 2>/dev/null')
                os.system('killall -9 chrome 2>/dev/null')
            except:
                pass
        except Exception as e:
            logger.warning(f"⚠️ Ошибка pkill: {e}")
        
        # 2. Дополнительно через psutil если доступен
        try:
            for proc in psutil.process_iter(['pid', 'name']):
                try:
                    name = proc.info['name'].lower() if proc.info['name'] else ''
                    if 'chrom' in name:
                        proc.kill()
                except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                    continue
        except:
            pass
        
        # 3. Обнуляем ссылку на драйвер (не пытаемся quit() - он может зависнуть!)
        try:
            self.parser.driver = None
            self.driver = None
        except:
            pass
        
        # 4. Обновляем circuit breaker
        self._consecutive_timeouts += 1
        if self._consecutive_timeouts >= self._max_timeouts_before_fallback:
            logger.warning(f"⚡ Circuit breaker: {self._consecutive_timeouts} таймаутов, переключаемся на последовательный режим")
            self._use_sequential_mode = True
        
        # 5. Небольшая пауза для освобождения ресурсов
        time.sleep(2)
        
        # 6. Очищаем временные файлы
        try:
            self.parser._cleanup_temp_files()
        except:
            pass
        
        # 7. Создаем НОВЫЙ драйвер (через ChromeSingleton если external)
        try:
            logger.info("🔄 Создание нового драйвера после экстренной очистки...")
            if getattr(self.parser, '_external_driver', False):
                # Используем ChromeSingleton — НЕ создаём отдельный Chrome
                from parser.chrome_singleton import get_chrome
                chrome = get_chrome()
                chrome.restart(reason="emergency_cleanup")
                self.parser.driver = chrome.get_driver()
            else:
                self.parser.initialize_driver()
            self.driver = self.parser.driver
            self.main_tab = self.driver.current_window_handle
            logger.info("✅ Экстренная очистка завершена, новый драйвер создан")
            # Сбрасываем счетчик таймаутов при успешном восстановлении
            # но оставляем sequential mode если он уже активен
        except Exception as e:
            logger.error(f"❌ Не удалось создать новый драйвер: {e}")
            # Устанавливаем флаг что драйвер мертв и включаем sequential mode
            self.driver = None
            self.parser.driver = None
            self._use_sequential_mode = True

    def _process_sequential_fallback(self, urls: List[str], lot_uuid: str, offer_type: str, lot_area: float) -> List[Offer]:
        """
        Последовательная обработка с восстановлением драйвера.
        Используется когда многовкладочный режим зависает.
        """
        logger.info(f"🔄 Последовательная обработка fallback: {len(urls)} URL")
        
        # Проверяем/восстанавливаем драйвер
        if not self.driver:
            logger.info("🔄 Создаем драйвер для последовательной обработки...")
            try:
                if getattr(self.parser, '_external_driver', False):
                    from parser.chrome_singleton import get_chrome
                    chrome = get_chrome()
                    chrome.restart(reason="sequential_fallback")
                    self.parser.driver = chrome.get_driver()
                else:
                    self.parser.initialize_driver()
                self.driver = self.parser.driver
                self.main_tab = self.driver.current_window_handle
            except Exception as e:
                logger.error(f"❌ Не удалось создать драйвер: {e}")
                return []
        
        offers = []
        consecutive_errors = 0
        max_consecutive_errors = 5
        start_time = time.time()
        max_total_time = 300  # Максимум 5 минут на последовательную обработку
        
        for i, url in enumerate(urls):
            # Проверяем общий таймаут
            if time.time() - start_time > max_total_time:
                logger.warning(f"⏰ Превышен общий таймаут {max_total_time}с, прерываем последовательную обработку")
                break
            
            # Если слишком много ошибок подряд - пересоздаем драйвер
            if consecutive_errors >= max_consecutive_errors:
                logger.warning(f"⚠️ {consecutive_errors} ошибок подряд, пересоздаем драйвер...")
                self._emergency_cleanup()
                if not self.driver:
                    logger.error("❌ Драйвер не восстановился, прерываем")
                    break
                consecutive_errors = 0
            
            try:
                logger.debug(f"📄 Последовательно {i+1}/{len(urls)}: {url}")
                
                # Устанавливаем агрессивно короткие таймауты
                try:
                    self.driver.set_page_load_timeout(15)
                    self.driver.set_script_timeout(10)
                except:
                    pass
                
                # Проверяем драйвер с таймаутом
                url_start_time = time.time()
                try:
                    self.driver.current_url
                except:
                    logger.warning("⚠️ Драйвер не отвечает, пересоздаем...")
                    self._emergency_cleanup()
                    if not self.driver:
                        break
                    continue
                
                # Загружаем страницу
                self.driver.get(url)
                time.sleep(random.uniform(0.3, 0.6))
                
                # Проверяем что не зависли
                url_elapsed = time.time() - url_start_time
                if url_elapsed > 20:
                    logger.warning(f"⚠️ URL {i+1} обрабатывался {url_elapsed:.1f}с, пропускаем")
                    consecutive_errors += 1
                    continue
                
                page_source = self.driver.page_source
                offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                
                if offer:
                    offers.append(offer)
                    logger.debug(f"✅ Последовательно обработано {i+1}/{len(urls)}")
                    consecutive_errors = 0  # Сброс счетчика при успехе
                else:
                    logger.debug(f"❌ Последовательно НЕ обработано {i+1}/{len(urls)}")
                    
            except TimeoutException:
                logger.warning(f"⏱️ Таймаут для URL {i+1}, пропускаем")
                consecutive_errors += 1
                continue
            except Exception as e:
                logger.error(f"❌ Ошибка последовательной обработки {i+1}: {e}")
                consecutive_errors += 1
                # Проверяем не потеряна ли сессия
                if self._is_session_lost(str(e)):
                    logger.warning("⚠️ Сессия потеряна, пересоздаем драйвер...")
                    self._emergency_cleanup()
                    if not self.driver:
                        break
                continue
        
        logger.info(f"📊 Последовательная обработка завершена: {len(offers)} из {len(urls)} URL")
        return offers

    def _process_simple_batch(self, batch_urls: List[str], lot_uuid: str, offer_type: str, lot_area: float, batch_idx: int) -> List[Offer]:
        logger.info(f"📂 Простая обработка батча {batch_idx} ({len(batch_urls)} объявлений)")
        
        offers = []
        
        for i, url in enumerate(batch_urls):
            try:
                logger.debug(f"🔄 Обработка {i+1}/{len(batch_urls)}: {url}")
                
                self.driver.execute_script("window.open('');")
                new_tab = self.driver.window_handles[-1]
                
                self.driver.switch_to.window(new_tab)
                
                self.driver.get(url)
                time.sleep(random.uniform(0.5, 1.0))
                
                page_source = self.driver.page_source
                
                if len(page_source) > 1000:
                    offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                    if offer:
                        offers.append(offer)
                        logger.debug(f"✅ Объявление {i+1} обработано")
                    else:
                        logger.debug(f"❌ Объявление {i+1} не обработано")
                else:
                    logger.warning(f"⚠️ Объявление {i+1}: страница слишком мала")
                
                self.driver.close()
                
                self.driver.switch_to.window(self.main_tab)
                
            except Exception as e:
                logger.error(f"❌ Ошибка обработки объявления {i+1}: {e}")
                
                try:
                    self.driver.switch_to.window(self.main_tab)
                except:
                    pass
                
                continue
        
        return offers

    def _process_single_batch_with_tabs(self, 
                                    batch_urls: List[str],
                                    lot_uuid: str,
                                    offer_type: str,
                                    lot_area: float,
                                    batch_idx: int) -> List[Offer]:
        
        logger.info(f"📂 Обработка под-батча {batch_idx} ({len(batch_urls)} объявлений)")
        
        tabs = []
        for i, url in enumerate(batch_urls):
            try:
                logger.debug(f"🔄 Создание вкладки {i+1}/{len(batch_urls)}: {url}")
                
                try:
                    original_timeout = self.driver.timeouts.page_load
                except AttributeError:
                    original_timeout = 60
                
                self.driver.set_page_load_timeout(30)
                
                self.driver.execute_script("window.open('');")
                all_tabs = self.driver.window_handles
                new_tab = all_tabs[-1]
                
                self.driver.switch_to.window(new_tab)
                
                try:
                    self.driver.get(url)
                    time.sleep(random.uniform(0.5, 1.0))
                    
                    page_source = self.driver.page_source
                    
                    if len(page_source) > 1000:
                        offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                        
                        tabs.append({
                            'handle': new_tab,
                            'url': url,
                            'index': i,
                            'loaded': True,
                            'offer': offer  
                        })
                        
                        logger.debug(f"✅ Вкладка {i+1} обработана немедленно")
                    else:
                        logger.warning(f"⚠️ Вкладка {i+1}: страница загрузилась не полностью")
                        tabs.append({
                            'handle': new_tab,
                            'url': url,
                            'index': i,
                            'loaded': False,
                            'offer': None
                        })
                    
                except Exception as load_error:
                    logger.warning(f"⚠️ Ошибка загрузки в вкладке {i+1}: {load_error}")
                    tabs.append({
                        'handle': new_tab,
                        'url': url,
                        'index': i,
                        'loaded': False,
                        'offer': None
                    })
                
                try:
                    self.driver.close()
                    logger.debug(f"🗑️ Вкладка {i+1} закрыта")
                except Exception as close_error:
                    logger.debug(f"⚠️ Ошибка закрытия вкладки {i+1}: {close_error}")
                
                self.driver.switch_to.window(self.main_tab)
                
                self.driver.set_page_load_timeout(original_timeout)
                
                time.sleep(random.uniform(0.2, 0.5))
                
            except Exception as e:
                logger.error(f"❌ Ошибка создания вкладки {i+1}: {e}")
                continue
        
        offers = []
        for tab_info in tabs:
            if tab_info.get('offer'):
                offers.append(tab_info['offer'])
                logger.info(f"✅ Вкладка {tab_info['index'] + 1}/{len(tabs)}: результат получен")
            else:
                logger.warning(f"❌ Вкладка {tab_info['index'] + 1}/{len(tabs)}: результат не получен")
        
        return offers

    def _process_urls_sequentially(self, urls: List[str], lot_uuid: str, offer_type: str, lot_area: float) -> List[Offer]:
        
        logger.info(f"🔄 Последовательная обработка {len(urls)} URL")
        
        offers = []
        for i, url in enumerate(urls):
            try:
                logger.debug(f"📄 Последовательная обработка {i+1}/{len(urls)}: {url}")
                
                self.driver.switch_to.window(self.main_tab)
                
                self.driver.get(url)
                time.sleep(random.uniform(2, 4))
                
                page_source = self.driver.page_source
                offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                
                if offer:
                    offers.append(offer)
                    logger.info(f"✅ Последовательно обработано {i+1}/{len(urls)}")
                else:
                    logger.warning(f"❌ Последовательно НЕ обработано {i+1}/{len(urls)}")
                
            except Exception as e:
                logger.error(f"❌ Ошибка последовательной обработки {i+1}: {e}")
                continue
        
        return offers

    def _process_existing_tabs(self, tabs: List[dict], lot_uuid: str, offer_type: str, lot_area: float) -> List[Offer]:
        
        logger.info(f"📄 Обработка {len(tabs)} созданных вкладок")
        
        offers = []
        for tab_info in tabs:
            try:
                self.driver.switch_to.window(tab_info['handle'])
                
                if not tab_info['loaded']:
                    logger.debug(f"🔄 Повторная загрузка для вкладки {tab_info['index'] + 1}")
                    try:
                        self.driver.get(tab_info['url'])
                        time.sleep(2)
                    except Exception as reload_error:
                        logger.warning(f"⚠️ Повторная загрузка не удалась: {reload_error}")
                        continue
                
                page_source = self.driver.page_source
                
                if len(page_source) < 1000:
                    logger.warning(f"⚠️ Вкладка {tab_info['index'] + 1}: страница слишком мала ({len(page_source)} символов)")
                    continue
                
                offer = self.parser.extract_offer_data(
                    page_source, 
                    tab_info['url'], 
                    lot_uuid, 
                    offer_type, 
                    lot_area
                )
                
                if offer:
                    offers.append(offer)
                    logger.info(f"✅ Вкладка {tab_info['index'] + 1}/{len(tabs)}: обработано")
                else:
                    logger.warning(f"❌ Вкладка {tab_info['index'] + 1}/{len(tabs)}: не удалось извлечь данные")
                
            except Exception as e:
                logger.error(f"❌ Ошибка обработки вкладки {tab_info['index'] + 1}: {e}")
                continue
        
        return offers
    def _process_batch_with_tabs(self, 
                                batch_urls: List[str],
                                lot_uuid: str,
                                offer_type: str,
                                lot_area: float,
                                batch_idx: int) -> List[Offer]:
        
        max_tabs_per_batch = min(4, len(batch_urls))  
        
        if len(batch_urls) > max_tabs_per_batch:
            sub_batches = [batch_urls[i:i + max_tabs_per_batch] for i in range(0, len(batch_urls), max_tabs_per_batch)]
            
            all_offers = []
            for sub_batch_idx, sub_batch in enumerate(sub_batches):
                logger.info(f"🔄 Под-батч {sub_batch_idx + 1}/{len(sub_batches)} ({len(sub_batch)} объявлений)")
                
                sub_offers = self._process_single_batch_with_tabs(sub_batch, lot_uuid, offer_type, lot_area, sub_batch_idx)
                all_offers.extend(sub_offers)
                
                if sub_batch_idx < len(sub_batches) - 1:
                    time.sleep(random.uniform(2, 4))
            
            return all_offers
        else:
            return self._process_single_batch_with_tabs(batch_urls, lot_uuid, offer_type, lot_area, batch_idx) 
            
            
    def _cleanup_tabs(self):
        try:
            all_tabs = self.driver.window_handles
            
            logger.debug(f"🧹 Очистка вкладок: найдено {len(all_tabs)}, главная: {self.main_tab}")
            
            tabs_closed = 0
            for tab in all_tabs:
                if tab != self.main_tab:
                    try:
                        self.driver.switch_to.window(tab)
                        self.driver.close()
                        tabs_closed += 1
                    except Exception as e:
                        logger.debug(f"Ошибка закрытия вкладки: {e}")
            
            try:
                self.driver.switch_to.window(self.main_tab)
                logger.debug(f"✅ Закрыто {tabs_closed} вкладок, вернулись на главную")
            except Exception as e:
                logger.warning(f"⚠️ Не удалось вернуться на главную вкладку: {e}")
                
                current_tabs = self.driver.window_handles
                if current_tabs:
                    self.driver.switch_to.window(current_tabs[0])
                    self.main_tab = current_tabs[0]
                    logger.info(f"🔄 Переключились на новую главную вкладку: {self.main_tab}")
                
        except Exception as e:
            logger.error(f"❌ Критическая ошибка очистки вкладок: {e}")
            
            try:
                self.driver.execute_script("window.open('about:blank');")
                current_tabs = self.driver.window_handles
                if current_tabs:
                    self.driver.switch_to.window(current_tabs[-1])
                    self.main_tab = current_tabs[-1]
                    logger.info(f"🆘 Создана новая главная вкладка: {self.main_tab}")
            except Exception as recovery_error:
                logger.error(f"❌ Не удалось восстановить главную вкладку: {recovery_error}")

tab_processor = None

def get_tab_processor(parser_instance):
    global tab_processor
    if tab_processor is None:
        tab_processor = TabBasedProcessor(parser_instance)
    return tab_processor
