# СОЗДАЕМ НОВЫЙ ФАЙЛ: parser/tab_based_parser.py

"""
Многопоточная обработка объявлений через вкладки в одном драйвере
"""
import asyncio
import concurrent.futures
import logging
import random
import time
import psutil
import os
from typing import List, Optional
from threading import Lock
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from core.models import Offer

logger = logging.getLogger(__name__)

class TabBasedProcessor:
    """Многопоточная обработка через вкладки в одном драйвере"""
    
    def __init__(self, parser_instance, max_tabs: int = 8):
        self.parser = parser_instance
        self.max_tabs = max_tabs
        self.driver = parser_instance.driver
        self.tab_lock = Lock()
        self.processed_count = 0
        self.total_count = 0
        self.main_tab = None
        
    def process_offers_with_tabs(self, 
                                offer_urls: List[str],
                                lot_uuid: str,
                                offer_type: str,
                                lot_area: float,
                                batch_size: int = 6) -> List[Offer]:
        logger.info(f"🚀 МНОГОВКЛАДОЧНАЯ ОБРАБОТКА: {len(offer_urls)} объявлений")
        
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
        logger.info(f"📂 Безопасная обработка батча {batch_idx} ({len(batch_urls)} объявлений)")
        
        offers = []
        session_recovery_attempts = 0
        max_recovery_attempts = 2
        
        for i, url in enumerate(batch_urls):
            for attempt in range(3):  
                try:
                    logger.debug(f"🔄 Объявление {i+1}/{len(batch_urls)}: {url} (попытка {attempt + 1})")
                    
                    try:
                        self.driver.current_url
                    except Exception as e:
                        if self._is_session_lost(str(e)):
                            logger.warning(f"⚠️ Потеряна сессия перед объявлением {i+1}: {e}")
                            
                            if session_recovery_attempts < max_recovery_attempts:
                                session_recovery_attempts += 1
                                if self._recover_driver_session():
                                    logger.info(f"✅ Сессия восстановлена, продолжаем обработку")
                                    continue  
                                else:
                                    logger.error(f"❌ Не удалось восстановить сессию, пропускаем объявление {i+1}")
                                    break
                            else:
                                logger.error(f"❌ Превышено максимальное количество попыток восстановления ({max_recovery_attempts})")
                                return offers  
                        else:
                            raise e
                    
                    original_timeout = 60
                    try:
                        original_timeout = self.driver.get_page_load_timeout()
                    except:
                        pass
                    
                    self.driver.set_page_load_timeout(15)  
                    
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
                            logger.debug(f"❌ Объявление {i+1} не извлечено")
                    else:
                        logger.warning(f"⚠️ Объявление {i+1}: страница слишком мала")
                    
                    try:
                        self.driver.close()
                    except:
                        pass
                    
                    try:
                        self.driver.switch_to.window(self.main_tab)
                    except Exception as switch_error:
                        try:
                            tabs = self.driver.window_handles
                            if tabs:
                                self.driver.switch_to.window(tabs[0])
                                self.main_tab = tabs[0]
                                logger.debug(f"🔄 Переключились на новую главную вкладку: {self.main_tab}")
                        except:
                            pass
                    
                    self.driver.set_page_load_timeout(original_timeout)
                    
                    break  
                    
                except Exception as e:
                    logger.error(f"❌ Ошибка обработки объявления {i+1} (попытка {attempt + 1}): {e}")
                    
                    if self._is_session_lost(str(e)):
                        logger.warning(f"⚠️ Потеряна сессия во время обработки объявления {i+1}")
                        
                        if session_recovery_attempts < max_recovery_attempts:
                            session_recovery_attempts += 1
                            if self._recover_driver_session():
                                logger.info(f"✅ Сессия восстановлена, повторяем попытку")
                                continue  
                            else:
                                logger.error(f"❌ Не удалось восстановить сессию")
                                break
                        else:
                            logger.error(f"❌ Превышено максимальное количество попыток восстановления")
                            return offers
                    
                    try:
                        self.driver.switch_to.window(self.main_tab)
                    except:
                        try:
                            tabs = self.driver.window_handles
                            if tabs:
                                self.driver.switch_to.window(tabs[0])
                                self.main_tab = tabs[0]
                        except:
                            pass
                    
                    if attempt == 2:
                        logger.error(f"❌ Все попытки исчерпаны для объявления {i+1}")
                        break
                    
                    time.sleep(random.uniform(1, 3))
        
        return offers

    def _process_sequential_fallback(self, urls: List[str], lot_uuid: str, offer_type: str, lot_area: float) -> List[Offer]:
        logger.info(f"🔄 Последовательная обработка fallback: {len(urls)} URL")
        
        offers = []
        for i, url in enumerate(urls):
            try:
                logger.debug(f"📄 Последовательно {i+1}/{len(urls)}: {url}")
                
                self.driver.switch_to.window(self.main_tab)
                
                self.driver.get(url)
                time.sleep(random.uniform(1, 2))
                
                page_source = self.driver.page_source
                offer = self.parser.extract_offer_data(page_source, url, lot_uuid, offer_type, lot_area)
                
                if offer:
                    offers.append(offer)
                    logger.debug(f"✅ Последовательно обработано {i+1}/{len(urls)}")
                else:
                    logger.debug(f"❌ Последовательно НЕ обработано {i+1}/{len(urls)}")
                    
            except Exception as e:
                logger.error(f"❌ Ошибка последовательной обработки {i+1}: {e}")
                continue
        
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