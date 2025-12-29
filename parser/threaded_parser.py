"""
Многопоточная обработка объявлений с пулом драйверов
"""
import asyncio
import concurrent.futures
import logging
import random
import time
import psutil
import os

from typing import List, Optional, Callable, Any
from threading import Lock
from core.models import Offer
from parser.driver_pool import driver_pool

logger = logging.getLogger(__name__)

class ThreadedOfferProcessor:
    
    def __init__(self, max_workers: int = 4): 
        self.max_workers = max_workers
        self.session_lock = Lock()
        self.processed_count = 0
        self.total_count = 0
        
    def process_offers_batch(self, 
                            offer_urls: List[str], 
                            parser_instance,
                            lot_uuid: str,
                            offer_type: str,
                            lot_area: float,
                            batch_size: int = 10) -> List[Offer]:
        logger.info(f"🧠 Выбор метода обработки для {len(offer_urls)} объявлений")
        
        # Для малого количества объявлений - последовательная обработка
        if len(offer_urls) <= 15:
            logger.info(f"🔄 Мало объявлений ({len(offer_urls)}), используем последовательную обработку")
            return self._process_sequential_with_parser(offer_urls, parser_instance, lot_uuid, offer_type, lot_area)
        
        # Для среднего количества - многовкладочная обработка
        elif len(offer_urls) <= 80:
            logger.info(f"🚀 Среднее количество ({len(offer_urls)}), используем многовкладочную обработку")
            
            try:
                from parser.tab_based_parser import get_tab_processor
                tab_processor = get_tab_processor(parser_instance)
                
                # Проверяем здоровье драйвера
                try:
                    parser_instance.driver.current_url
                except Exception as e:
                    logger.warning(f"⚠️ Проблема с драйвером: {e}")
                    parser_instance.refresh_session(force_recreate=True)
                    tab_processor.driver = parser_instance.driver
                    logger.info("✅ Сессия драйвера восстановлена")
                
                # Уменьшенный размер батча для стабильности
                return tab_processor.process_offers_with_tabs(
                    offer_urls, lot_uuid, offer_type, lot_area, batch_size=3
                )
                
            except Exception as e:
                logger.error(f"❌ Ошибка многовкладочной обработки: {e}")
                logger.info("🔄 Переключаемся на последовательную обработку")
                return self._process_sequential_with_parser(offer_urls, parser_instance, lot_uuid, offer_type, lot_area)
        
        # Для большого количества - чанки с перезапуском драйвера
        else:
            logger.info(f"🔥 Много объявлений ({len(offer_urls)}), используем многовкладочную обработку малыми батчами")
            
            try:
                from parser.tab_based_parser import get_tab_processor
                tab_processor = get_tab_processor(parser_instance)
                
                # Уменьшаем размер чанка для стабильности
                chunk_size = 30  
                chunks = [offer_urls[i:i + chunk_size] for i in range(0, len(offer_urls), chunk_size)]
                
                all_offers = []
                consecutive_failures = 0
                
                for chunk_idx, chunk in enumerate(chunks):
                    logger.info(f"🔄 Обработка чанка {chunk_idx + 1}/{len(chunks)} ({len(chunk)} объявлений)")
                    
                    try:
                        # Проверяем драйвер перед каждым чанком
                        try:
                            parser_instance.driver.current_url
                        except Exception as e:
                            logger.warning(f"⚠️ Проблема с драйвером в чанке {chunk_idx + 1}: {e}")
                            parser_instance.refresh_session(force_recreate=True)
                            tab_processor.driver = parser_instance.driver
                            logger.info("✅ Сессия драйвера восстановлена")
                        
                        chunk_offers = tab_processor.process_offers_with_tabs(
                            chunk, lot_uuid, offer_type, lot_area, batch_size=3
                        )
                        all_offers.extend(chunk_offers)
                        logger.info(f"✅ Чанк {chunk_idx + 1}: {len(chunk_offers)} объявлений обработано")
                        consecutive_failures = 0  # Сбрасываем счётчик неудач

                    except Exception as e:
                        logger.error(f"❌ Ошибка в чанке {chunk_idx + 1}: {e}")
                        consecutive_failures += 1
                        
                        # Если много неудач подряд - переключаемся на последовательную обработку
                        if consecutive_failures >= 2:
                            logger.warning(f"⚠️ {consecutive_failures} чанков подряд провалились, переключаемся на последовательный режим")
                            remaining_offers = self._process_sequential_with_parser(
                                [url for c in chunks[chunk_idx:] for url in c],
                                parser_instance, lot_uuid, offer_type, lot_area
                            )
                            all_offers.extend(remaining_offers)
                            break
                        
                        logger.info("🔄 Переключаемся на последовательную обработку для этого чанка")
                        sequential_offers = self._process_sequential_with_parser(
                            chunk, parser_instance, lot_uuid, offer_type, lot_area
                        )
                        all_offers.extend(sequential_offers)
                        logger.info(f"🔄 Чанк {chunk_idx + 1}: {len(sequential_offers)} объявлений (последовательно)")
                    
                    # Перезапуск драйвера каждые 2 чанка для предотвращения утечек памяти
                    if (chunk_idx + 1) % 2 == 0:
                        parser_instance.refresh_session(force_recreate=True)
                        tab_processor.driver = parser_instance.driver
                        logger.info(f"🔄 Драйвер перезапущен после чанка {chunk_idx + 1}")
                    
                    # Проверка памяти
                    mem = psutil.Process(os.getpid()).memory_info().rss / 1024 ** 2
                    if mem > 1500:  # Уменьшаем порог до 1.5GB
                        logger.warning(f"⚠️ Использование памяти {mem:.1f} MB, перезапускаем драйвер")
                        parser_instance.refresh_session(force_recreate=True)
                        tab_processor.driver = parser_instance.driver

                    if chunk_idx < len(chunks) - 1:
                        pause_time = random.uniform(1.5, 3)  
                        logger.info(f"⏸️ Пауза {pause_time:.1f}с между чанками")
                        time.sleep(pause_time)
                
                return all_offers
                
            except Exception as e:
                logger.error(f"❌ Ошибка многовкладочной обработки: {e}")
                logger.info("🔄 Окончательный fallback к последовательной обработке")
                return self._process_sequential_with_parser(offer_urls, parser_instance, lot_uuid, offer_type, lot_area)


    def _process_with_driver_pool(self, offer_urls: List[str], parser_instance, lot_uuid: str, offer_type: str, lot_area: float, batch_size: int) -> List[Offer]:
        """Обработка с пулом драйверов (оригинальная логика)"""
        logger.info(f"🚀 МНОГОПОТОЧНАЯ ОБРАБОТКА: {len(offer_urls)} объявлений")
        
        self.total_count = len(offer_urls)
        self.processed_count = 0
        
        batches = [offer_urls[i:i + batch_size] for i in range(0, len(offer_urls), batch_size)]
        
        all_offers = []
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_batch = {
                executor.submit(
                    self._process_batch_with_pool,
                    batch,
                    parser_instance,
                    lot_uuid,
                    offer_type,
                    lot_area,
                    batch_idx
                ): batch_idx
                for batch_idx, batch in enumerate(batches)
            }
            
            for future in concurrent.futures.as_completed(future_to_batch):
                batch_idx = future_to_batch[future]
                try:
                    batch_offers = future.result()
                    all_offers.extend(batch_offers)
                    
                    progress = (self.processed_count / self.total_count) * 100
                    logger.info(f"📊 Прогресс: {self.processed_count}/{self.total_count} ({progress:.1f}%)")
                    
                except Exception as e:
                    logger.error(f"❌ Ошибка в батче {batch_idx}: {e}")
                    continue
        
        logger.info(f"🎉 Многопоточная обработка завершена: {len(all_offers)} объявлений")
        return all_offers


    def _process_sequential_with_parser(self, 
                                    offer_urls: List[str],
                                    parser_instance,
                                    lot_uuid: str,
                                    offer_type: str,
                                    lot_area: float) -> List[Offer]:
        logger.info(f"🔄 Последовательная обработка {len(offer_urls)} объявлений с основным драйвером")
        
        offers = []
        
        for i, url in enumerate(offer_urls):
            try:
                logger.info(f"📄 Объявление {i+1}/{len(offer_urls)}: {url}")
                
                offer = parser_instance._parse_single_offer(url, lot_uuid, offer_type, lot_area)
                
                if offer:
                    offers.append(offer)
                    logger.info(f"✅ Объявление {i+1} обработано")
                else:
                    logger.warning(f"❌ Объявление {i+1} не обработано")
                
                time.sleep(random.uniform(1, 2))
                
            except Exception as e:
                logger.error(f"❌ Ошибка парсинга объявления {i+1}: {e}")
                continue
        
        logger.info(f"🎉 Последовательная обработка завершена: {len(offers)} объявлений")
        return offers
    
    def _process_batch_with_pool(self, 
                                batch_urls: List[str],
                                parser_instance,
                                lot_uuid: str,
                                offer_type: str,
                                lot_area: float,
                                batch_idx: int) -> List[Offer]:
        """Обрабатывает один батч используя драйвер из пула"""
        thread_id = f"T{batch_idx:02d}"
        logger.info(f"🧵 {thread_id}: Обработка батча {batch_idx + 1} ({len(batch_urls)} объявлений)")
        
        driver = driver_pool.get_driver()
        if not driver:
            logger.error(f"🧵 {thread_id}: ❌ Не удалось получить драйвер из пула")
            return []
        
        batch_offers = []
        
        try:
            for i, url in enumerate(batch_urls):
                try:
                    delay = random.uniform(0.5, 1.5)
                    time.sleep(delay)
                    
                    offer = parser_instance.parse_single_offer_with_driver(
                        driver, url, lot_uuid, offer_type, lot_area
                    )
                    
                    if offer:
                        batch_offers.append(offer)
                        logger.debug(f"🧵 {thread_id}: ✅ Объявление {i+1}/{len(batch_urls)}")
                    else:
                        logger.debug(f"🧵 {thread_id}: ❌ Объявление {i+1}/{len(batch_urls)}")
                    
                    with self.session_lock:
                        self.processed_count += 1
                    
                except Exception as e:
                    logger.error(f"🧵 {thread_id}: Ошибка при обработке объявления {i+1}: {e}")
                    continue
                    
        finally:
            driver_pool.return_driver(driver)
        
        logger.info(f"🧵 {thread_id}: Завершен батч {batch_idx + 1} - {len(batch_offers)} объявлений")
        return batch_offers
    
    def _process_sequential_with_pool(self, 
                                     offer_urls: List[str],
                                     parser_instance,
                                     lot_uuid: str,
                                     offer_type: str,
                                     lot_area: float) -> List[Offer]:
        logger.info(f"🔄 Последовательная обработка {len(offer_urls)} объявлений")
        
        driver = driver_pool.get_driver()
        if not driver:
            logger.error("❌ Не удалось получить драйвер из пула")
            return []
        
        offers = []
        
        try:
            for i, url in enumerate(offer_urls):
                try:
                    logger.info(f"📄 Объявление {i+1}/{len(offer_urls)}: {url}")
                    
                    offer = parser_instance.parse_single_offer_with_driver(
                        driver, url, lot_uuid, offer_type, lot_area
                    )
                    
                    if offer:
                        offers.append(offer)
                        logger.info(f"✅ Объявление {i+1} обработано")
                    else:
                        logger.warning(f"❌ Объявление {i+1} не обработано")
                    
                    time.sleep(random.uniform(1, 2))
                    
                except Exception as e:
                    logger.error(f"❌ Ошибка парсинга объявления {i+1}: {e}")
                    continue
                    
        finally:
            driver_pool.return_driver(driver)
        
        logger.info(f"🎉 Последовательная обработка завершена: {len(offers)} объявлений")
        return offers

threaded_processor = ThreadedOfferProcessor(max_workers=4)