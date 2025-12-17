#!/usr/bin/env python3
"""
Тест логики обработки подвальных помещений
"""

import logging
import statistics
from typing import List, Dict, Any
from core.models import Lot, Offer
from dataclasses import dataclass, field
from datetime import datetime

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

@dataclass
class MockLot:
    """Мок-объект лота для тестирования"""
    id: str
    name: str
    address: str
    area: float
    price: float
    description: str = ""
    
    # Метрики (будут рассчитаны)
    market_price_per_sqm: float = 0.0
    current_price_per_sqm: float = 0.0
    market_value: float = 0.0
    capitalization_rub: float = 0.0
    capitalization_percent: float = 0.0
    monthly_gap: float = 0.0
    annual_yield_percent: float = 0.0
    annual_income: float = 0.0
    average_rent_price_per_sqm: float = 0.0
    market_value_method: str = "unknown"
    plus_rental: int = 0
    plus_sale: int = 0
    plus_count: int = 0
    status: str = "unknown"

@dataclass
class MockOffer:
    """Мок-объект объявления для тестирования"""
    id: str
    address: str
    area: float
    price: float
    offer_type: str  # "sale" или "rent"

class BasementLogicTester:
    """Тестировщик логики подвальных помещений"""
    
    def __init__(self):
        self.test_cases = self.create_test_cases()
    
    def create_test_cases(self) -> List[Dict[str, Any]]:
        """Создает тестовые случаи"""
        return [
            {
                "name": "Подвальный лот + обычные объявления",
                "lot": MockLot(
                    id="basement_lot_1",
                    name="Подвальное помещение",
                    address="г Москва, ул Арбат, дом 10",
                    area=100.0,
                    price=5000000.0,
                    description="Продажа подвального помещения площадью 100 кв.м"
                ),
                "sale_offers": [
                    MockOffer("sale_1", "г Москва, ул Арбат, дом 12", 90.0, 9000000.0, "sale"),
                    MockOffer("sale_2", "г Москва, ул Арбат, дом 8", 110.0, 11000000.0, "sale"),
                    MockOffer("sale_3", "г Москва, ул Арбат, дом 15", 95.0, 9500000.0, "sale"),
                ],
                "rent_offers": [
                    MockOffer("rent_1", "г Москва, ул Арбат, дом 12", 90.0, 450000.0, "rent"),
                    MockOffer("rent_2", "г Москва, ул Арбат, дом 8", 110.0, 550000.0, "rent"),
                    MockOffer("rent_3", "г Москва, ул Арбат, дом 15", 95.0, 475000.0, "rent"),
                ],
                "expected_correction": True,
                "expected_description": "Должна быть коррекция на 50% т.к. нет подвальных объявлений"
            },
            {
                "name": "Подвальный лот + подвальные объявления",
                "lot": MockLot(
                    id="basement_lot_2",
                    name="Цокольное помещение",
                    address="г Москва, ул Тверская, дом 20",
                    area=80.0,
                    price=4000000.0,
                    description="Продажа цокольного помещения"
                ),
                "sale_offers": [
                    MockOffer("sale_1", "г Москва, ул Тверская, дом 22 (подвал)", 75.0, 3750000.0, "sale"),
                    MockOffer("sale_2", "г Москва, ул Тверская, дом 18", 85.0, 8500000.0, "sale"),
                    MockOffer("sale_3", "г Москва, ул Тверская, дом 25 (цоколь)", 90.0, 4500000.0, "sale"),
                ],
                "rent_offers": [
                    MockOffer("rent_1", "г Москва, ул Тверская, дом 22 (подвал)", 75.0, 187500.0, "rent"),
                    MockOffer("rent_2", "г Москва, ул Тверская, дом 18", 85.0, 425000.0, "rent"),
                    MockOffer("rent_3", "г Москва, ул Тверская, дом 25 (цоколь)", 90.0, 225000.0, "rent"),
                ],
                "expected_correction": False,
                "expected_description": "Коррекция НЕ должна быть т.к. есть подвальные объявления"
            },
            {
                "name": "Обычный лот + обычные объявления",
                "lot": MockLot(
                    id="regular_lot_1",
                    name="Офисное помещение",
                    address="г Москва, ул Красная Площадь, дом 1",
                    area=120.0,
                    price=12000000.0,
                    description="Продажа офисного помещения на 1 этаже"
                ),
                "sale_offers": [
                    MockOffer("sale_1", "г Москва, ул Красная Площадь, дом 3", 115.0, 11500000.0, "sale"),
                    MockOffer("sale_2", "г Москва, ул Красная Площадь, дом 5", 125.0, 12500000.0, "sale"),
                    MockOffer("sale_3", "г Москва, ул Красная Площадь, дом 7", 110.0, 11000000.0, "sale"),
                ],
                "rent_offers": [
                    MockOffer("rent_1", "г Москва, ул Красная Площадь, дом 3", 115.0, 575000.0, "rent"),
                    MockOffer("rent_2", "г Москва, ул Красная Площадь, дом 5", 125.0, 625000.0, "rent"),
                    MockOffer("rent_3", "г Москва, ул Красная Площадь, дом 7", 110.0, 550000.0, "rent"),
                ],
                "expected_correction": False,
                "expected_description": "Коррекция НЕ должна быть т.к. лот не подвальный"
            },
            {
                "name": "Подвальный лот + смешанные объявления",
                "lot": MockLot(
                    id="basement_lot_3",
                    name="Помещение техэтажа",
                    address="г Москва, ул Мясницкая, дом 30",
                    area=150.0,
                    price=6000000.0,
                    description="Продажа помещения техэтажа (0 этаж)"
                ),
                "sale_offers": [
                    MockOffer("sale_1", "г Москва, ул Мясницкая, дом 32", 140.0, 14000000.0, "sale"),
                    MockOffer("sale_2", "г Москва, ул Мясницкая, дом 28 (подвал)", 155.0, 6200000.0, "sale"),
                    MockOffer("sale_3", "г Москва, ул Мясницкая, дом 35", 145.0, 14500000.0, "sale"),
                ],
                "rent_offers": [
                    MockOffer("rent_1", "г Москва, ул Мясницкая, дом 32", 140.0, 700000.0, "rent"),
                    MockOffer("rent_2", "г Москва, ул Мясницкая, дом 28 (подвал)", 155.0, 310000.0, "rent"),
                    MockOffer("rent_3", "г Москва, ул Мясницкая, дом 35", 145.0, 725000.0, "rent"),
                ],
                "expected_correction": False,
                "expected_description": "Коррекция НЕ должна быть т.к. есть 1 подвальное объявление"
            },
        ]
    
    def check_if_basement_lot(self, lot_description: str) -> bool:
        """Проверяет, является ли лот подвальным/полуподвальным"""
        if not lot_description:
            return False
        
        description_lower = lot_description.lower()
        basement_keywords = [
            'подвал', 'подвальн', 'полуподвал', 'полуподвальн',
            'цокольн', 'цоколь', 'подземн', 'минус', '-1 этаж',
            '0 этаж', 'нулевой этаж', 'техэтаж'
        ]
        
        return any(keyword in description_lower for keyword in basement_keywords)

    def check_if_basement_offer(self, offer_address: str) -> bool:
        """Проверяет, является ли объявление подвальным"""
        if not offer_address:
            return False
        
        address_lower = offer_address.lower()
        basement_keywords = [
            'подвал', 'подвальн', 'полуподвал', 'полуподвальн',
            'цокольн', 'цоколь', 'подземн', 'минус', '-1 этаж',
            '0 этаж', 'нулевой этаж', 'техэтаж'
        ]
        
        return any(keyword in address_lower for keyword in basement_keywords)

    def calculate_lot_metrics_with_basement_logic(self, lot: MockLot, sale_offers: List[MockOffer], rent_offers: List[MockOffer]):
        """Рассчитывает метрики для лота с учетом подвальной логики"""
        
        # Проверяем, является ли лот подвальным
        is_basement_lot_flag = self.check_if_basement_lot(lot.description)
        
        # Инициализация значений по умолчанию
        lot.market_price_per_sqm = 0
        lot.current_price_per_sqm = lot.price / lot.area if lot.area > 0 else 0
        lot.market_value = 0
        lot.capitalization_rub = 0
        lot.capitalization_percent = 0
        lot.monthly_gap = 0
        lot.annual_yield_percent = 0
        lot.annual_income = 0
        lot.average_rent_price_per_sqm = 0
        lot.market_value_method = "unknown"
        
        # 1. Рассчитываем рыночную цену на основе объявлений о продаже
        if sale_offers:
            prices_per_sqm = [offer.price / offer.area for offer in sale_offers]
            
            if prices_per_sqm:
                lot.market_price_per_sqm = statistics.median(prices_per_sqm)
                lot.market_value = lot.market_price_per_sqm * lot.area
                
                # НОВОЕ: Коррекция для подвальных лотов
                if is_basement_lot_flag:
                    # Проверяем, есть ли подвальные объявления среди найденных
                    basement_offers_count = sum(1 for offer in sale_offers if self.check_if_basement_offer(offer.address))
                    
                    if basement_offers_count == 0:
                        # Если нет подвальных объявлений, делим рыночную стоимость на 2
                        lot.market_value = lot.market_value / 2
                        lot.market_price_per_sqm = lot.market_price_per_sqm / 2
                        lot.market_value_method = "sales_basement_corrected"
                        
                        logger.info(f"🏠 ПОДВАЛЬНЫЙ ЛОТ: Рыночная стоимость скорректирована на 50% (нет подвальных объявлений)")
                        logger.info(f"   Скорректированная цена за м²: {lot.market_price_per_sqm:,.0f} ₽/м²")
                        logger.info(f"   Скорректированная рыночная стоимость: {lot.market_value:,.0f} ₽")
                    else:
                        lot.market_value_method = "sales_basement_matched"
                        logger.info(f"🏠 ПОДВАЛЬНЫЙ ЛОТ: Найдено {basement_offers_count} подвальных объявлений, коррекция не требуется")
                else:
                    lot.market_value_method = "sales"
                
                lot.capitalization_rub = lot.market_value - lot.price
                lot.capitalization_percent = (lot.capitalization_rub / lot.price) if lot.price > 0 else 0
        
        # 2. Рассчитываем доходность на основе объявлений об аренде
        if rent_offers:
            rent_prices_per_sqm = [offer.price / offer.area for offer in rent_offers]
            
            if rent_prices_per_sqm:
                map_value = statistics.median(rent_prices_per_sqm)
                
                # НОВОЕ: Коррекция для подвальных лотов (аренда)
                if is_basement_lot_flag:
                    basement_rent_offers_count = sum(1 for offer in rent_offers if self.check_if_basement_offer(offer.address))
                    
                    if basement_rent_offers_count == 0:
                        map_value = map_value / 2
                        logger.info(f"🏠 ПОДВАЛЬНЫЙ ЛОТ: Арендная ставка скорректирована на 50% (нет подвальных объявлений)")
                        logger.info(f"   Скорректированная ставка: {map_value:,.0f} ₽/м²")
                    else:
                        logger.info(f"🏠 ПОДВАЛЬНЫЙ ЛОТ: Найдено {basement_rent_offers_count} подвальных объявлений об аренде")
                
                lot.monthly_gap = map_value * lot.area
                lot.annual_income = lot.monthly_gap * 12
                lot.annual_yield_percent = (lot.annual_income / lot.price) if lot.price > 0 else 0
                lot.average_rent_price_per_sqm = map_value
        
        # 3. Определяем плюсы и статус
        RENTAL_YIELD_THRESHOLD = 0.08  # 8%
        CAPITALIZATION_THRESHOLD = 0.15  # 15%
        
        lot.plus_rental = 1 if lot.annual_yield_percent >= RENTAL_YIELD_THRESHOLD else 0
        lot.plus_sale = 1 if lot.capitalization_percent >= CAPITALIZATION_THRESHOLD else 0
        lot.plus_count = lot.plus_rental + lot.plus_sale
        
        if lot.plus_count == 2:
            lot.status = "excellent"
        elif lot.plus_count == 1:
            lot.status = "good"
        elif lot.capitalization_percent > 0 or lot.annual_yield_percent > 0.05:
            lot.status = "acceptable"
        else:
            lot.status = "poor"

    def run_test_case(self, test_case: Dict[str, Any]) -> Dict[str, Any]:
        """Выполняет один тестовый случай"""
        logger.info(f"\n{'='*60}")
        logger.info(f"🧪 ТЕСТ: {test_case['name']}")
        logger.info(f"{'='*60}")
        
        lot = test_case["lot"]
        sale_offers = test_case["sale_offers"]
        rent_offers = test_case["rent_offers"]
        
        # Показываем исходные данные
        logger.info(f"📋 ЛОТ: {lot.name}")
        logger.info(f"   Адрес: {lot.address}")
        logger.info(f"   Площадь: {lot.area} м²")
        logger.info(f"   Цена: {lot.price:,.0f} ₽")
        logger.info(f"   Описание: {lot.description}")
        
        is_basement = self.check_if_basement_lot(lot.description)
        logger.info(f"   Подвальный лот: {'✅ ДА' if is_basement else '❌ НЕТ'}")
        
        logger.info(f"\n📊 ОБЪЯВЛЕНИЯ О ПРОДАЖЕ ({len(sale_offers)} шт.):")
        for i, offer in enumerate(sale_offers, 1):
            is_basement_offer = self.check_if_basement_offer(offer.address)
            logger.info(f"   {i}. {offer.address} - {offer.area} м² - {offer.price:,.0f} ₽ - {offer.price/offer.area:,.0f} ₽/м² {'🏠' if is_basement_offer else ''}")
        
        logger.info(f"\n📊 ОБЪЯВЛЕНИЯ ОБ АРЕНДЕ ({len(rent_offers)} шт.):")
        for i, offer in enumerate(rent_offers, 1):
            is_basement_offer = self.check_if_basement_offer(offer.address)
            logger.info(f"   {i}. {offer.address} - {offer.area} м² - {offer.price:,.0f} ₽/мес - {offer.price/offer.area:,.0f} ₽/м² {'🏠' if is_basement_offer else ''}")
        
        # Рассчитываем метрики
        self.calculate_lot_metrics_with_basement_logic(lot, sale_offers, rent_offers)
        
        # Показываем результаты
        logger.info(f"\n📈 РЕЗУЛЬТАТЫ РАСЧЕТА:")
        logger.info(f"   Рыночная цена за м²: {lot.market_price_per_sqm:,.0f} ₽/м²")
        logger.info(f"   Рыночная стоимость: {lot.market_value:,.0f} ₽")
        logger.info(f"   Капитализация: {lot.capitalization_rub:,.0f} ₽ ({lot.capitalization_percent*100:.1f}%)")
        logger.info(f"   Месячный ГАП: {lot.monthly_gap:,.0f} ₽/мес")
        logger.info(f"   Годовой доход: {lot.annual_income:,.0f} ₽/год")
        logger.info(f"   Доходность: {lot.annual_yield_percent*100:.1f}%")
        logger.info(f"   Средняя арендная ставка: {lot.average_rent_price_per_sqm:,.0f} ₽/м²")
        logger.info(f"   Метод оценки: {lot.market_value_method}")
        logger.info(f"   Плюсы: {lot.plus_count}/2 (аренда:{lot.plus_rental}, продажа:{lot.plus_sale})")
        logger.info(f"   Статус: {lot.status}")
        
        # Проверяем ожидания
        correction_happened = lot.market_value_method == "sales_basement_corrected"
        expected_correction = test_case["expected_correction"]
        
        result = {
            "name": test_case["name"],
            "passed": correction_happened == expected_correction,
            "expected_correction": expected_correction,
            "actual_correction": correction_happened,
            "lot_metrics": {
                "market_price_per_sqm": lot.market_price_per_sqm,
                "market_value": lot.market_value,
                "capitalization_percent": lot.capitalization_percent,
                "annual_yield_percent": lot.annual_yield_percent,
                "method": lot.market_value_method,
                "status": lot.status
            }
        }
        
        if result["passed"]:
            logger.info(f"✅ ТЕСТ ПРОЙДЕН: {test_case['expected_description']}")
        else:
            logger.error(f"❌ ТЕСТ ПРОВАЛЕН:")
            logger.error(f"   Ожидалось: коррекция = {expected_correction}")
            logger.error(f"   Получено: коррекция = {correction_happened}")
            logger.error(f"   Описание: {test_case['expected_description']}")
        
        return result

    def run_all_tests(self):
        """Выполняет все тесты"""
        logger.info("🚀 ЗАПУСК ТЕСТОВ ЛОГИКИ ПОДВАЛЬНЫХ ПОМЕЩЕНИЙ")
        logger.info("=" * 80)
        
        results = []
        
        for test_case in self.test_cases:
            result = self.run_test_case(test_case)
            results.append(result)
        
        # Итоговая статистика
        passed_count = sum(1 for r in results if r["passed"])
        total_count = len(results)
        
        logger.info(f"\n{'='*80}")
        logger.info(f"📊 ИТОГОВАЯ СТАТИСТИКА")
        logger.info(f"{'='*80}")
        logger.info(f"✅ Пройдено тестов: {passed_count}/{total_count}")
        logger.info(f"❌ Провалено тестов: {total_count - passed_count}/{total_count}")
        logger.info(f"📈 Процент успеха: {passed_count/total_count*100:.1f}%")
        
        if passed_count == total_count:
            logger.info("🎉 ВСЕ ТЕСТЫ ПРОЙДЕНЫ УСПЕШНО!")
        else:
            logger.error("⚠️ ЕСТЬ НЕУСПЕШНЫЕ ТЕСТЫ")
            
            for result in results:
                if not result["passed"]:
                    logger.error(f"   ❌ {result['name']}")
        
        return results

def main():
    """Основная функция"""
    tester = BasementLogicTester()
    results = tester.run_all_tests()
    
    return results

if __name__ == "__main__":
    main()