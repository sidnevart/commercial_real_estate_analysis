#!/usr/bin/env python3
"""
Проверочный скрипт: Оценка лота (Сценарий 2)

Проверяет работу модуля lot_evaluator с различными комбинациями KPI.
Показывает вердикт и детали расчёта.

Использование:
    python scripts/check_lot_evaluation.py
    python scripts/check_lot_evaluation.py --price 50000000 --area 500 --segment office
    python scripts/check_lot_evaluation.py --profitable  # Выгодный лот
    python scripts/check_lot_evaluation.py --not-profitable  # Невыгодный лот
"""

import asyncio
import argparse
import sys
import os

# Добавляем корень проекта в path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


async def check_lot_evaluation(
    address: str,
    segment: str,
    area: float,
    price: float,
    min_yield: float,
    max_payback: float,
    scenario: str = None
):
    """Проверка оценки лота"""
    
    print("=" * 60)
    print("🎯 ПРОВЕРКА ОЦЕНКИ ЛОТА (СЦЕНАРИЙ 2)")
    print("=" * 60)
    print()
    
    # Сценарии для демонстрации
    if scenario == 'profitable':
        price = 30000000.0  # Низкая цена
        area = 500.0
        print("📋 Сценарий: ВЫГОДНЫЙ ЛОТ")
    elif scenario == 'not-profitable':
        price = 100000000.0  # Высокая цена
        area = 100.0
        print("📋 Сценарий: НЕВЫГОДНЫЙ ЛОТ")
    
    # 1. Проверка импортов
    print("\n1️⃣ Проверка импортов...")
    try:
        from core.lot_evaluator import (
            LotEvaluator, LotEvaluationInput, LotEvaluationResult,
            KPIThresholds, Verdict, evaluate_lot
        )
        from core.market_analyzer import Segment, DealType
        from core.geocoder import geocode_address
        print("   ✅ Импорты успешны")
    except ImportError as e:
        print(f"   ❌ Ошибка импорта: {e}")
        return False
    
    # 2. Проверка KPIThresholds
    print("\n2️⃣ Проверка KPIThresholds...")
    try:
        kpi = KPIThresholds(
            min_yield_percent=min_yield,
            max_payback_years=max_payback,
            max_market_deviation_percent=0.0,
            min_capitalization_percent=10.0
        )
        print(f"   ✅ KPI настроены:")
        print(f"      📈 Мин. доходность: {kpi.min_yield_percent}%")
        print(f"      ⏱️ Макс. окупаемость: {kpi.max_payback_years} лет")
        print(f"      📊 Макс. отклонение: {kpi.max_market_deviation_percent}%")
        print(f"      💰 Мин. капитализация: {kpi.min_capitalization_percent}%")
    except Exception as e:
        print(f"   ❌ Ошибка создания KPI: {e}")
        return False
    
    # 3. Проверка геокодирования
    print("\n3️⃣ Проверка геокодирования...")
    try:
        geo_result = await geocode_address(address)
        if geo_result.success:
            print(f"   ✅ Адрес найден: {geo_result.normalized_address}")
            lat, lon = geo_result.latitude, geo_result.longitude
            normalized = geo_result.normalized_address
        else:
            print(f"   ⚠️ Используем тестовые координаты")
            lat, lon = 55.76, 37.61
            normalized = address
    except Exception as e:
        lat, lon = 55.76, 37.61
        normalized = address
    
    # 4. Создание входных данных
    print("\n4️⃣ Создание входных данных...")
    try:
        seg = Segment.from_string(segment)
        
        input_data = LotEvaluationInput(
            address=address,
            normalized_address=normalized,
            latitude=lat,
            longitude=lon,
            segment=seg,
            area=area,
            price=price,
            deal_type=DealType.SALE,
            kpi_thresholds=kpi
        )
        print(f"   ✅ Входные данные:")
        print(f"      📍 Адрес: {input_data.normalized_address}")
        print(f"      📐 Площадь: {input_data.area} м²")
        print(f"      💰 Цена: {input_data.price:,.0f} ₽")
        print(f"      💵 Цена/м²: {input_data.price_per_sqm:,.0f} ₽/м²")
    except Exception as e:
        print(f"   ❌ Ошибка создания входных данных: {e}")
        return False
    
    # 5. Создание оценщика
    print("\n5️⃣ Создание LotEvaluator...")
    try:
        evaluator = LotEvaluator()
        print(f"   ✅ Оценщик создан")
    except Exception as e:
        print(f"   ❌ Ошибка создания оценщика: {e}")
        return False
    
    # 6. Проверка оценки с mock-данными
    print("\n6️⃣ Выполнение оценки...")
    try:
        from unittest.mock import patch, AsyncMock
        from core.market_analyzer import MarketAnalysisResult
        
        # Mock рыночных данных
        mock_market = MarketAnalysisResult(
            success=True,
            median_price_per_sqm=100000.0,  # 100k/м²
            min_price_per_sqm=80000.0,
            max_price_per_sqm=120000.0,
            analogs_count=10,
            analogs=[],
            gap_yearly=input_data.area * 20000  # ~20k годовой доход на м²
        )
        
        with patch.object(evaluator.market_analyzer, 'analyze', new_callable=AsyncMock) as mock:
            mock.return_value = mock_market
            result = await evaluator.evaluate(input_data)
        
        if result.success:
            print(f"   ✅ Оценка выполнена")
            print()
            print("=" * 60)
            print("📋 РЕЗУЛЬТАТ ОЦЕНКИ")
            print("=" * 60)
            print(f"📍 Адрес: {result.address}")
            print(f"📐 Площадь: {result.area} м²")
            print(f"💰 Цена лота: {result.price:,.0f} ₽")
            print(f"💵 Цена/м²: {result.price_per_sqm:,.0f} ₽/м²")
            print()
            print("📊 Рыночные показатели:")
            print(f"   💹 Рыночная цена/м²: {result.market_price_per_sqm:,.0f} ₽/м²")
            print(f"   📊 Отклонение от рынка: {result.market_deviation_percent:+.1f}%")
            print()
            print("📈 Инвестиционные показатели:")
            print(f"   💰 Доходность: {result.annual_yield_percent:.1f}%")
            print(f"   ⏱️ Окупаемость: {result.payback_years:.1f} лет")
            print(f"   📈 Капитализация: {result.capitalization_percent:.1f}%")
            print()
            
            print("📋 Проверка KPI:")
            for check in result.kpi_checks:
                print(f"   {check['icon']} {check['name']}: {check['description']}")
            
            print()
            verdict_icons = {
                Verdict.PROFITABLE: "✅",
                Verdict.NOT_PROFITABLE: "❌",
                Verdict.NEEDS_REVIEW: "⚠️"
            }
            print(f"🎯 ВЕРДИКТ: {verdict_icons.get(result.verdict, '❓')} {result.verdict.value}")
            
            if result.cutoff_price > 0:
                print(f"💡 Цена отсечки: {result.cutoff_price:,.0f} ₽")
            
            if result.explanation:
                print(f"\n📝 Объяснение:\n{result.explanation}")
        else:
            print(f"   ❌ Оценка не удалась: {result.error_message}")
            return False
            
    except Exception as e:
        print(f"   ❌ Ошибка оценки: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    # 7. Проверка to_dict
    print("\n7️⃣ Проверка to_dict()...")
    try:
        d = result.to_dict()
        assert 'success' in d
        assert 'verdict' in d
        assert 'annual_yield_percent' in d
        print(f"   ✅ to_dict() возвращает {len(d)} полей")
    except Exception as e:
        print(f"   ❌ Ошибка to_dict: {e}")
        return False
    
    print()
    print("=" * 60)
    print("✅ ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ")
    print("=" * 60)
    return True


def main():
    parser = argparse.ArgumentParser(description='Проверка оценки лота (Сценарий 2)')
    parser.add_argument('--address', default='Москва, Тверская 1', help='Адрес лота')
    parser.add_argument('--segment', default='office', help='Сегмент: office, retail, warehouse')
    parser.add_argument('--area', type=float, default=500.0, help='Площадь в м²')
    parser.add_argument('--price', type=float, default=50000000.0, help='Цена лота в рублях')
    parser.add_argument('--min-yield', type=float, default=10.0, help='Мин. доходность (%%)')
    parser.add_argument('--max-payback', type=float, default=15.0, help='Макс. окупаемость (лет)')
    parser.add_argument('--profitable', action='store_true', help='Сценарий выгодного лота')
    parser.add_argument('--not-profitable', action='store_true', help='Сценарий невыгодного лота')
    
    args = parser.parse_args()
    
    scenario = None
    if args.profitable:
        scenario = 'profitable'
    elif args.not_profitable:
        scenario = 'not-profitable'
    
    success = asyncio.run(check_lot_evaluation(
        address=args.address,
        segment=args.segment,
        area=args.area,
        price=args.price,
        min_yield=args.min_yield,
        max_payback=args.max_payback,
        scenario=scenario
    ))
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
