#!/usr/bin/env python3
"""
Проверочный скрипт: Анализ рынка (Сценарий 1)

Проверяет работу модуля market_analyzer без необходимости запуска бота.
Использует mock-данные для аналогов.

Использование:
    python scripts/check_market_analysis.py
    python scripts/check_market_analysis.py --address "Москва, Тверская 1" --segment office --area 500
"""

import asyncio
import argparse
import sys
import os

# Добавляем корень проекта в path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


async def check_market_analysis(address: str, segment: str, area: float, deal_type: str):
    """Проверка анализа рынка с mock-данными"""
    
    print("=" * 60)
    print("🔍 ПРОВЕРКА АНАЛИЗА РЫНКА (СЦЕНАРИЙ 1)")
    print("=" * 60)
    print()
    
    # 1. Проверка импортов
    print("1️⃣ Проверка импортов...")
    try:
        from core.market_analyzer import (
            MarketAnalyzer, MarketAnalysisInput, MarketAnalysisResult,
            Segment, DealType, analyze_market
        )
        from core.geocoder import geocode_address
        print("   ✅ Импорты успешны")
    except ImportError as e:
        print(f"   ❌ Ошибка импорта: {e}")
        return False
    
    # 2. Проверка Segment enum
    print("\n2️⃣ Проверка Segment enum...")
    try:
        seg = Segment.from_string(segment)
        print(f"   ✅ Сегмент распознан: {seg.value}")
    except Exception as e:
        print(f"   ❌ Ошибка парсинга сегмента: {e}")
        return False
    
    # 3. Проверка DealType enum
    print("\n3️⃣ Проверка DealType enum...")
    try:
        dt = DealType.from_string(deal_type)
        print(f"   ✅ Тип сделки распознан: {dt.value}")
    except Exception as e:
        print(f"   ❌ Ошибка парсинга типа сделки: {e}")
        return False
    
    # 4. Проверка геокодирования (опционально)
    print("\n4️⃣ Проверка геокодирования...")
    try:
        geo_result = await geocode_address(address)
        if geo_result.success:
            print(f"   ✅ Адрес найден: {geo_result.normalized_address}")
            print(f"   📍 Координаты: {geo_result.latitude:.4f}, {geo_result.longitude:.4f}")
            lat, lon = geo_result.latitude, geo_result.longitude
            normalized = geo_result.normalized_address
        else:
            print(f"   ⚠️ Геокодирование не удалось: {geo_result.error_message}")
            print("   📍 Используем тестовые координаты")
            lat, lon = 55.76, 37.61
            normalized = address
    except Exception as e:
        print(f"   ⚠️ Ошибка геокодирования: {e}")
        lat, lon = 55.76, 37.61
        normalized = address
    
    # 5. Создание входных данных
    print("\n5️⃣ Создание входных данных...")
    try:
        input_data = MarketAnalysisInput(
            address=address,
            normalized_address=normalized,
            latitude=lat,
            longitude=lon,
            segment=seg,
            area=area,
            deal_type=dt
        )
        print(f"   ✅ Входные данные созданы:")
        print(f"      📍 Адрес: {input_data.normalized_address}")
        print(f"      📦 Сегмент: {input_data.segment.value}")
        print(f"      📐 Площадь: {input_data.area} м²")
        print(f"      🏷️ Тип: {input_data.deal_type.value}")
    except Exception as e:
        print(f"   ❌ Ошибка создания входных данных: {e}")
        return False
    
    # 6. Создание анализатора
    print("\n6️⃣ Создание MarketAnalyzer...")
    try:
        analyzer = MarketAnalyzer()
        print(f"   ✅ Анализатор создан")
        print(f"      🔍 Радиус поиска: {analyzer.default_radius_km} км")
    except Exception as e:
        print(f"   ❌ Ошибка создания анализатора: {e}")
        return False
    
    # 7. Проверка анализа (с mock аналогами)
    print("\n7️⃣ Проверка метода анализа...")
    try:
        from unittest.mock import patch, MagicMock
        
        # Создаём mock-аналоги
        mock_analogs = [
            MagicMock(area=100.0, price=2500000.0, type='rent'),  # 25k/м² годовая
            MagicMock(area=200.0, price=4000000.0, type='rent'),  # 20k/м² годовая  
            MagicMock(area=150.0, price=3750000.0, type='rent'),  # 25k/м² годовая
            MagicMock(area=300.0, price=7500000.0, type='rent'),  # 25k/м² годовая
            MagicMock(area=250.0, price=5000000.0, type='rent'),  # 20k/м² годовая
        ]
        
        with patch.object(analyzer, '_find_analogs', return_value=mock_analogs):
            result = await analyzer.analyze(input_data)
        
        if result.success:
            print(f"   ✅ Анализ выполнен успешно")
            print()
            print("=" * 60)
            print("📊 РЕЗУЛЬТАТ АНАЛИЗА")
            print("=" * 60)
            print(f"📍 Адрес: {result.address}")
            print(f"📦 Сегмент: {result.segment}")
            print(f"📐 Площадь: {result.area} м²")
            print(f"🏷️ Тип: {result.deal_type}")
            print()
            print(f"💰 Медианная цена: {result.median_price_per_sqm:,.0f} ₽/м²")
            print(f"📉 Минимум: {result.min_price_per_sqm:,.0f} ₽/м²")
            print(f"📈 Максимум: {result.max_price_per_sqm:,.0f} ₽/м²")
            print(f"📊 Средняя: {result.avg_price_per_sqm:,.0f} ₽/м²")
            print()
            print(f"🎯 Оценочная стоимость: {result.estimated_value:,.0f} ₽")
            if result.gap_yearly > 0:
                print(f"📊 GAP (годовой): {result.gap_yearly:,.0f} ₽")
                print(f"📊 GAP (месячный): {result.gap_monthly:,.0f} ₽")
            print()
            print(f"📈 Найдено аналогов: {result.analogs_count}")
            print(f"💬 Комментарий: {result.market_comment}")
        else:
            print(f"   ❌ Анализ не удался: {result.error_message}")
            return False
            
    except Exception as e:
        print(f"   ❌ Ошибка анализа: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    # 8. Проверка to_dict
    print("\n8️⃣ Проверка to_dict()...")
    try:
        d = result.to_dict()
        assert 'success' in d
        assert 'median_price_per_sqm' in d
        assert 'analogs_count' in d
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
    parser = argparse.ArgumentParser(description='Проверка анализа рынка (Сценарий 1)')
    parser.add_argument('--address', default='Москва, Тверская 1', help='Адрес для анализа')
    parser.add_argument('--segment', default='office', help='Сегмент: office, retail, warehouse, land')
    parser.add_argument('--area', type=float, default=500.0, help='Площадь в м²')
    parser.add_argument('--deal-type', default='rent', help='Тип сделки: rent, sale')
    
    args = parser.parse_args()
    
    success = asyncio.run(check_market_analysis(
        address=args.address,
        segment=args.segment,
        area=args.area,
        deal_type=args.deal_type
    ))
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
