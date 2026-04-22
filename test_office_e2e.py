"""
E2E тест анализа офисов
"""
import asyncio
from core.market_analyzer import MarketAnalyzer, Segment, DealType, MarketAnalysisInput
from core.geocoder import geocode_address


async def test_office_analysis():
    print('=' * 60)
    print('ТЕСТ: Анализ рынка офисов в Москве')
    print('=' * 60)
    
    # Сначала геокодируем адрес
    address = 'Москва, Тверская улица'
    print(f'Геокодирование: {address}')
    
    geo_result = await geocode_address(address)
    if not geo_result.success:
        print(f'ОШИБКА геокодирования: {geo_result.error}')
        return None
    
    print(f'  Нормализованный адрес: {geo_result.normalized_address}')
    print(f'  Координаты: {geo_result.latitude}, {geo_result.longitude}')
    print(f'  Район: {geo_result.district}')
    
    analyzer = MarketAnalyzer()
    
    input_data = MarketAnalysisInput(
        address=address,
        normalized_address=geo_result.normalized_address,
        latitude=geo_result.latitude,
        longitude=geo_result.longitude,
        segment=Segment.OFFICE,
        area=150.0,
        deal_type=DealType.SALE,
        district=geo_result.district or ''
    )
    
    print(f'\nЗапуск анализа...')
    result = await analyzer.analyze(input_data)
    
    print(f'Успех: {result.success}')
    print(f'Сегмент: {result.segment}')
    print(f'Тип сделки: {result.deal_type}')
    print(f'Найдено аналогов: {result.analogs_count}')
    
    if result.success:
        print(f'Медианная цена за м²: {result.median_price_per_sqm:,.0f} ₽')
        print(f'Диапазон цен: {result.min_price_per_sqm:,.0f} - {result.max_price_per_sqm:,.0f} ₽')
        
        if result.analogs:
            print(f'\nПримеры аналогов:')
            for i, a in enumerate(result.analogs[:5], 1):
                # a это объект Offer, не словарь
                addr = getattr(a, 'address', 'N/A')
                price = getattr(a, 'price_per_sqm', 0)
                area = getattr(a, 'area', 0)
                print(f'  {i}. {addr[:50]} - {price:,.0f} ₽/м², {area:.0f} м²')
    else:
        print(f'ОШИБКА: {result.error_message}')
    
    return result


async def test_office_evaluation():
    from core.lot_evaluator import evaluate_lot, LotEvaluationInput, KPIThresholds, Segment, DealType
    
    print('\n' + '=' * 60)
    print('ТЕСТ: Оценка лота офиса')
    print('=' * 60)
    
    # Сначала геокодируем адрес
    address = 'Москва, Тверская улица, дом 10'
    print(f'Геокодирование: {address}')
    
    geo_result = await geocode_address(address)
    if not geo_result.success:
        print(f'ОШИБКА геокодирования: {geo_result.error}')
        return None
    
    print(f'  Нормализованный адрес: {geo_result.normalized_address}')
    print(f'  Координаты: {geo_result.latitude}, {geo_result.longitude}')
    
    eval_input = LotEvaluationInput(
        address=address,
        normalized_address=geo_result.normalized_address,
        latitude=geo_result.latitude,
        longitude=geo_result.longitude,
        segment=Segment.OFFICE,
        area=150.0,
        price=30000000,  # 30 млн руб
        deal_type=DealType.SALE,
        district=geo_result.district or '',
        kpi_thresholds=KPIThresholds()  # KPI передаём через input
    )
    
    print(f'\nЗапуск оценки...')
    result = await evaluate_lot(eval_input)
    
    print(f'Успех: {result.success}')
    print(f'Вердикт: {result.verdict}')
    print(f'Цена лота: {result.price:,.0f} ₽')
    print(f'Цена за м²: {result.price_per_sqm:,.0f} ₽')
    print(f'Рыночная цена за м²: {result.market_price_per_sqm:,.0f} ₽')
    print(f'Отклонение от рынка: {result.market_deviation_percent:.1f}%')
    print(f'Доходность: {result.annual_yield_percent:.1f}%')
    print(f'Капитализация: {result.capitalization_percent:.1f}%')
    print(f'\nОбъяснение: {result.explanation}')
    
    return result


if __name__ == '__main__':
    asyncio.run(test_office_analysis())
    asyncio.run(test_office_evaluation())
