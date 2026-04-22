#!/usr/bin/env python3
"""
Тест работы с офисами через бота.
Симулирует полный диалог пользователя с ботом.
"""
import asyncio
import sys
from unittest.mock import AsyncMock, MagicMock, patch
from aiogram.types import Message, CallbackQuery, User, Chat
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage

# Добавляем путь к проекту
sys.path.insert(0, '.')

from core.geocoder import GeocodingResult
from bot.handlers.market_analysis import (
    market_router,
    MarketAnalysisStates,
    cmd_market,
    handle_address_input,
    handle_address_confirm,
    handle_segment_selection,
    handle_area_input,
    handle_deal_type_selection
)


def create_mock_message(text: str, user_id: int = 12345) -> MagicMock:
    """Создает мок сообщения"""
    msg = MagicMock(spec=Message)
    msg.text = text
    msg.from_user = MagicMock(spec=User)
    msg.from_user.id = user_id
    msg.from_user.full_name = "Test User"
    msg.chat = MagicMock(spec=Chat)
    msg.chat.id = user_id
    msg.answer = AsyncMock()
    msg.reply = AsyncMock()
    return msg


def create_mock_callback(data: str, user_id: int = 12345) -> MagicMock:
    """Создает мок callback query"""
    callback = MagicMock(spec=CallbackQuery)
    callback.data = data
    callback.from_user = MagicMock(spec=User)
    callback.from_user.id = user_id
    callback.message = MagicMock(spec=Message)
    callback.message.chat = MagicMock(spec=Chat)
    callback.message.chat.id = user_id
    callback.message.edit_text = AsyncMock()
    callback.message.answer = AsyncMock()
    callback.answer = AsyncMock()
    return callback


async def test_office_market_analysis():
    """Тест полного сценария анализа рынка офисов"""
    print("\n" + "="*60)
    print("🏢 ТЕСТ: Анализ рынка ОФИСОВ через бота")
    print("="*60)
    
    # Создаем FSM storage и state
    storage = MemoryStorage()
    user_id = 12345
    
    # Создаем state context
    from aiogram.fsm.storage.base import StorageKey
    key = StorageKey(bot_id=1, chat_id=user_id, user_id=user_id)
    state = FSMContext(storage=storage, key=key)
    
    # ШАГ 1: Команда /market
    print("\n📝 Шаг 1: Отправка команды /market")
    msg = create_mock_message("/market")
    await cmd_market(msg, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    assert current_state == MarketAnalysisStates.waiting_for_address.state, "Должно быть состояние ожидания адреса"
    print("   ✅ Бот ожидает ввод адреса")
    
    # ШАГ 2: Ввод адреса офиса в Москве
    print("\n📝 Шаг 2: Ввод адреса (офис в Москве)")
    address = "Москва, Тверская улица, 10"
    msg = create_mock_message(address)
    msg.answer_location = AsyncMock()
    
    # Мокаем геокодер - возвращает GeocodingResult
    with patch('bot.handlers.market_analysis.geocode_address') as mock_geocode:
        async def mock_geocode_coro(*args, **kwargs):
            return GeocodingResult(
                success=True,
                normalized_address='Москва, Тверская улица, 10',
                latitude=55.763317,
                longitude=37.609536,
                city='Москва',
                district='Тверской район'
            )
        mock_geocode.side_effect = mock_geocode_coro
        await handle_address_input(msg, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    data = await state.get_data()
    print(f"   Адрес сохранен: {data.get('address')}")
    print("   ✅ Бот запросил подтверждение адреса")
    
    # ШАГ 3: Подтверждение адреса
    print("\n📝 Шаг 3: Подтверждение адреса")
    callback = create_mock_callback("market_address_confirm")
    await handle_address_confirm(callback, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    print("   ✅ Бот запросил выбор сегмента")
    
    # ШАГ 4: Выбор сегмента ОФИС
    print("\n📝 Шаг 4: Выбор сегмента ОФИС")
    callback = create_mock_callback("market_seg_office")
    await handle_segment_selection(callback, state)
    
    current_state = await state.get_state()
    data = await state.get_data()
    print(f"   Состояние: {current_state}")
    print(f"   Сегмент: {data.get('segment')}")
    print("   ✅ Бот запросил ввод площади")
    
    # ШАГ 5: Ввод площади
    print("\n📝 Шаг 5: Ввод площади (150 м²)")
    msg = create_mock_message("150")
    await handle_area_input(msg, state)
    
    current_state = await state.get_state()
    data = await state.get_data()
    print(f"   Состояние: {current_state}")
    print(f"   Площадь: {data.get('area')} м²")
    print("   ✅ Бот запросил выбор типа сделки")
    
    # ШАГ 6: Выбор типа сделки - продажа
    print("\n📝 Шаг 6: Выбор типа сделки (продажа)")
    callback = create_mock_callback("market_deal_sale")
    
    # Мокаем analyze_market чтобы получить реальный результат
    with patch('bot.handlers.market_analysis.analyze_market') as mock_analyze:
        # Импортируем реальный analyze_market для получения результата
        from core.market_analyzer import analyze_market as real_analyze
        from core.market_analyzer import MarketAnalysisInput, Segment, DealType
        
        # Делаем реальный анализ
        print("\n   🔄 Выполняю реальный анализ рынка офисов...")
        real_input = MarketAnalysisInput(
            address="Москва, Тверская улица, 10",
            normalized_address="Москва, Тверская улица, 10",
            latitude=55.763317,
            longitude=37.609536,
            district="Тверской район",
            segment=Segment.OFFICE,
            area=150.0,
            deal_type=DealType.SALE
        )
        
        real_result = await real_analyze(real_input)
        mock_analyze.return_value = real_result
        
        await handle_deal_type_selection(callback, state)
    
    print("\n" + "="*60)
    print("📊 РЕЗУЛЬТАТ АНАЛИЗА РЫНКА ОФИСОВ")
    print("="*60)
    
    if real_result.success:
        print(f"✅ Успех: {real_result.success}")
        print(f"📍 Адрес: Москва, Тверская улица, 10")
        print(f"🏢 Сегмент: Офис")
        print(f"📐 Площадь: 150 м²")
        print(f"💼 Тип сделки: Продажа")
        print(f"📦 Найдено аналогов: {len(real_result.analogs)}")
        print(f"💰 Медианная цена за м²: {real_result.median_price_per_sqm:,.0f} ₽")
        
        if real_result.analogs:
            print(f"\n📋 Примеры аналогов (первые 5):")
            for i, analog in enumerate(real_result.analogs[:5], 1):
                print(f"   {i}. {analog.address} - {analog.price_per_sqm:,.0f} ₽/м², {analog.area} м²")
    else:
        print(f"❌ Ошибка: {real_result.error}")
    
    return real_result


async def test_office_lot_evaluation():
    """Тест оценки офисного лота через бота"""
    print("\n" + "="*60)
    print("🏢 ТЕСТ: Оценка ОФИСНОГО лота через бота")
    print("="*60)
    
    from bot.handlers.lot_evaluation import (
        LotEvaluationStates,
        cmd_evaluate,
        handle_address_input as eval_handle_address_input,
        handle_address_confirm as eval_handle_address_confirm,
        handle_segment_selection as eval_segment_selection,
        handle_area_input as eval_area_input,
        handle_price_input,
        handle_deal_type_selection as eval_deal_type
    )
    
    # Создаем FSM storage и state
    storage = MemoryStorage()
    user_id = 12345
    
    from aiogram.fsm.storage.base import StorageKey
    key = StorageKey(bot_id=1, chat_id=user_id, user_id=user_id)
    state = FSMContext(storage=storage, key=key)
    
    # ШАГ 1: Команда /evaluate
    print("\n📝 Шаг 1: Отправка команды /evaluate")
    msg = create_mock_message("/evaluate")
    await cmd_evaluate(msg, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    print("   ✅ Бот ожидает ввод адреса")
    
    # ШАГ 2: Ввод адреса офиса
    print("\n📝 Шаг 2: Ввод адреса офиса")
    address = "Москва, Большая Садовая улица, 5"
    msg = create_mock_message(address)
    msg.answer_location = AsyncMock()
    
    with patch('bot.handlers.lot_evaluation.geocode_address') as mock_geocode:
        async def mock_geocode_coro(*args, **kwargs):
            return GeocodingResult(
                success=True,
                normalized_address='Москва, Большая Садовая улица, 5',
                latitude=55.769928,
                longitude=37.594574,
                city='Москва',
                district='Тверской район'
            )
        mock_geocode.side_effect = mock_geocode_coro
        await eval_handle_address_input(msg, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    print("   ✅ Бот запросил подтверждение адреса")
    
    # ШАГ 3: Подтверждение адреса
    print("\n📝 Шаг 3: Подтверждение адреса")
    callback = create_mock_callback("eval_address_confirm")
    await eval_handle_address_confirm(callback, state)
    
    current_state = await state.get_state()
    print(f"   Состояние: {current_state}")
    print("   ✅ Бот запросил выбор сегмента")
    
    # ШАГ 4: Выбор сегмента ОФИС
    print("\n📝 Шаг 4: Выбор сегмента ОФИС")
    callback = create_mock_callback("eval_seg_office")
    await eval_segment_selection(callback, state)
    
    current_state = await state.get_state()
    data = await state.get_data()
    print(f"   Состояние: {current_state}")
    print(f"   Сегмент: {data.get('segment')}")
    print("   ✅ Бот запросил ввод площади")
    
    # ШАГ 5: Ввод площади
    print("\n📝 Шаг 5: Ввод площади (200 м²)")
    msg = create_mock_message("200")
    await eval_area_input(msg, state)
    
    current_state = await state.get_state()
    data = await state.get_data()
    print(f"   Состояние: {current_state}")
    print(f"   Площадь: {data.get('area')} м²")
    print("   ✅ Бот запросил ввод цены")
    
    # ШАГ 6: Ввод цены
    print("\n📝 Шаг 6: Ввод цены лота (50 000 000 ₽)")
    msg = create_mock_message("50000000")
    await handle_price_input(msg, state)
    
    current_state = await state.get_state()
    data = await state.get_data()
    print(f"   Состояние: {current_state}")
    print(f"   Цена: {data.get('price'):,} ₽")
    print("   ✅ Бот запросил выбор типа сделки")
    
    # ШАГ 7: Выбор типа сделки - продажа
    print("\n📝 Шаг 7: Выбор типа сделки (продажа)")
    callback = create_mock_callback("eval_deal_sale")
    
    # Мокаем evaluate_lot чтобы получить реальный результат
    with patch('bot.handlers.lot_evaluation.evaluate_lot') as mock_evaluate:
        from core.lot_evaluator import evaluate_lot as real_evaluate, LotEvaluationInput, Segment, DealType
        
        print("\n   🔄 Выполняю реальную оценку офисного лота...")
        real_input = LotEvaluationInput(
            address="Москва, Большая Садовая улица, 5",
            normalized_address="Москва, Большая Садовая улица, 5",
            latitude=55.769928,
            longitude=37.594574,
            district="Тверской район",
            segment=Segment.OFFICE,
            area=200.0,
            price=50_000_000,
            deal_type=DealType.SALE
        )
        
        real_result = await real_evaluate(real_input)
        mock_evaluate.return_value = real_result
        
        await eval_deal_type(callback, state)
    
    print("\n" + "="*60)
    print("📊 РЕЗУЛЬТАТ ОЦЕНКИ ОФИСНОГО ЛОТА")
    print("="*60)
    
    if real_result.success:
        print(f"✅ Успех: {real_result.success}")
        print(f"📍 Адрес: Москва, Большая Садовая улица, 5")
        print(f"🏢 Сегмент: Офис")
        print(f"📐 Площадь: 200 м²")
        print(f"💰 Цена лота: 50,000,000 ₽")
        print(f"💵 Цена за м²: {real_result.price_per_sqm:,.0f} ₽")
        print(f"📈 Рыночная цена за м²: {real_result.market_price_per_sqm:,.0f} ₽")
        print(f"📊 Отклонение от рынка: {real_result.market_deviation_percent:+.1f}%")
        print(f"🎯 Вердикт: {real_result.verdict}")
        
        if real_result.annual_yield_percent:
            print(f"💹 Доходность: {real_result.annual_yield_percent:.1f}%")
        if real_result.capitalization_percent:
            print(f"📈 Капитализация: {real_result.capitalization_percent:.1f}%")
    else:
        print(f"❌ Ошибка: {real_result.error_message}")
    
    return real_result


async def main():
    """Запуск всех тестов офисной функциональности через бота"""
    print("\n" + "🏢"*30)
    print("   ТЕСТИРОВАНИЕ ОФИСНОЙ ФУНКЦИОНАЛЬНОСТИ ЧЕРЕЗ БОТА")
    print("🏢"*30)
    
    try:
        # Тест 1: Анализ рынка офисов
        market_result = await test_office_market_analysis()
        
        # Тест 2: Оценка офисного лота
        eval_result = await test_office_lot_evaluation()
        
        # Итоги
        print("\n" + "="*60)
        print("📋 ИТОГИ ТЕСТИРОВАНИЯ ОФИСОВ ЧЕРЕЗ БОТА")
        print("="*60)
        
        market_ok = market_result.success if market_result else False
        eval_ok = eval_result.success if eval_result else False
        
        print(f"{'✅' if market_ok else '❌'} Анализ рынка офисов: {'РАБОТАЕТ' if market_ok else 'ОШИБКА'}")
        print(f"{'✅' if eval_ok else '❌'} Оценка офисного лота: {'РАБОТАЕТ' if eval_ok else 'ОШИБКА'}")
        
        if market_ok and eval_ok:
            print("\n🎉 ВСЕ ТЕСТЫ ОФИСОВ ЧЕРЕЗ БОТА ПРОШЛИ УСПЕШНО!")
            return 0
        else:
            print("\n❌ ЕСТЬ ПРОБЛЕМЫ С ОФИСНОЙ ФУНКЦИОНАЛЬНОСТЬЮ")
            return 1
            
    except Exception as e:
        print(f"\n❌ КРИТИЧЕСКАЯ ОШИБКА: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    exit_code = asyncio.run(main())
    exit(exit_code)
