#!/usr/bin/env python3
"""
E2E тест: отправка уведомления об офисе через реального бота

Этот скрипт:
1. Выполняет реальный анализ офиса
2. Отправляет результат в Telegram группу через бота
3. Проверяет успешность отправки

Не требует Telegram API credentials - использует токен бота напрямую.
"""
import asyncio
import sys
sys.path.insert(0, '.')

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from core.config import CONFIG
from core.market_analyzer import MarketAnalysisInput, Segment, DealType, analyze_market
from core.lot_evaluator import LotEvaluationInput, evaluate_lot
from bot.message_formatter import MessageFormatter


async def send_office_analysis_notification():
    """Отправить уведомление с анализом рынка офисов"""
    print("\n" + "="*60)
    print("🏢 E2E: Отправка уведомления об анализе офиса")
    print("="*60)
    
    # Получаем токен и chat_id
    bot_token = CONFIG.get('telegram_bot_token')
    
    # Используем admin_user_id для отправки в личный чат
    admin_ids = CONFIG.get('admin_user_ids', [])
    chat_id = admin_ids[0] if admin_ids else CONFIG.get('telegram_chat_id')
    
    if not bot_token:
        print("❌ telegram_bot_token не настроен в config.yaml")
        return False
    
    if not chat_id:
        print("❌ admin_user_ids или telegram_chat_id не настроен в config.yaml")
        return False
    
    print(f"📱 Bot token: {bot_token[:20]}...")
    print(f"📢 Chat ID: {chat_id} (личный чат админа)")
    
    # Создаём бота
    bot = Bot(
        token=bot_token,
        default=DefaultBotProperties(parse_mode="HTML")
    )
    
    try:
        # 1. Выполняем реальный анализ рынка офисов
        print("\n🔄 Выполняю анализ рынка офисов...")
        
        analysis_input = MarketAnalysisInput(
            address="Москва, Тверская улица, 10",
            normalized_address="Москва, Тверская улица, 10",
            latitude=55.763317,
            longitude=37.609536,
            district="Тверской район",
            segment=Segment.OFFICE,
            area=150.0,
            deal_type=DealType.SALE
        )
        
        result = await analyze_market(analysis_input)
        
        if not result.success:
            print(f"❌ Анализ не удался: {result.error_message}")
            return False
        
        print(f"✅ Анализ выполнен: {len(result.analogs)} аналогов")
        
        # 2. Формируем сообщение
        message = f"""
🏢 <b>E2E ТЕСТ: Анализ рынка офисов</b>

📍 <b>Адрес:</b> Москва, Тверская улица, 10
📐 <b>Площадь:</b> 150 м²
💼 <b>Тип сделки:</b> Продажа
🏢 <b>Сегмент:</b> Офис

📊 <b>Результат анализа:</b>
• Найдено аналогов: {len(result.analogs)}
• Медианная цена: {result.median_price_per_sqm:,.0f} ₽/м²
• Мин. цена: {result.min_price_per_sqm:,.0f} ₽/м²
• Макс. цена: {result.max_price_per_sqm:,.0f} ₽/м²

📋 <b>Примеры аналогов:</b>
"""
        for i, analog in enumerate(result.analogs[:3], 1):
            message += f"  {i}. {analog.address[:50]} - {analog.price_per_sqm:,.0f} ₽/м²\n"
        
        message += f"\n🤖 <i>E2E тест от {__import__('datetime').datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</i>"
        
        # 3. Отправляем сообщение
        print(f"\n📤 Отправляю сообщение в группу {chat_id}...")
        
        sent_msg = await bot.send_message(
            chat_id=chat_id,
            text=message
        )
        
        print(f"✅ Сообщение отправлено! ID: {sent_msg.message_id}")
        return True
        
    except Exception as e:
        print(f"❌ Ошибка: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        await bot.session.close()


async def send_office_evaluation_notification():
    """Отправить уведомление с оценкой офисного лота"""
    print("\n" + "="*60)
    print("🏢 E2E: Отправка уведомления об оценке офиса")
    print("="*60)
    
    bot_token = CONFIG.get('telegram_bot_token')
    
    # Используем admin_user_id для отправки в личный чат
    admin_ids = CONFIG.get('admin_user_ids', [])
    chat_id = admin_ids[0] if admin_ids else CONFIG.get('telegram_group_id')
    
    if not bot_token or not chat_id:
        print("❌ Конфигурация бота неполная")
        return False
    
    print(f"📱 Bot token: {bot_token[:20]}...")
    print(f"📢 Chat ID: {chat_id} (личный чат админа)")
    
    bot = Bot(
        token=bot_token,
        default=DefaultBotProperties(parse_mode="HTML")
    )
    
    try:
        # 1. Выполняем оценку офисного лота
        print("\n🔄 Выполняю оценку офисного лота...")
        
        eval_input = LotEvaluationInput(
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
        
        result = await evaluate_lot(eval_input)
        
        if not result.success:
            print(f"❌ Оценка не удалась: {result.error_message}")
            return False
        
        print(f"✅ Оценка выполнена: вердикт {result.verdict}")
        
        # 2. Формируем сообщение
        verdict_emoji = {
            "PROFITABLE": "✅ ВЫГОДНО",
            "UNPROFITABLE": "❌ НЕВЫГОДНО", 
            "NEEDS_REVIEW": "⚠️ ТРЕБУЕТ АНАЛИЗА"
        }.get(result.verdict.name, str(result.verdict))
        
        message = f"""
🏢 <b>E2E ТЕСТ: Оценка офисного лота</b>

📍 <b>Адрес:</b> Москва, Большая Садовая улица, 5
📐 <b>Площадь:</b> 200 м²
💰 <b>Цена лота:</b> 50,000,000 ₽
📈 <b>Цена за м²:</b> {result.price_per_sqm:,.0f} ₽

📊 <b>Результат оценки:</b>
• <b>Вердикт:</b> {verdict_emoji}
• Рыночная цена: {result.market_price_per_sqm:,.0f} ₽/м²
• Отклонение: {result.market_deviation_percent:+.1f}%
• Доходность: {result.annual_yield_percent:.1f}%
• Капитализация: {result.capitalization_percent:.1f}%

📦 <b>Аналогов найдено:</b> {result.analogs_count}

🤖 <i>E2E тест от {__import__('datetime').datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</i>
"""
        
        # 3. Отправляем сообщение
        print(f"\n📤 Отправляю сообщение в группу {chat_id}...")
        
        sent_msg = await bot.send_message(
            chat_id=chat_id,
            text=message
        )
        
        print(f"✅ Сообщение отправлено! ID: {sent_msg.message_id}")
        return True
        
    except Exception as e:
        print(f"❌ Ошибка: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        await bot.session.close()


async def main():
    """Полный E2E тест офисов с отправкой уведомлений"""
    print("\n" + "🏢"*30)
    print("   E2E ТЕСТ ОФИСОВ С ОТПРАВКОЙ УВЕДОМЛЕНИЙ")
    print("🏢"*30)
    
    results = []
    
    # Тест 1: Анализ рынка
    result1 = await send_office_analysis_notification()
    results.append(("Анализ рынка офисов", result1))
    
    await asyncio.sleep(2)  # Пауза между сообщениями
    
    # Тест 2: Оценка лота
    result2 = await send_office_evaluation_notification()
    results.append(("Оценка офисного лота", result2))
    
    # Итоги
    print("\n" + "="*60)
    print("📋 ИТОГИ E2E ТЕСТА ОФИСОВ")
    print("="*60)
    
    all_passed = True
    for name, passed in results:
        status = "✅" if passed else "❌"
        print(f"{status} {name}: {'УСПЕШНО' if passed else 'ОШИБКА'}")
        if not passed:
            all_passed = False
    
    if all_passed:
        print("\n🎉 ВСЕ E2E ТЕСТЫ ОФИСОВ ПРОШЛИ!")
        print("   Проверьте сообщения в Telegram группе.")
    else:
        print("\n❌ ЕСТЬ ОШИБКИ В E2E ТЕСТАХ")
    
    return 0 if all_passed else 1


if __name__ == "__main__":
    exit(asyncio.run(main()))
