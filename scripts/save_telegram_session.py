#!/usr/bin/env python3
"""
Скрипт для одноразовой авторизации в Telegram и сохранения сессии.

Запустите ОДИН РАЗ:
  python scripts/save_telegram_session.py

После этого сессия будет сохранена в файл и E2E тесты
будут работать без повторной авторизации.
"""

import asyncio
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from telethon import TelegramClient
from telethon.sessions import StringSession
from core.config import CONFIG

# Путь для сохранения сессии
SESSION_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "bot_data",
    "telegram_e2e_session.session"
)

SESSION_STRING_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "bot_data",
    "telegram_session_string.txt"
)


async def main():
    api_id = CONFIG.get('telegram_api_id')
    api_hash = CONFIG.get('telegram_api_hash')
    
    if not api_id or not api_hash:
        print("❌ telegram_api_id и telegram_api_hash не настроены в config.yaml")
        return
    
    print("="*60)
    print("🔐 Авторизация в Telegram для E2E тестов")
    print("="*60)
    print()
    print("Эту процедуру нужно выполнить ОДИН РАЗ.")
    print("После этого сессия будет сохранена и тесты будут работать автоматически.")
    print()
    
    # Вариант 1: Файловая сессия (проще)
    print("📁 Создаю файловую сессию...")
    
    client = TelegramClient(SESSION_FILE.replace('.session', ''), api_id, api_hash)
    
    await client.start()
    
    me = await client.get_me()
    print()
    print(f"✅ Авторизация успешна!")
    print(f"   Аккаунт: {me.first_name} {me.last_name or ''}")
    print(f"   Username: @{me.username}" if me.username else "")
    print(f"   ID: {me.id}")
    print()
    
    # Также сохраняем StringSession для переносимости
    string_session = StringSession.save(client.session)
    
    with open(SESSION_STRING_FILE, 'w') as f:
        f.write(string_session)
    
    print(f"📁 Файловая сессия: {SESSION_FILE}")
    print(f"📄 String-сессия: {SESSION_STRING_FILE}")
    print()
    print("="*60)
    print("✅ Готово! Теперь E2E тесты будут работать без авторизации.")
    print("="*60)
    
    await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
