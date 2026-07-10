#!/usr/bin/env python3
"""
Простой healthcheck-модуль для Docker и smoke-тестов.

Цель: минимально проверить, что проект собирается, конфиг читается,
а критичные env-переменные заданы.
"""

import importlib.util
import os
import sys
from core.config import CONFIG


def main() -> int:
    # Проверяем наличие токена бота (без раскрытия значения)
    bot_token = CONFIG.get("telegram_bot_token")

    if not bot_token:
        # Для production-контейнера это критично, для разработки — нет.
        # Возвращаем non-zero, чтобы HEALTHCHECK и smoke-тесты были честными.
        print("telegram_bot_token is not configured (set TELEGRAM_BOT_TOKEN env or config.yaml)", file=sys.stderr)
        return 1

    if os.getenv("TG_PROXY", "").strip():
        if importlib.util.find_spec("aiohttp_socks") is None:
            print(
                "TG_PROXY requires the aiohttp-socks transport",
                file=sys.stderr,
            )
            return 1

    print("OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

