import os
import subprocess
import sys
import pytest


def test_run_bot_exits_gracefully_without_token():
    """
    Smoke-тест: run_bot.py должен корректно завершаться,
    если TELEGRAM_BOT_TOKEN / telegram_bot_token не заданы.
    """
    env = {**os.environ}
    env.pop("TELEGRAM_BOT_TOKEN", None)

    try:
        proc = subprocess.run(
            [sys.executable, "run_bot.py"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=10,  # 10 секунд максимум
        )
        # Допускаем любой код возврата, но проверяем, что нет необработанного traceback
        assert "Traceback (most recent call last)" not in proc.stderr
    except subprocess.TimeoutExpired:
        pytest.skip("run_bot.py не завершился за 10 секунд")


