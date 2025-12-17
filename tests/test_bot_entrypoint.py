import os
import subprocess
import sys


def test_run_bot_exits_gracefully_without_token():
    """
    Smoke-тест: run_bot.py должен корректно завершаться,
    если TELEGRAM_BOT_TOKEN / telegram_bot_token не заданы.
    """
    env = {**os.environ}
    env.pop("TELEGRAM_BOT_TOKEN", None)

    proc = subprocess.run(
        [sys.executable, "run_bot.py"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    # Допускаем любой код возврата, но проверяем, что нет необработанного traceback
    assert "Traceback (most recent call last)" not in proc.stderr


