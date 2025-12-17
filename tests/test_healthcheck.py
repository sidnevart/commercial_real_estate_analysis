import os
import subprocess
import sys


def test_healthcheck_imports_and_runs():
    """Smoke-тест: модуль healthcheck импортируется и завершается кодом 0 при наличии токена."""
    # Запускаем healthcheck как отдельный процесс, чтобы максимально имитировать Docker HEALTHCHECK.
    # TELEGRAM_BOT_TOKEN подставляем фейковый, чтобы не требовать реального секрета.
    env = {**os.environ, "TELEGRAM_BOT_TOKEN": "DUMMY_TOKEN_FOR_TESTS"}
    proc = subprocess.run(
        [sys.executable, "-m", "core.healthcheck"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr


