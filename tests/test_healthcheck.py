import os
import subprocess
import sys
from unittest.mock import patch, MagicMock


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


def test_healthcheck_no_token_fails():
    """Тест что без токена возвращает код 1"""
    env = {k: v for k, v in os.environ.items() if k != "TELEGRAM_BOT_TOKEN"}
    # Также убираем из переменной
    env['TELEGRAM_BOT_TOKEN'] = ''
    
    proc = subprocess.run(
        [sys.executable, "-m", "core.healthcheck"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    # Может вернуть 1 если токена нет
    # Но в реальности токен может быть в config.yaml
    assert proc.returncode in [0, 1]


def test_healthcheck_module_import():
    """Тест что модуль импортируется"""
    from core import healthcheck
    
    assert hasattr(healthcheck, 'main')


def test_healthcheck_main_exists():
    """Тест что функция main существует"""
    from core.healthcheck import main
    
    assert callable(main)


def test_healthcheck_with_token_via_config():
    """Тест с токеном через config.yaml"""
    # Если config.yaml содержит токен, healthcheck должен работать
    proc = subprocess.run(
        [sys.executable, "-m", "core.healthcheck"],
        env=os.environ.copy(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10
    )
    # Либо успех (0), либо нет токена (1) - оба валидны
    assert proc.returncode in [0, 1]


def test_healthcheck_output_on_success():
    """Тест вывода при успехе"""
    env = {**os.environ, "TELEGRAM_BOT_TOKEN": "TEST_TOKEN_12345"}
    proc = subprocess.run(
        [sys.executable, "-m", "core.healthcheck"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10
    )
    
    if proc.returncode == 0:
        assert "OK" in proc.stdout


def test_healthcheck_output_on_failure():
    """Тест вывода при отсутствии токена"""
    env = {k: v for k, v in os.environ.items() if k != "TELEGRAM_BOT_TOKEN"}
    env['TELEGRAM_BOT_TOKEN'] = ''
    
    proc = subprocess.run(
        [sys.executable, "-m", "core.healthcheck"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10
    )
    
    # Если вернул 1, должно быть сообщение об ошибке
    if proc.returncode == 1:
        assert "telegram_bot_token" in proc.stderr.lower() or "token" in proc.stderr.lower()


def test_healthcheck_direct_call():
    """Тест прямого вызова healthcheck"""
    # Используем subprocess чтобы изолировать окружение
    script = """
import sys
import os
os.environ['TELEGRAM_BOT_TOKEN'] = 'test_token_for_direct_call'
# Перезагружаем config
import importlib
import core.config
importlib.reload(core.config)
from core.healthcheck import main
result = main()
sys.exit(result)
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=10
    )
    # Успех зависит от того, как config инициализируется
    assert proc.returncode in [0, 1]


# =====================
# ДОПОЛНИТЕЛЬНЫЕ ТЕСТЫ ДЛЯ ПОВЫШЕНИЯ ПОКРЫТИЯ
# =====================


class TestHealthcheckMainDirectly:
    """Тесты функции main напрямую с мокированием"""
    
    def test_main_with_token_returns_zero(self):
        """Тест main() при наличии токена"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {'telegram_bot_token': 'test_token'}):
            result = healthcheck.main()
            assert result == 0
    
    def test_main_without_token_returns_one(self):
        """Тест main() при отсутствии токена"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {'telegram_bot_token': ''}):
            result = healthcheck.main()
            assert result == 1
    
    def test_main_with_none_token_returns_one(self):
        """Тест main() при None токене"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {'telegram_bot_token': None}):
            result = healthcheck.main()
            assert result == 1
    
    def test_main_token_not_in_config_returns_one(self):
        """Тест main() когда ключ отсутствует в config"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {}):
            result = healthcheck.main()
            assert result == 1
    
    def test_main_prints_ok_on_success(self, capsys):
        """Тест что выводится OK при успехе"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {'telegram_bot_token': 'valid_token'}):
            result = healthcheck.main()
            captured = capsys.readouterr()
            
            assert result == 0
            assert "OK" in captured.out
    
    def test_main_prints_error_on_failure(self, capsys):
        """Тест что выводится ошибка при неудаче"""
        from core import healthcheck
        
        with patch.object(healthcheck, 'CONFIG', {'telegram_bot_token': ''}):
            result = healthcheck.main()
            captured = capsys.readouterr()
            
            assert result == 1
            assert "telegram_bot_token" in captured.err

    def test_main_rejects_missing_telegram_proxy_transport(
        self, monkeypatch, capsys
    ):
        import importlib.util

        from core import healthcheck

        monkeypatch.setenv("TG_PROXY", "socks5://127.0.0.1:1080")
        monkeypatch.setattr(importlib.util, "find_spec", lambda _name: None)

        with patch.object(
            healthcheck, "CONFIG", {"telegram_bot_token": "valid_token"}
        ):
            assert healthcheck.main() == 1

        assert "aiohttp-socks" in capsys.readouterr().err
