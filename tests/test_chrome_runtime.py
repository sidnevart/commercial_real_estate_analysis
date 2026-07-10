import pytest
from unittest.mock import patch


def test_detect_chrome_major_uses_explicit_override(monkeypatch):
    from parser.chrome_runtime import detect_chrome_major

    monkeypatch.setenv("CHROME_VERSION_MAIN", "149")

    assert detect_chrome_major() == 149


def test_detect_chrome_major_supports_macos_application_path(monkeypatch):
    from parser import chrome_runtime

    monkeypatch.delenv("CHROME_VERSION_MAIN", raising=False)

    def fake_check_output(command, **_kwargs):
        if command[0].endswith("Google Chrome"):
            return b"Google Chrome 149.0.7827.201"
        raise FileNotFoundError(command[0])

    monkeypatch.setattr(chrome_runtime.subprocess, "check_output", fake_check_output)

    assert chrome_runtime.detect_chrome_major() == 149


def test_detect_chrome_major_ignores_malformed_command_output(monkeypatch):
    from parser import chrome_runtime

    monkeypatch.delenv("CHROME_VERSION_MAIN", raising=False)
    monkeypatch.setattr(
        chrome_runtime.subprocess,
        "check_output",
        lambda *_args, **_kwargs: b"Google Chrome unknown",
    )

    assert chrome_runtime.detect_chrome_major() is None


def test_should_use_headless_preserves_native_macos_windowed_mode(monkeypatch):
    from parser import chrome_runtime

    monkeypatch.setattr(chrome_runtime.sys, "platform", "darwin")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.setenv("CIAN_HEADLESS", "false")

    assert chrome_runtime.should_use_headless() is False


def test_cian_block_remains_typed_when_pool_is_exhausted_afterwards():
    from parser.chrome_singleton import (
        CianAccessBlockedError,
        _raise_driver_creation_error,
    )

    with pytest.raises(CianAccessBlockedError, match="заблокировал все"):
        _raise_driver_creation_error(
            RuntimeError("рабочий пул прокси пуст"),
            CianAccessBlockedError("cian-captcha"),
        )


def test_generic_driver_creation_error_is_classified():
    from parser.chrome_singleton import (
        ChromeStartupError,
        _raise_driver_creation_error,
    )

    with pytest.raises(ChromeStartupError, match="Не удалось создать Chrome"):
        _raise_driver_creation_error(RuntimeError("driver mismatch"), None)


def test_get_driver_classifies_pre_startup_cleanup_error():
    from parser.chrome_singleton import ChromeSingleton, ChromeStartupError

    chrome = ChromeSingleton()
    chrome._driver = None
    with patch.object(
        chrome,
        "_create_driver",
        side_effect=PermissionError("process enumeration denied"),
    ):
        with pytest.raises(ChromeStartupError, match="подготовить Chrome"):
            chrome.get_driver()


def test_zombie_cleanup_is_best_effort_when_process_listing_is_denied():
    from parser.chrome_singleton import ChromeSingleton

    with patch(
        "psutil.process_iter",
        side_effect=PermissionError("sysctl denied"),
    ):
        ChromeSingleton()._cleanup_zombie_chrome()
