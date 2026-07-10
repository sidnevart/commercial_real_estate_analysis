from pathlib import Path

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_runtime_preflight_accepts_windowed_xvfb(monkeypatch, tmp_path):
    from scripts import check_runtime

    display_socket = tmp_path / "X99"
    display_socket.touch()
    monkeypatch.setattr(check_runtime, "_display_socket", lambda _display: display_socket)
    monkeypatch.setenv("CIAN_HEADLESS", "false")
    monkeypatch.setenv("DISPLAY", ":99")
    monkeypatch.setenv("USE_PROXIES", "false")
    monkeypatch.setenv("CHROME_PROXY_MODE", "forwarder")

    assert check_runtime.main() == 0


def test_runtime_preflight_rejects_missing_display(monkeypatch):
    from scripts import check_runtime

    monkeypatch.setenv("CIAN_HEADLESS", "false")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.setenv("USE_PROXIES", "false")

    assert check_runtime.main() == 1


def test_runtime_preflight_rejects_missing_telegram_proxy_transport(
    monkeypatch, capsys
):
    import importlib.util

    from scripts import check_runtime

    monkeypatch.setenv("CIAN_HEADLESS", "true")
    monkeypatch.setenv("USE_PROXIES", "false")
    monkeypatch.setenv("TG_PROXY", "socks5://127.0.0.1:1080")
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name: None if name == "aiohttp_socks" else object(),
    )

    assert check_runtime.main() == 1
    assert "aiohttp-socks" in capsys.readouterr().err


def test_requirements_install_aiogram_proxy_transport():
    requirements = (PROJECT_ROOT / "requirements.txt").read_text(
        encoding="utf-8"
    )

    assert "aiogram[proxy]==3.24.0" in requirements.splitlines()


def test_docker_image_installs_google_chrome_not_debian_chromium():
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert "google-chrome-stable" in dockerfile
    assert "chromium chromium-driver" not in dockerfile


def test_docker_build_checks_browser_and_telegram_proxy_transport():
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert "google-chrome --version" in dockerfile
    assert "import aiohttp_socks" in dockerfile


def test_compose_forwards_production_runtime_contract():
    compose = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    )
    bot = compose["services"]["bot"]

    assert bot["environment"]["TG_PROXY"] == "${TG_PROXY:-}"
    assert bot["environment"]["USE_PROXIES"] == "${USE_PROXIES:-false}"
    assert bot["environment"]["CIAN_HEADLESS"] == "${CIAN_HEADLESS:-true}"
    assert bot["environment"]["CHROME_PROXY_MODE"] == "${CHROME_PROXY_MODE:-none}"
    assert "./google-auth:/app/google-auth:ro" in bot["volumes"]
