from pathlib import Path
import importlib

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_tenant_identities_are_loaded_from_environment(monkeypatch):
    from core.config import load_config
    import parser.config as parser_config

    monkeypatch.setenv("ADMIN_USER_IDS", "101,202")
    monkeypatch.setenv("TELEGRAM_GROUP_ID", "-100303")
    monkeypatch.setenv("GSHEET_ID", "sheet-for-this-deployment")

    config = load_config()
    reloaded_parser_config = importlib.reload(parser_config)

    assert config["admin_user_ids"] == [101, 202]
    assert config["telegram_group_id"] == -100303
    assert reloaded_parser_config.GSHEET_ID == "sheet-for-this-deployment"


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


def test_runtime_preflight_rejects_incomplete_production_identity(monkeypatch, capsys):
    from scripts import check_runtime

    monkeypatch.setenv("LOCAL_MODE", "false")
    monkeypatch.setenv("CIAN_HEADLESS", "true")
    monkeypatch.setenv("USE_PROXIES", "false")
    monkeypatch.setenv("PARSER_ENABLED", "true")
    monkeypatch.setenv("TORGI_PARSER_ENABLED", "true")
    monkeypatch.setenv("SCHEDULER_ENABLED", "true")
    for key in (
        "EXPECTED_TELEGRAM_BOT_ID",
        "TELEGRAM_BOT_USERNAME",
        "GSHEET_ID",
        "SUPER_ADMIN_ID",
        "ADMIN_USER_IDS",
        "TELEGRAM_GROUP_ID",
    ):
        monkeypatch.delenv(key, raising=False)

    assert check_runtime.main() == 1
    assert "missing production identity" in capsys.readouterr().err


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


def test_compose_persists_bot_state_and_mounts_historical_snapshots_read_only():
    compose = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    )
    volumes = compose["services"]["bot"]["volumes"]

    assert "./bot_data:/app/bot_data" in volumes
    archive_mounts = {
        volume["source"]: volume
        for volume in volumes
        if isinstance(volume, dict)
    }
    for source, target in (
        ("./cian_sale_all.csv", "/app/cian_sale_all.csv"),
        ("./cian_rent_all.csv", "/app/cian_rent_all.csv"),
    ):
        mount = archive_mounts[source]
        assert mount["target"] == target
        assert mount["read_only"] is True
        assert mount["bind"]["create_host_path"] is False


def test_docker_deploy_preserves_state_and_builds_before_replacing_service():
    deploy_script = (PROJECT_ROOT / "scripts" / "deploy.sh").read_text(
        encoding="utf-8"
    )

    for protected_path in (
        "data/*.db",
        "data/daily_counter.json",
        "bot_data/",
        "google-auth/",
        "proxies_cian.txt",
        "proxies_torgi.txt",
        "cian_sale_all.csv",
        "cian_rent_all.csv",
    ):
        assert protected_path in deploy_script

    assert "compose down" not in deploy_script
    assert deploy_script.index('build bot') < deploy_script.index('up -d --no-deps bot')
    assert '"$PYTHON_BIN" -m pytest' in deploy_script
    assert "run_address_regression.py" in deploy_script
    assert "--clean-cache" in deploy_script
    assert "--require-live" in deploy_script
    assert "check_chrome_ready.py" in deploy_script


def test_legacy_local_deploy_delegates_to_canonical_docker_path():
    legacy_script = (PROJECT_ROOT / "deploy" / "deploy_local.sh").read_text(
        encoding="utf-8"
    )

    assert 'exec "$REPO_ROOT/scripts/deploy.sh"' in legacy_script
    assert "systemctl" not in legacy_script
    assert "rsync" not in legacy_script


def test_github_deploy_uses_canonical_docker_path_without_cancellable_cutover():
    workflow = (PROJECT_ROOT / ".github" / "workflows" / "deploy.yml").read_text(
        encoding="utf-8"
    )

    assert "cancel-in-progress: false" in workflow
    assert "scripts/deploy.sh" in workflow
    assert "systemctl" not in workflow
    assert "cre-xvfb" not in workflow
