from pathlib import Path
import importlib
import hashlib
import json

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


def test_docker_build_uses_allowlisted_sources_and_embeds_historical_snapshots():
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert "COPY . ." not in dockerfile
    assert "COPY cian_sale_all.csv cian_rent_all.csv ./" in dockerfile
    assert "COPY bot/ ./bot/" in dockerfile
    assert "COPY parser/ ./parser/" in dockerfile

    manifest = json.loads(
        (PROJECT_ROOT / "historical_cian_snapshots.json").read_text(encoding="utf-8")
    )
    for filename in ("cian_sale_all.csv", "cian_rent_all.csv"):
        payload = (PROJECT_ROOT / filename).read_bytes()
        assert hashlib.sha256(payload).hexdigest() == manifest[filename]["sha256"]


def test_dockerignore_excludes_runtime_secrets_and_sessions():
    dockerignore = (PROJECT_ROOT / ".dockerignore").read_text(encoding="utf-8")

    for protected_path in (
        ".env*",
        ".deploy_key",
        "sa_gsheet.json",
        "google-auth",
        "proxies*.txt",
        "bot_data",
        "*.session",
    ):
        assert protected_path in dockerignore


def test_production_compose_is_a_single_isolated_bot_without_host_ports():
    compose = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
    )
    assert set(compose["services"]) == {"bot"}
    bot = compose["services"]["bot"]

    assert "build" not in bot
    assert bot["image"] == "${BOT_IMAGE:?BOT_IMAGE is required}"
    assert "ports" not in bot
    assert "/var/run/docker.sock" not in str(bot.get("volumes", []))
    assert bot["environment"]["LOCAL_MODE"] == "false"
    assert bot["environment"]["PARSER_ENABLED"] == "true"
    assert bot["environment"]["TORGI_PARSER_ENABLED"] == "true"
    assert bot["environment"]["SCHEDULER_ENABLED"] == "true"
    assert bot["environment"]["CIAN_RUNTIME_DIR"] == "/app/runtime/chrome"
    assert bot["mem_limit"]
    assert bot["pids_limit"]


def test_production_compose_persists_state_only_inside_fixed_namespace():
    compose = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
    )
    volumes = compose["services"]["bot"]["volumes"]

    rendered = "\n".join(str(volume) for volume in volumes)
    assert "${STATE_DIR:?STATE_DIR is required}/data:/app/data" in rendered
    assert "${STATE_DIR:?STATE_DIR is required}/bot_data:/app/bot_data" in rendered
    assert "${GOOGLE_AUTH_DIR:?GOOGLE_AUTH_DIR is required}:/app/google-auth:ro" in rendered
    assert "cian_sale_all.csv" not in rendered
    assert "cian_rent_all.csv" not in rendered


def test_deploy_client_can_only_send_an_immutable_digest_to_gateway():
    deploy_script = (PROJECT_ROOT / "scripts" / "deploy.sh").read_text(
        encoding="utf-8"
    )

    assert "sha256:" in deploy_script
    assert '"deploy $IMAGE_DIGEST"' in deploy_script
    for forbidden in ("rsync", "APP_DIR", "systemctl", "compose down", "docker compose"):
        assert forbidden not in deploy_script


def test_server_gateway_is_fixed_to_our_namespace_and_rejects_arbitrary_commands():
    gateway = (PROJECT_ROOT / "deploy" / "isolated_gateway.sh").read_text(
        encoding="utf-8"
    )

    assert 'NAMESPACE="sidnevart-cre-prod"' in gateway
    assert 'PROJECT_NAME="sidnevart-cre-prod"' in gateway
    assert "SSH_ORIGINAL_COMMAND" in gateway
    assert "sha256:[0-9a-f]{64}" in gateway
    assert ".namespace-id" in gateway
    assert "docker compose" in gateway
    assert "--project-name \"$PROJECT_NAME\"" in gateway
    for forbidden in ("eval ", "bash -c", "rsync", "systemctl", "compose down"):
        assert forbidden not in gateway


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
    assert "packages: write" in workflow
    assert "docker/build-push-action" in workflow
    assert "platforms: linux/amd64" in workflow
    assert "push: true" in workflow
    assert "environment: production" in workflow
    assert "needs: [test, build]" in workflow
    assert "systemctl" not in workflow
    assert "rsync" not in workflow
    assert "PROD_ENV_FILE" not in workflow
    assert "cre-xvfb" not in workflow


def test_current_tree_secret_scan_is_part_of_ci():
    workflow = (PROJECT_ROOT / ".github" / "workflows" / "deploy.yml").read_text(
        encoding="utf-8"
    )
    scanner = (PROJECT_ROOT / "scripts" / "check_tracked_secrets.py").read_text(
        encoding="utf-8"
    )

    assert "check_tracked_secrets.py" in workflow
    assert "git ls-files" in scanner
