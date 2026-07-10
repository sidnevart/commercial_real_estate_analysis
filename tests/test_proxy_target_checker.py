import json
from pathlib import Path

from scripts import check_proxies


class _Response:
    status = 200

    def __init__(self, body: str):
        self._body = body.encode("utf-8")

    def read(self, _limit):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class _Opener:
    def __init__(self, body: str):
        self.body = body

    def open(self, _request, timeout):
        assert timeout > 0
        return _Response(self.body)


def test_cian_waf_page_is_not_a_reachable_target(monkeypatch):
    monkeypatch.setattr(
        check_proxies.urllib.request,
        "build_opener",
        lambda *_handlers: _Opener("<html>cian_waf_block smartcaptcha</html>"),
    )

    ok, reason = check_proxies.target_check_result(
        "http://user:pass@127.0.0.1:8080",
        check_proxies.TARGET_URLS["cian"],
    )

    assert ok is False
    assert reason == "CIAN WAF/captcha page"


def test_torgi_target_requires_json_response(monkeypatch):
    monkeypatch.setattr(
        check_proxies.urllib.request,
        "build_opener",
        lambda *_handlers: _Opener(json.dumps({"content": [], "last": True})),
    )

    ok, reason = check_proxies.target_check_result(
        "http://user:pass@127.0.0.1:8080",
        check_proxies.TARGET_URLS["torgi"],
    )

    assert ok is True
    assert reason == ""


def test_target_gate_requires_every_target_to_have_a_route():
    records = [
        {"targets": {"cian": True, "torgi": False}},
        {"targets": {"cian": True, "torgi": False}},
    ]
    assert check_proxies.target_gate_ok(records) is False
    assert check_proxies.target_gate_ok([
        {"targets": {"cian": True, "torgi": True}},
    ]) is True


def test_production_compose_defaults_to_bounded_headless_direct_route():
    root = Path(__file__).resolve().parents[1]
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")

    assert 'USE_PROXIES: "${USE_PROXIES:-false}"' in compose
    assert 'CIAN_HEADLESS: "${CIAN_HEADLESS:-true}"' in compose
    assert 'CHROME_PROXY_MODE: "${CHROME_PROXY_MODE:-none}"' in compose


def test_deploy_route_is_configured_without_systemd_mutation():
    root = Path(__file__).resolve().parents[1]
    deploy_script = (root / "scripts/deploy.sh").read_text(encoding="utf-8")
    workflow = (root / ".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "ANALOG_SEARCH_LIVE_ONLY=true USE_PROXIES=false" in deploy_script
    assert '"USE_PROXIES": "false"' in workflow
    assert '"CHROME_PROXY_MODE": "none"' in workflow
    assert "systemctl" not in workflow
