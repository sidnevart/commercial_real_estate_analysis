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


def test_deployment_keeps_browser_windowed_under_xvfb():
    root = Path(__file__).resolve().parents[1]
    service = (root / "deploy/systemd/cre-bot.service").read_text(encoding="utf-8")
    xvfb = (root / "deploy/systemd/cre-xvfb.service").read_text(encoding="utf-8")

    assert "Requires=cre-xvfb.service" in service
    assert "Environment=DISPLAY=:99" in service
    assert "Environment=CIAN_HEADLESS=false" in service
    assert "Environment=CHROME_PROXY_MODE=forwarder" in service
    assert "Environment=USE_PROXIES=" not in service
    assert "CIAN_CHROME_PROFILE_DIR=/var/lib/cre-bot/cian-profile" in service
    assert "Requires=cre-xvfb.service" in service
    assert "ExecStartPre=/usr/bin/rm -f /tmp/.X99-lock" in xvfb
    assert "ExecStart=/usr/bin/Xvfb :99" in xvfb


def test_deploy_route_can_be_selected_without_editing_systemd_unit():
    root = Path(__file__).resolve().parents[1]
    deploy_local = (root / "deploy/deploy_local.sh").read_text(encoding="utf-8")
    workflow = (root / ".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert 'DEPLOY_USE_PROXIES="${DEPLOY_USE_PROXIES:-true}"' in deploy_local
    assert '"USE_PROXIES=$DEPLOY_USE_PROXIES"' in deploy_local
    assert "DEPLOY_USE_PROXIES: ${{ vars.DEPLOY_USE_PROXIES || 'false' }}" in workflow
    assert "USE_PROXIES=$DEPLOY_USE_PROXIES" in workflow
