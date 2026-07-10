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
