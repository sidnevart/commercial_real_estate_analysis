from unittest.mock import MagicMock

import pytest

from scripts import check_external_identities


class _Response:
    def __init__(self, payload: bytes):
        self._payload = payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def read(self):
        return self._payload


def test_telegram_get_me_must_match_expected_identity(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "secret-token")
    monkeypatch.setenv("EXPECTED_TELEGRAM_BOT_ID", "123")
    monkeypatch.setenv("TELEGRAM_BOT_USERNAME", "@expected_bot")
    opener = MagicMock(
        return_value=_Response(
            b'{"ok": true, "result": {"id": 123, "username": "expected_bot"}}'
        )
    )

    check_external_identities.verify_telegram(opener=opener)


def test_telegram_get_me_rejects_a_different_bot(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "secret-token")
    monkeypatch.setenv("EXPECTED_TELEGRAM_BOT_ID", "123")
    monkeypatch.setenv("TELEGRAM_BOT_USERNAME", "expected_bot")
    opener = MagicMock(
        return_value=_Response(
            b'{"ok": true, "result": {"id": 999, "username": "foreign_bot"}}'
        )
    )

    with pytest.raises(RuntimeError, match="does not match"):
        check_external_identities.verify_telegram(opener=opener)


def test_google_write_smoke_uses_only_dedicated_tab_and_clears_marker(monkeypatch):
    monkeypatch.setenv("GSHEET_ID", "expected-sheet")
    monkeypatch.setenv("DEPLOY_SMOKE_SHEET", "__deployment_smoke")
    service = MagicMock()
    sheets = service.spreadsheets.return_value
    sheets.get.return_value.execute.return_value = {
        "spreadsheetId": "expected-sheet",
        "sheets": [{"properties": {"title": "__deployment_smoke"}}],
    }

    check_external_identities.verify_google_sheet(service, write=True)

    values = sheets.values.return_value
    update_kwargs = values.update.call_args.kwargs
    clear_kwargs = values.clear.call_args.kwargs
    assert update_kwargs["range"] == "'__deployment_smoke'!A1"
    assert clear_kwargs["range"] == "'__deployment_smoke'!A1"
    assert update_kwargs["spreadsheetId"] == "expected-sheet"
    assert clear_kwargs["spreadsheetId"] == "expected-sheet"


def test_google_write_smoke_refuses_to_create_or_use_a_regular_tab(monkeypatch):
    monkeypatch.setenv("GSHEET_ID", "expected-sheet")
    monkeypatch.setenv("DEPLOY_SMOKE_SHEET", "__deployment_smoke")
    service = MagicMock()
    sheets = service.spreadsheets.return_value
    sheets.get.return_value.execute.return_value = {
        "spreadsheetId": "expected-sheet",
        "sheets": [{"properties": {"title": "lots"}}],
    }

    with pytest.raises(RuntimeError, match="smoke tab"):
        check_external_identities.verify_google_sheet(service, write=True)

    sheets.values.return_value.update.assert_not_called()
