#!/usr/bin/env python3
"""Verify the exact Telegram bot and Google Sheet without exposing credentials."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.request import Request, urlopen


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"missing required identity setting: {name}")
    return value


def telegram_get_me(
    token: str,
    *,
    opener: Callable[..., Any] = urlopen,
) -> dict[str, Any]:
    request = Request(
        f"https://api.telegram.org/bot{token}/getMe",
        headers={"User-Agent": "cre-production-preflight/1"},
    )
    with opener(request, timeout=20) as response:
        payload = json.loads(response.read())
    if not payload.get("ok") or not isinstance(payload.get("result"), dict):
        raise RuntimeError("Telegram getMe returned an invalid response")
    return payload["result"]


def verify_telegram(*, opener: Callable[..., Any] = urlopen) -> None:
    token = _required("TELEGRAM_BOT_TOKEN")
    expected_id = int(_required("EXPECTED_TELEGRAM_BOT_ID"))
    expected_username = _required("TELEGRAM_BOT_USERNAME").lstrip("@").lower()
    actual = telegram_get_me(token, opener=opener)
    actual_username = str(actual.get("username", "")).lstrip("@").lower()
    if actual.get("id") != expected_id or actual_username != expected_username:
        raise RuntimeError("Telegram getMe identity does not match deployment contract")


def build_sheets_service(credentials_path: str):
    from google.oauth2 import service_account
    from googleapiclient.discovery import build

    credentials = service_account.Credentials.from_service_account_file(
        credentials_path,
        scopes=["https://www.googleapis.com/auth/spreadsheets"],
    )
    return build("sheets", "v4", credentials=credentials, cache_discovery=False)


def verify_google_sheet(service, *, write: bool = False) -> None:
    spreadsheet_id = _required("GSHEET_ID")
    metadata = service.spreadsheets().get(
        spreadsheetId=spreadsheet_id,
        fields="spreadsheetId,sheets.properties.title",
    ).execute()
    if metadata.get("spreadsheetId") != spreadsheet_id:
        raise RuntimeError("Google Sheets identity does not match deployment contract")

    if not write:
        return

    smoke_sheet = _required("DEPLOY_SMOKE_SHEET")
    titles = {
        item.get("properties", {}).get("title")
        for item in metadata.get("sheets", [])
    }
    if smoke_sheet not in titles:
        raise RuntimeError("dedicated Google Sheets smoke tab does not exist")

    escaped_sheet = smoke_sheet.replace("'", "''")
    cell_range = f"'{escaped_sheet}'!A1"
    marker = f"deployment-smoke:{datetime.now(timezone.utc).isoformat()}"
    values = service.spreadsheets().values()
    values.update(
        spreadsheetId=spreadsheet_id,
        range=cell_range,
        valueInputOption="RAW",
        body={"values": [[marker]]},
    ).execute()
    values.clear(spreadsheetId=spreadsheet_id, range=cell_range, body={}).execute()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-telegram", action="store_true")
    parser.add_argument("--skip-google", action="store_true")
    parser.add_argument("--google-write", action="store_true")
    args = parser.parse_args()

    try:
        if not args.skip_telegram:
            verify_telegram()
        if not args.skip_google:
            credentials_path = _required("GSHEET_CREDS_PATH")
            if not Path(credentials_path).is_file():
                raise RuntimeError("Google service account file does not exist")
            verify_google_sheet(
                build_sheets_service(credentials_path),
                write=args.google_write,
            )
    except Exception as exc:
        # Do not stringify transport exceptions: URLs may contain the bot token.
        print(f"external identity preflight failed ({type(exc).__name__})", file=sys.stderr)
        return 1

    print("external identities: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
