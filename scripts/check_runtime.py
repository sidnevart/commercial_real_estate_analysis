#!/usr/bin/env python3
"""Validate the non-headless server runtime before starting the bot."""
from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _display_socket(display: str) -> Path | None:
    if not display.startswith(":"):
        return None
    number = display[1:].split(".", 1)[0]
    return Path(f"/tmp/.X11-unix/X{number}") if number.isdigit() else None


def main() -> int:
    errors: list[str] = []
    enabled_values = {"1", "true", "yes", "on"}
    disabled_values = {"", "0", "false", "no", "off"}
    headless = os.getenv("CIAN_HEADLESS", "false").strip().lower() not in {
        "",
        "0",
        "false",
        "no",
        "off",
    }
    display = os.getenv("DISPLAY", "").strip()
    production = os.getenv("LOCAL_MODE", "false").strip().lower() in disabled_values

    if not headless:
        if not display:
            errors.append("CIAN_HEADLESS=false, но DISPLAY не задан")
        else:
            socket_path = _display_socket(display)
            if socket_path is not None and not socket_path.exists():
                errors.append(f"X11 display недоступен: {display} ({socket_path})")

    if os.getenv("USE_PROXIES", "1").lower() in {"1", "true", "yes", "on"}:
        fallback = os.getenv("PROXY_FILE", "proxies.txt")
        for env_name in ("CIAN_PROXY_FILE", "TORGI_PROXY_FILE"):
            path = Path(os.getenv(env_name, fallback))
            if not path.exists():
                errors.append(f"{env_name} указывает на отсутствующий файл: {path}")

    mode = os.getenv("CHROME_PROXY_MODE", "auto").lower()
    if mode not in {"auto", "extension", "forwarder", "none"}:
        errors.append(f"Неизвестный CHROME_PROXY_MODE={mode}")

    if os.getenv("TG_PROXY", "").strip():
        if importlib.util.find_spec("aiohttp_socks") is None:
            errors.append(
                "TG_PROXY задан, но transport aiohttp-socks не установлен"
            )

    if production:
        identity_keys = (
            "EXPECTED_TELEGRAM_BOT_ID",
            "TELEGRAM_BOT_USERNAME",
            "GSHEET_ID",
            "DEPLOY_SMOKE_SHEET",
            "SUPER_ADMIN_ID",
            "ADMIN_USER_IDS",
            "TELEGRAM_GROUP_ID",
        )
        missing_identity = [key for key in identity_keys if not os.getenv(key, "").strip()]
        if missing_identity:
            errors.append(
                "missing production identity: " + ", ".join(missing_identity)
            )

        required_flags = (
            "PARSER_ENABLED",
            "TORGI_PARSER_ENABLED",
            "SCHEDULER_ENABLED",
        )
        disabled_flags = [
            key
            for key in required_flags
            if os.getenv(key, "").strip().lower() not in enabled_values
        ]
        if disabled_flags:
            errors.append(
                "production feature flags must be enabled: "
                + ", ".join(disabled_flags)
            )

        cian_route = os.getenv("CIAN_ROUTE", "direct").strip().lower()
        torgi_route = os.getenv("TORGI_ROUTE", "auto").strip().lower()
        if cian_route not in {"direct", "proxy", "auto"}:
            errors.append(f"unsupported CIAN_ROUTE={cian_route}")
        if torgi_route not in {"direct", "proxy", "auto"}:
            errors.append(f"unsupported TORGI_ROUTE={torgi_route}")
        if torgi_route in {"proxy", "auto"}:
            torgi_proxy_file = Path(os.getenv("TORGI_PROXY_FILE", ""))
            if not torgi_proxy_file.is_file() or torgi_proxy_file.stat().st_size == 0:
                errors.append("TORGI proxy route requires a non-empty TORGI_PROXY_FILE")

    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1

    print(
        "runtime ok: "
        f"headless={headless} display={display or 'none'} proxy_mode={mode}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
