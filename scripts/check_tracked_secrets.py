#!/usr/bin/env python3
"""Fail CI when runtime secrets or credentials enter the tracked tree."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
SENSITIVE_CONFIG_KEYS = {
    "telegram_bot_token",
    "yandex_geocoder_api_key",
    "gpt_tunnel_api_key",
    "tg_proxy",
}
FORBIDDEN_BASENAMES = {
    ".env",
    ".deploy_key",
    "sa_gsheet.json",
    "service-account.json",
    "proxies.txt",
    "proxies_cian.txt",
    "proxies_torgi.txt",
}


def tracked_files() -> list[Path]:
    # Keep the scanner limited to the current committed surface: git ls-files.
    result = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    return [ROOT / raw.decode() for raw in result.stdout.split(b"\0") if raw]


def main() -> int:
    violations: list[str] = []
    private_key_marker = "-----BEGIN " + "PRIVATE KEY-----"
    telegram_token = re.compile(r"(?<![A-Za-z0-9])\d{8,12}:[A-Za-z0-9_-]{30,}")

    for path in tracked_files():
        relative = path.relative_to(ROOT)
        if path.name in FORBIDDEN_BASENAMES or path.suffix == ".session":
            violations.append(f"forbidden tracked runtime file: {relative}")
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        if private_key_marker in content:
            violations.append(f"private key marker: {relative}")
        if telegram_token.search(content):
            violations.append(f"Telegram token-shaped value: {relative}")

    config_path = ROOT / "config.yaml"
    if config_path in tracked_files():
        config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        for key in sorted(SENSITIVE_CONFIG_KEYS):
            value = config.get(key)
            if value is not None and str(value).strip():
                violations.append(f"populated sensitive config key: config.yaml:{key}")

    if violations:
        print("tracked secret scan failed:", file=sys.stderr)
        for violation in sorted(set(violations)):
            print(f"- {violation}", file=sys.stderr)
        return 1
    print("tracked secret scan: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
