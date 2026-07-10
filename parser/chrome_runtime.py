"""Shared Chrome runtime helpers.

The project has several historical driver entry points.  Keeping version and
display detection here prevents one entry point from downloading a driver for
the wrong Chrome major version while another one uses the installed version.
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Optional


def detect_chrome_major() -> Optional[int]:
    """Return the installed Chrome/Chromium major version, if detectable."""
    explicit = os.environ.get("CHROME_VERSION_MAIN", "").strip()
    if explicit:
        try:
            return int(explicit)
        except ValueError:
            pass

    commands = [
        ["google-chrome", "--version"],
        ["google-chrome-stable", "--version"],
        ["chromium-browser", "--version"],
        ["chromium", "--version"],
        ["/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "--version"],
    ]
    for command in commands:
        try:
            output = subprocess.check_output(
                command,
                stderr=subprocess.DEVNULL,
                timeout=5,
            ).decode("utf-8", errors="ignore")
        except (OSError, subprocess.SubprocessError):
            continue
        match = re.search(r"\b(\d+)\.\d+\.\d+\.\d+\b", output)
        if match:
            return int(match.group(1))
    return None


def display_available(display: str = "") -> bool:
    """Whether a non-headless Chrome can use the requested display."""
    value = (display or os.environ.get("DISPLAY", "")).strip()
    if not value:
        return False
    if value.startswith(":"):
        number = value[1:].split(".", 1)[0]
        if number.isdigit():
            return Path(f"/tmp/.X11-unix/X{number}").exists()
    # macOS/Windows display managers do not expose an X11 socket.
    return True


def should_use_headless() -> bool:
    """Honor CIAN_HEADLESS, falling back safely when Xvfb is absent."""
    requested = os.environ.get("CIAN_HEADLESS", "false").strip().lower()
    if requested not in {"", "0", "false", "no", "off"}:
        return True
    # macOS Chrome uses the native WindowServer, not an X11 DISPLAY.  Treating
    # a missing DISPLAY as an absent desktop here would silently force the
    # exact headless mode that used to work less reliably for this project.
    if sys.platform == "darwin" and not os.environ.get("DISPLAY", "").strip():
        return False
    return not display_available(os.environ.get("DISPLAY", ":99"))
