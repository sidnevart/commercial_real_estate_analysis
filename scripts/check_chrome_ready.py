#!/usr/bin/env python3
"""Run a Chrome/CIAN readiness check behind a hard process boundary."""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from typing import Sequence

# Worker-сабпроцесс исполняет этот же файл (--worker) с scripts/ в sys.path[0],
# но без корня проекта — иначе `from parser.chrome_singleton import ...` падает с
# ModuleNotFoundError и probe ложно рапортует startup_error. Добавляем корень проекта.
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)


RESULT_PREFIX = "CHROME_PROBE_RESULT="
VALID_STATUSES = {"ready", "startup_error", "cian_blocked", "timeout"}
EXIT_CODES = {
    "ready": 0,
    "cian_blocked": 2,
    "timeout": 3,
    "startup_error": 4,
}


@dataclass(frozen=True)
class ProbeResult:
    status: str
    duration_sec: float
    detail: str = ""


def run_probe(
    timeout_sec: float,
    command: Sequence[str] | None = None,
) -> ProbeResult:
    """Run one readiness worker and terminate its whole process group on timeout."""
    worker_command = list(command or (sys.executable, __file__, "--worker"))
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="chrome-probe-") as profile_dir:
        worker_env = os.environ.copy()
        worker_env["CIAN_CHROME_PROFILE_DIR"] = profile_dir
        process = subprocess.Popen(
            worker_command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
            env=worker_env,
        )

        try:
            output, _ = process.communicate(timeout=timeout_sec)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            return ProbeResult(
                status="timeout",
                duration_sec=time.monotonic() - started,
            )

        for line in reversed(output.splitlines()):
            if not line.startswith(RESULT_PREFIX):
                continue
            try:
                payload = json.loads(line.removeprefix(RESULT_PREFIX))
            except (json.JSONDecodeError, TypeError):
                break
            status = str(payload.get("status", ""))
            if status not in VALID_STATUSES:
                break
            return ProbeResult(
                status=status,
                duration_sec=time.monotonic() - started,
                detail=str(payload.get("detail", ""))[:160],
            )

        return ProbeResult(
            status="startup_error",
            duration_sec=time.monotonic() - started,
            detail=f"worker_exit_{process.returncode}",
        )


def _emit_worker_result(status: str, detail: str) -> int:
    print(
        RESULT_PREFIX
        + json.dumps(
            {"status": status, "detail": detail},
            ensure_ascii=True,
            separators=(",", ":"),
        ),
        flush=True,
    )
    return EXIT_CODES[status]


def _worker_main() -> int:
    from parser.chrome_singleton import ChromeSingleton, CianAccessBlockedError

    chrome = ChromeSingleton()
    try:
        driver = chrome.get_driver()
        browser_version = str(
            getattr(driver, "capabilities", {}).get("browserVersion", "unknown")
        )
        return _emit_worker_result("ready", f"browser_version={browser_version}")
    except CianAccessBlockedError:
        return _emit_worker_result("cian_blocked", "cian_access_blocked")
    except Exception as exc:
        return _emit_worker_result("startup_error", type(exc).__name__)
    finally:
        chrome.quit()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Bounded readiness check for Chrome and the direct CIAN route"
    )
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.worker:
        return _worker_main()

    result = run_probe(timeout_sec=args.timeout)
    print(
        json.dumps(
            {
                "status": result.status,
                "duration_sec": round(result.duration_sec, 2),
                "detail": result.detail,
            },
            ensure_ascii=True,
            separators=(",", ":"),
        )
    )
    return EXIT_CODES[result.status]


if __name__ == "__main__":
    raise SystemExit(main())
