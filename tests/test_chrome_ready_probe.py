import os
import sys
import time
from pathlib import Path


def test_probe_timeout_kills_worker_process_group(tmp_path):
    from scripts.check_chrome_ready import run_probe

    pid_file = tmp_path / "worker.pid"
    command = [
        sys.executable,
        "-c",
        (
            "import os, time; "
            f"open({str(pid_file)!r}, 'w').write(str(os.getpid())); "
            "time.sleep(30)"
        ),
    ]

    started = time.monotonic()
    result = run_probe(timeout_sec=0.5, command=command)

    assert result.status == "timeout"
    assert time.monotonic() - started < 3
    worker_pid = int(pid_file.read_text(encoding="utf-8"))
    try:
        os.kill(worker_pid, 0)
    except ProcessLookupError:
        pass
    else:
        raise AssertionError(f"probe worker {worker_pid} survived timeout")


def test_probe_returns_structured_worker_result():
    from scripts.check_chrome_ready import run_probe

    command = [
        sys.executable,
        "-c",
        (
            "print('CHROME_PROBE_RESULT='"
            "+'{\"status\":\"ready\",\"detail\":\"chrome_started\"}')"
        ),
    ]

    result = run_probe(timeout_sec=2, command=command)

    assert result.status == "ready"
    assert result.detail == "chrome_started"


def test_probe_uses_disposable_chrome_profile():
    from scripts.check_chrome_ready import run_probe

    command = [
        sys.executable,
        "-c",
        (
            "import json, os; "
            "print('CHROME_PROBE_RESULT=' + json.dumps({"
            "'status': 'ready', "
            "'detail': os.environ.get('CIAN_CHROME_PROFILE_DIR', '')"
            "}))"
        ),
    ]

    result = run_probe(timeout_sec=2, command=command)

    assert "chrome-probe-" in result.detail
    assert not Path(result.detail).exists()
