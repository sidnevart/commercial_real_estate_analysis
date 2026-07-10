import os
import subprocess
import sys
from pathlib import Path


def test_format_table_import_does_not_require_production_credentials_in_local_mode():
    root = Path(__file__).resolve().parents[1]
    env = {
        **os.environ,
        "LOCAL_MODE": "true",
        "GSHEET_CREDS_PATH": str(root / "missing-test-service-account.json"),
        "PYTHONPATH": str(root),
    }
    result = subprocess.run(
        [sys.executable, "-c", "import parser.format_table"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
