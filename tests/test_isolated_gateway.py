import os
import subprocess
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
GATEWAY = PROJECT_ROOT / "deploy" / "isolated_gateway.sh"
BOOTSTRAP = PROJECT_ROOT / "deploy" / "bootstrap_isolated_namespace.sh"
NAMESPACE = "sidnevart-cre-prod"


def _bootstrap_minimum(home: Path) -> None:
    root = home / ".local" / "share" / NAMESPACE
    config = home / ".config" / NAMESPACE
    (config / "google-auth").mkdir(parents=True)
    root.mkdir(parents=True)
    (root / ".namespace-id").write_text(
        "commercial-real-estate-analysis:sidnevart-cre-prod:v1\n",
        encoding="utf-8",
    )
    (root / "docker-compose.prod.yml").write_text("services: {}\n", encoding="utf-8")
    (config / "runtime.env").write_text("LOCAL_MODE=false\n", encoding="utf-8")
    (config / "google-auth" / "sa_gsheet.json").write_text("{}\n", encoding="utf-8")


def test_gateway_rejects_arbitrary_command_without_executing_it(tmp_path):
    _bootstrap_minimum(tmp_path)
    marker = tmp_path / "must-not-exist"
    env = {**os.environ, "HOME": str(tmp_path), "SSH_ORIGINAL_COMMAND": f"touch {marker}"}

    result = subprocess.run(["bash", str(GATEWAY)], env=env, capture_output=True, text=True)

    assert result.returncode == 64
    assert "allowed commands" in result.stderr
    assert not marker.exists()


def test_gateway_rejects_namespace_without_its_sentinel(tmp_path):
    root = tmp_path / ".local" / "share" / NAMESPACE
    root.mkdir(parents=True)
    env = {**os.environ, "HOME": str(tmp_path), "SSH_ORIGINAL_COMMAND": "status"}

    result = subprocess.run(["bash", str(GATEWAY)], env=env, capture_output=True, text=True)

    assert result.returncode == 64
    assert "sentinel" in result.stderr


def test_bootstrap_refuses_to_adopt_an_existing_unmarked_directory(tmp_path):
    root = tmp_path / ".local" / "share" / NAMESPACE
    root.mkdir(parents=True)
    marker = root / "foreign-file"
    marker.write_text("leave me alone\n", encoding="utf-8")

    result = subprocess.run(
        ["bash", str(BOOTSTRAP)],
        env={**os.environ, "HOME": str(tmp_path)},
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1
    assert marker.read_text(encoding="utf-8") == "leave me alone\n"
    assert not (root / ".namespace-id").exists()
