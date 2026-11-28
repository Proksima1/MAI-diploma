import json
import os
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "compose.storage.yaml"
ENV_EXAMPLE = ROOT / ".env.storage.example"
BOOTSTRAP = ROOT / "deploy/storage/bootstrap.sh"
BUCKET = "discovery-test"
FAKE_CREDENTIALS = {
    "S3_ACCESS_KEY": "m04-fake-writer",
    "S3_SECRET_KEY": "m04-fake-writer-secret",
    "S3_READER_ACCESS_KEY": "m04-fake-reader",
    "S3_READER_SECRET_KEY": "m04-fake-reader-secret",
}


@pytest.fixture
def storage_env(tmp_path: Path) -> dict[str, str]:
    # The stub leaves bootstrap responsible for credential validation and config generation.
    weed = tmp_path / "weed"
    weed.write_text('#!/bin/sh\ntouch "$S3_DATA_DIR/weed-started"\n')
    weed.chmod(0o755)
    return {
        **FAKE_CREDENTIALS,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "S3_DATA_DIR": str(tmp_path),
    }


def _run_bootstrap(storage_env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["sh", str(BOOTSTRAP)],
        cwd=ROOT,
        env=storage_env,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )


def test_storage_compose_declares_local_port_volume_and_healthcheck() -> None:
    assert COMPOSE_FILE.is_file()
    assert ENV_EXAMPLE.is_file()
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in FAKE_CREDENTIALS
    }
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_EXAMPLE),
            "-f",
            str(COMPOSE_FILE),
            "config",
            "--format",
            "json",
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )

    assert result.returncode == 0
    config = json.loads(result.stdout)
    storage = config["services"]["storage"]
    assert storage["image"] == "chrislusf/seaweedfs:4.36"
    assert len(storage["ports"]) == 1
    port = storage["ports"][0]
    assert port["host_ip"] in {"127.0.0.1", "::1"}
    assert (int(port["target"]), int(port["published"])) == (8333, 8333)
    assert any(
        mount["type"] == "volume"
        and mount["source"] in config["volumes"]
        and mount["target"] == "/data"
        for mount in storage["volumes"]
    )
    assert storage["healthcheck"]["test"][0] in {"CMD", "CMD-SHELL"}
    assert not storage["healthcheck"].get("disable", False)
    environment = storage["environment"]
    assert all(environment[name] for name in FAKE_CREDENTIALS)
    assert environment["S3_ACCESS_KEY"] != environment["S3_READER_ACCESS_KEY"]
    assert not {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} & environment.keys()


def test_local_storage_env_file_is_ignored() -> None:
    result = subprocess.run(
        ["git", "check-ignore", "--quiet", ".env.storage"],
        cwd=ROOT,
        check=False,
        timeout=5,
    )

    assert result.returncode == 0


def test_storage_bootstrap_has_valid_shell_syntax() -> None:
    assert BOOTSTRAP.is_file()

    result = subprocess.run(
        ["sh", "-n", str(BOOTSTRAP)], cwd=ROOT, timeout=5, check=False
    )

    assert result.returncode == 0


def test_bootstrap_generates_private_bucket_scoped_credentials(
    storage_env: dict[str, str],
    tmp_path: Path,
) -> None:
    assert BOOTSTRAP.is_file()

    result = _run_bootstrap(storage_env)

    assert result.returncode == 0
    assert (tmp_path / "weed-started").is_file()
    (identities_file,) = tmp_path.rglob("*.json")
    assert stat.S_IMODE(identities_file.stat().st_mode) & 0o077 == 0
    identities = json.loads(identities_file.read_text())["identities"]
    assert len(identities) == 2
    roles = {
        (
            credential["accessKey"],
            credential["secretKey"],
        ): set(identity["actions"])
        for identity in identities
        for credential in identity["credentials"]
    }
    assert roles == {
        (FAKE_CREDENTIALS["S3_ACCESS_KEY"], FAKE_CREDENTIALS["S3_SECRET_KEY"]): {
            f"Read:{BUCKET}",
            f"List:{BUCKET}",
            f"Write:{BUCKET}",
        },
        (
            FAKE_CREDENTIALS["S3_READER_ACCESS_KEY"],
            FAKE_CREDENTIALS["S3_READER_SECRET_KEY"],
        ): {
            f"Read:{BUCKET}",
            f"List:{BUCKET}",
        },
    }
    assert not any(
        value in result.stdout + result.stderr for value in FAKE_CREDENTIALS.values()
    )


@pytest.mark.parametrize("name", FAKE_CREDENTIALS)
@pytest.mark.parametrize("empty", [True, False], ids=["empty", "unset"])
def test_bootstrap_rejects_missing_credentials_before_start(
    storage_env: dict[str, str],
    tmp_path: Path,
    name: str,
    empty: bool,
) -> None:
    assert BOOTSTRAP.is_file()
    storage_env.pop(name)
    if empty:
        storage_env[name] = ""

    result = _run_bootstrap(storage_env)

    assert result.returncode != 0
    assert name in result.stderr
    assert not any(
        value in result.stdout + result.stderr for value in FAKE_CREDENTIALS.values()
    )
    assert not (tmp_path / "weed-started").exists()


def test_bootstrap_rejects_duplicate_access_keys_before_start(
    storage_env: dict[str, str],
    tmp_path: Path,
) -> None:
    assert BOOTSTRAP.is_file()
    storage_env["S3_READER_ACCESS_KEY"] = storage_env["S3_ACCESS_KEY"]

    result = _run_bootstrap(storage_env)

    assert result.returncode != 0
    assert "S3_READER_ACCESS_KEY" in result.stderr
    assert not any(
        value in result.stdout + result.stderr for value in FAKE_CREDENTIALS.values()
    )
    assert not (tmp_path / "weed-started").exists()
