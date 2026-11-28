import json
import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TRINO_COMPOSE = "compose.trino.yaml"
STACK_FILES = ("compose.storage.yaml", "compose.catalog.yaml", TRINO_COMPOSE)
STORAGE_IDENTITIES = {
    "S3_ACCESS_KEY": "m06-fixture-writer",
    "S3_SECRET_KEY": "m06-fixture-writer-secret",
    "S3_READER_ACCESS_KEY": "m06-discovery-reader",
    "S3_READER_SECRET_KEY": "m06-discovery-reader-secret",
}


CATALOG_SETTINGS = {
    "CATALOG_DB_ADMIN_PASSWORD": "m06-admin-password",
    "CATALOG_DB_PASSWORD": "m06-catalog-password",
    "CATALOG_PG_ENCRYPTION_KEY": "m06-catalog-encryption-key",
}


def _compose_config(
    files: tuple[str, ...], environment: dict[str, str], *flags: str
) -> subprocess.CompletedProcess[str]:
    for filename in files:
        assert (ROOT / filename).is_file(), filename
    compose = ["docker", "compose", "--env-file", os.devnull]
    for filename in files:
        compose.extend(("-f", filename))
    return subprocess.run(
        [*compose, "config", *flags],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )


def test_trino_compose_exposes_loopback_port_and_passes_writer_identity() -> None:
    environment = os.environ.copy() | STORAGE_IDENTITIES

    config = _compose_config((TRINO_COMPOSE,), environment, "--format", "json")

    assert config.returncode == 0, config.stderr
    service = json.loads(config.stdout)["services"]["trino"]
    assert service["image"] == "trinodb/trino:483"
    (sql_port,) = service["ports"]
    assert sql_port["host_ip"] == "127.0.0.1"
    assert (int(sql_port["published"]), int(sql_port["target"])) == (8080, 8080)
    for name in ("S3_ACCESS_KEY", "S3_SECRET_KEY"):
        assert service["environment"][name] == STORAGE_IDENTITIES[name]


def test_trino_compose_can_merge_with_storage_and_catalog() -> None:
    environment = os.environ.copy() | STORAGE_IDENTITIES | CATALOG_SETTINGS

    config = _compose_config(STACK_FILES, environment, "--quiet")

    assert config.returncode == 0, config.stderr


@pytest.mark.parametrize("name", ("S3_ACCESS_KEY", "S3_SECRET_KEY"))
def test_trino_compose_rejects_missing_writer_identity(name: str) -> None:
    environment = os.environ.copy() | STORAGE_IDENTITIES
    del environment[name]

    config = _compose_config((TRINO_COMPOSE,), environment, "--quiet")

    assert config.returncode != 0
    assert name in config.stderr


def test_trino_catalog_uses_rest_and_environment_credentials() -> None:
    path = ROOT / "deploy/trino/catalog/lakehouse.properties"
    assert path.is_file()
    properties = {}
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        name, value = line.split("=", maxsplit=1)
        properties[name.strip()] = value.strip()
    expected = {
        "connector.name": "iceberg",
        "iceberg.catalog.type": "rest",
        "iceberg.rest-catalog.uri": "http://lakekeeper:8181/catalog",
        "iceberg.rest-catalog.warehouse": "discovery",
        "iceberg.rest-catalog.security": "NONE",
        "iceberg.rest-catalog.vended-credentials-enabled": "false",
        "iceberg.security": "SYSTEM",
        "fs.s3.enabled": "true",
        "s3.endpoint": "http://storage:8333",
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
        "s3.aws-access-key": "${ENV:S3_ACCESS_KEY}",
        "s3.aws-secret-key": "${ENV:S3_SECRET_KEY}",
    }
    assert {name: properties.get(name) for name in expected} == expected


def test_trino_healthcheck_requires_finished_startup_with_bounded_timeout() -> None:
    environment = os.environ.copy() | STORAGE_IDENTITIES

    config = _compose_config((TRINO_COMPOSE,), environment, "--format", "json")

    assert config.returncode == 0, config.stderr
    healthcheck = json.loads(config.stdout)["services"]["trino"]["healthcheck"]
    assert healthcheck["test"] == ["CMD", "/usr/lib/trino/bin/health-check"]
    assert healthcheck["timeout"] == "5s"
