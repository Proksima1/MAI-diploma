import json
import os
import re
import subprocess
import sys
import traceback
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DATABASE_URL_VAR = "DISCOVERY_DATABASE_URL"
ENCODED_PASSWORD = "m03%40sample%3A%2F%25"
DECODED_PASSWORD = "m03@sample:/%"
DATABASE_URL = (
    f"postgresql+psycopg://discovery:{ENCODED_PASSWORD}@127.0.0.1:1/discovery"
)


def _check_diagnostic_for_credentials(diagnostic: str) -> None:
    if any(
        marker in diagnostic
        for marker in (ENCODED_PASSWORD, DECODED_PASSWORD, "://discovery:")
    ):
        pytest.fail("Database diagnostic disclosed credentials", pytrace=False)


@pytest.fixture
def compose_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPOSE_", "DISCOVERY_"))
    }


def test_compose_config_validates_postgresql_service(
    tmp_path: Path, compose_env: dict[str, str]
) -> None:
    env_file = tmp_path / "discovery.env"
    env_file.write_text("DISCOVERY_DB_PASSWORD=m03-compose-secret\n", encoding="utf-8")
    compose = [
        "docker",
        "compose",
        "--env-file",
        str(env_file),
        "-f",
        "compose.discovery.yaml",
    ]

    quiet = subprocess.run(
        [*compose, "config", "--quiet"],
        cwd=ROOT,
        env=compose_env,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    rendered = subprocess.run(
        [*compose, "config", "--format", "json"],
        cwd=ROOT,
        env=compose_env,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )

    assert quiet.returncode == 0, "Compose rejected valid discovery configuration"
    assert rendered.returncode == 0, "Compose could not render discovery configuration"
    config = json.loads(rendered.stdout)
    service = config["services"]["discovery-db"]
    assert re.fullmatch(
        r"(?:docker\.io/library/)?postgres:17(?:[.\-][\w.-]+)?", service["image"]
    )
    data_mounts = [
        mount
        for mount in service["volumes"]
        if mount["target"] == "/var/lib/postgresql/data"
    ]
    assert len(data_mounts) == 1
    assert data_mounts[0]["type"] == "volume"
    assert data_mounts[0]["source"] in config["volumes"]
    assert not config["volumes"][data_mounts[0]["source"]].get("external", False)
    assert len(service["ports"]) > 0
    assert all(port.get("host_ip") in {"127.0.0.1", "::1"} for port in service["ports"])
    assert len(service["healthcheck"]["test"]) > 0
    assert service["healthcheck"]["test"] != ["NONE"]


@pytest.mark.parametrize("env_contents", ["", "DISCOVERY_DB_PASSWORD=\n"])
def test_compose_rejects_missing_or_empty_password(
    tmp_path: Path, compose_env: dict[str, str], env_contents: str
) -> None:
    env_file = tmp_path / "discovery.env"
    env_file.write_text(env_contents, encoding="utf-8")

    config = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(env_file),
            "-f",
            "compose.discovery.yaml",
            "config",
            "--quiet",
        ],
        cwd=ROOT,
        env=compose_env,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )

    assert config.returncode != 0
    assert "DISCOVERY_DB_PASSWORD" in config.stderr


def test_engine_accepts_encoded_password_without_opening_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from discovery.db import create_discovery_engine

    monkeypatch.setenv(DATABASE_URL_VAR, DATABASE_URL)

    engine = create_discovery_engine()

    try:
        assert engine.dialect.name == "postgresql"
        assert engine.dialect.driver == "psycopg"
        assert engine.url.database == "discovery"
        if engine.url.password != DECODED_PASSWORD:
            pytest.fail("SQLAlchemy did not decode the URL password", pytrace=False)
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    "database_url",
    [
        pytest.param(None, id="absent"),
        pytest.param("", id="empty"),
        pytest.param(
            DATABASE_URL.replace("postgresql+psycopg", "mysql"), id="wrong-dialect"
        ),
        pytest.param(
            DATABASE_URL.replace(f":{ENCODED_PASSWORD}", ""), id="missing-password"
        ),
    ],
)
def test_engine_rejects_invalid_configuration_without_disclosing_credentials(
    monkeypatch: pytest.MonkeyPatch, database_url: str | None
) -> None:
    from discovery.db import create_discovery_engine

    if database_url is None:
        monkeypatch.delenv(DATABASE_URL_VAR, raising=False)
    else:
        monkeypatch.setenv(DATABASE_URL_VAR, database_url)

    with pytest.raises((ValueError, RuntimeError)) as failure:
        create_discovery_engine()

    assert DATABASE_URL_VAR in str(failure.value)
    _check_diagnostic_for_credentials(
        "".join(traceback.format_exception(failure.value))
    )


def test_alembic_generates_registry_ddl_without_database_connection() -> None:
    env = {**os.environ, DATABASE_URL_VAR: DATABASE_URL}

    migration = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "0001_registry", "--sql"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )

    assert migration.returncode == 0, "Alembic offline migration failed"
    _check_diagnostic_for_credentials(migration.stdout + migration.stderr)
    ddl = re.sub(r"\s+", " ", migration.stdout.lower().replace('"', ""))
    assert re.search(r"create table (?:public\.)?catalogs\s*\(", ddl)
    assert re.search(r"create table (?:public\.)?assets\s*\(", ddl)
    assert re.search(r"table_uuid uuid\b", ddl)
    assert re.search(r"primary key\s*\(catalog_id,\s*table_uuid\)", ddl)
    assert re.search(
        r"foreign key\s*\(catalog_id\) references (?:public\.)?catalogs", ddl
    )
    assert re.search(
        r"insert into (?:public\.)?alembic_version\b.*'0001_registry'", ddl
    )
