import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2]
DATABASE_URL_VAR = "DISCOVERY_DATABASE_URL"
SERVICE = "discovery-db"
REVISION = "0001_registry"


def _run(
    command: list[str], env: dict[str, str], timeout: int = 45
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def _require_success(process: subprocess.CompletedProcess[str], step: str) -> None:
    if process.returncode != 0:
        pytest.fail(f"{step} failed with exit code {process.returncode}", pytrace=False)


def _compose_health(
    compose: list[str], env: dict[str, str], evidence: Any, action: str
) -> str:
    status = _run([*compose, "ps", "--format", "json", SERVICE], env)
    _require_success(status, "Compose service status")
    entry = json.loads(status.stdout.splitlines()[0])
    if isinstance(entry, list):
        entry = entry[0]
    evidence.check(action, "healthy", entry.get("Health"))
    assert entry.get("Health") == "healthy"
    return str(entry["ID"])


def _registry_snapshot(engine: Any) -> dict[str, Any]:
    with engine.connect() as connection:
        return {
            "revision": connection.exec_driver_sql(
                "SELECT version_num FROM alembic_version"
            ).scalar_one(),
            "assets": [
                list(row)
                for row in connection.exec_driver_sql(
                    "SELECT catalog_id, table_uuid::text, fqn FROM assets "
                    "ORDER BY catalog_id, table_uuid"
                )
            ],
        }


def test_postgresql_registry_survives_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, evidence: Any
) -> None:
    password = f"m03@{uuid4().hex}:/%"
    wrong_password = f"m03@{uuid4().hex}:/%"
    project_name = f"m03-{uuid4().hex[:12]}"
    env_file = tmp_path / "discovery.env"
    env_file.touch(mode=0o600)
    env_file.write_text(f"DISCOVERY_DB_PASSWORD='{password}'\n", encoding="utf-8")
    override = tmp_path / "publish.yaml"
    override.write_text(
        'services:\n  discovery-db:\n    ports: !override\n      - "127.0.0.1::5432"\n',
        encoding="utf-8",
    )
    compose = [
        "docker",
        "compose",
        "--project-name",
        project_name,
        "--env-file",
        str(env_file),
        "-f",
        "compose.discovery.yaml",
        "-f",
        str(override),
    ]
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPOSE_", "DISCOVERY_"))
    }
    upgrade = [sys.executable, "-m", "alembic", "upgrade", REVISION]

    daemon = _run(["docker", "version", "--format", "{{.Server.Version}}"], env)
    server_version = daemon.stdout.strip()
    has_server_version = server_version not in {"", "<no value>"}
    evidence.check(
        "Docker daemon access (docker version)",
        {"exit_code": 0, "server_version_reported": True},
        {"exit_code": daemon.returncode, "server_version_reported": has_server_version},
    )
    _require_success(daemon, "Docker daemon access (docker version)")
    assert has_server_version, "Docker did not report a server version"

    from psycopg import OperationalError, connect
    from sqlalchemy.exc import IntegrityError

    from discovery.contracts import TableIdentity
    from discovery.db import AssetRepository, create_discovery_engine

    try:
        _require_success(
            _run(
                [*compose, "up", "-d", "--wait", "--wait-timeout", "120"],
                env,
                timeout=180,
            ),
            "Starting isolated PostgreSQL",
        )
        container_id = _compose_health(
            compose, env, evidence, "PostgreSQL after startup"
        )
        published = _run([*compose, "port", SERVICE, "5432"], env)
        _require_success(published, "Reading PostgreSQL address")
        host, _, port = published.stdout.strip().rpartition(":")
        assert host == "127.0.0.1"
        encoded_password = quote(password, safe="")
        database_url = (
            f"postgresql+psycopg://discovery:{encoded_password}@{host}:{port}/discovery"
        )
        env[DATABASE_URL_VAR] = database_url
        monkeypatch.setenv(DATABASE_URL_VAR, database_url)

        _require_success(_run(upgrade, env), "Initial Alembic upgrade")
        engine = create_discovery_engine()
        try:
            with engine.connect() as connection:
                role = connection.exec_driver_sql(
                    "SELECT current_user, current_database(), rolcanlogin, rolsuper, "
                    "rolcreatedb, rolcreaterole, rolreplication "
                    "FROM pg_roles WHERE rolname = current_user"
                ).one()
                version = int(
                    connection.exec_driver_sql("SHOW server_version_num").scalar_one()
                )
                tables = (
                    connection.exec_driver_sql(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                        "ORDER BY tablename"
                    )
                    .scalars()
                    .all()
                )
                database_owner = connection.exec_driver_sql(
                    "SELECT pg_get_userbyid(datdba) FROM pg_database "
                    "WHERE datname = current_database()"
                ).scalar_one()
            evidence.check("PostgreSQL major version", 17, version // 10000)
            evidence.check(
                "Application role and flags",
                ["discovery", "discovery", True, False, False, False, False],
                list(role),
            )
            evidence.check("Application database owner", "discovery", database_owner)
            evidence.check(
                "Initial public tables",
                ["alembic_version", "assets", "catalogs"],
                list(tables),
            )
            evidence.check(
                "Initial migration and empty registry",
                {"revision": REVISION, "assets": []},
                _registry_snapshot(engine),
            )

            _require_success(_run(upgrade, env), "Repeated Alembic upgrade")
            evidence.check(
                "Migration unchanged after repeated upgrade",
                {"revision": REVISION, "assets": []},
                _registry_snapshot(engine),
            )

            repository = AssetRepository(engine)
            table_uuid = uuid4()
            identity = TableIdentity(catalog_id="alpha", table_uuid=table_uuid)
            other_catalog = TableIdentity(catalog_id="beta", table_uuid=table_uuid)
            same_fqn = TableIdentity(catalog_id="alpha", table_uuid=uuid4())
            unknown_catalog = TableIdentity(catalog_id="missing", table_uuid=table_uuid)
            fqn = "analytics.orders"
            evidence.check(
                "Lookup for absent identity", None, repository.get_asset(identity)
            )
            repository.register_catalog(identity.catalog_id, "Alpha")
            repository.register_catalog(identity.catalog_id, "Alpha renamed")
            repository.register_asset(identity, fqn)
            repository.register_asset(identity, fqn)
            repository.register_asset(identity, "analytics.renamed_orders")
            repository.register_asset(same_fqn, fqn)
            repository.register_catalog(other_catalog.catalog_id, "Beta")
            repository.register_asset(other_catalog, fqn)
            with pytest.raises(IntegrityError) as failure:
                repository.register_asset(unknown_catalog, fqn)
            evidence.check(
                "Missing catalog violates foreign key",
                "23503",
                getattr(failure.value.orig, "sqlstate", None),
            )
            with engine.connect() as connection:
                catalogs = [
                    list(row)
                    for row in connection.exec_driver_sql(
                        "SELECT catalog_id, name FROM catalogs ORDER BY catalog_id"
                    )
                ]
            evidence.check(
                "Repeated catalog registration preserves the first name",
                [["alpha", "Alpha"], ["beta", "Beta"]],
                catalogs,
            )
            asset = repository.get_asset(identity)
            assert asset is not None
            evidence.check(
                "Repository returns the original asset",
                [identity.catalog_id, str(identity.table_uuid), fqn],
                [asset.identity.catalog_id, str(asset.identity.table_uuid), asset.fqn],
            )
            expected_snapshot = {
                "revision": REVISION,
                "assets": sorted(
                    [
                        ["alpha", str(table_uuid), fqn],
                        ["alpha", str(same_fqn.table_uuid), fqn],
                        ["beta", str(table_uuid), fqn],
                    ]
                ),
            }
            evidence.check(
                "SQL rows after duplicate and failed writes",
                expected_snapshot,
                _registry_snapshot(engine),
            )
        finally:
            engine.dispose()

        _require_success(
            _run([*compose, "restart", SERVICE], env),
            "Restarting PostgreSQL",
        )
        _require_success(
            _run(
                [
                    *compose,
                    "up",
                    "-d",
                    "--no-recreate",
                    "--wait",
                    "--wait-timeout",
                    "120",
                ],
                env,
                timeout=150,
            ),
            "Waiting for restarted PostgreSQL",
        )
        assert (
            _compose_health(compose, env, evidence, "PostgreSQL after restart")
            == container_id
        )
        restarted_address = _run([*compose, "port", SERVICE, "5432"], env)
        _require_success(restarted_address, "Reading restarted PostgreSQL address")
        restarted_host, _, restarted_port = restarted_address.stdout.strip().rpartition(
            ":"
        )
        assert restarted_host == host == "127.0.0.1"
        evidence.record(
            postgres_port_before_restart=int(port),
            postgres_port_after_restart=int(restarted_port),
        )
        port = restarted_port
        database_url = (
            f"postgresql+psycopg://discovery:{encoded_password}@{host}:{port}/discovery"
        )
        env[DATABASE_URL_VAR] = database_url
        monkeypatch.setenv(DATABASE_URL_VAR, database_url)
        restarted_engine = create_discovery_engine()
        try:
            evidence.check(
                "SQL rows and migration after restart",
                expected_snapshot,
                _registry_snapshot(restarted_engine),
            )
            restored_asset = AssetRepository(restarted_engine).get_asset(identity)
            assert restored_asset is not None
            assert restored_asset.identity == identity
            assert restored_asset.fqn == fqn
        finally:
            restarted_engine.dispose()

        mismatched_url = database_url.replace(
            encoded_password, quote(wrong_password, safe="")
        )
        failed_upgrade = _run(upgrade, {**env, DATABASE_URL_VAR: mismatched_url})
        diagnostic = failed_upgrade.stdout + failed_upgrade.stderr
        evidence.check(
            "Alembic rejects an invalid password", True, failed_upgrade.returncode != 0
        )
        if any(
            marker in diagnostic
            for marker in (
                password,
                wrong_password,
                encoded_password,
                quote(wrong_password, safe=""),
                "://discovery:",
            )
        ):
            pytest.fail("Alembic diagnostic disclosed credentials", pytrace=False)
        if re.search(r"connect|authenticat", diagnostic, re.IGNORECASE) is None:
            pytest.fail("Alembic did not identify the failed connection", pytrace=False)

        with pytest.raises(OperationalError) as denied:
            connect(
                host=host,
                port=int(port),
                dbname="postgres",
                user="discovery",
                password=password,
                connect_timeout=5,
            )
        evidence.check(
            "Application role cannot CONNECT to postgres",
            True,
            "permission denied for database" in str(denied.value).lower(),
        )
        service_logs = _run([*compose, "logs", "--no-color", SERVICE], env)
        _require_success(service_logs, "Reading PostgreSQL logs")
        ready_events = (service_logs.stdout + service_logs.stderr).count(
            "database system is ready to accept connections"
        )
        evidence.record(
            compose_project=project_name,
            service=SERVICE,
            readiness_log_lines=ready_events,
        )
        assert ready_events > 0
    finally:
        cleanup = _run([*compose, "down", "--volumes", "--remove-orphans"], env)
        _require_success(cleanup, "Cleaning up isolated PostgreSQL")
