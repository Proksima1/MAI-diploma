import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Protocol
from uuid import uuid4

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
APP_PASSWORD = "metadata-test-'\"$&\\ password"
ADMIN_PASSWORD = "metadata-admin-test-password"
DISCOVERY_PASSWORD = "discovery-test-password"
SEARCH_URL = "http://127.0.0.1:9200"
SEARCH_HEALTH = "/_cluster/health?wait_for_status=yellow&timeout=3s"


class Evidence(Protocol):
    def check(self, action: str, expected: object, actual: object) -> None: ...

    def record(self, **kwargs: object) -> None: ...


class MetadataStack:
    def __init__(self, project_name: str) -> None:
        self._command = [
            "docker",
            "compose",
            "--env-file",
            os.devnull,
            "-p",
            project_name,
            "-f",
            "compose.discovery.yaml",
            "-f",
            "compose.metadata-deps.yaml",
        ]
        self._environment = os.environ | {
            "DISCOVERY_DB_PASSWORD": DISCOVERY_PASSWORD,
            "METADATA_DB_PASSWORD": APP_PASSWORD,
            "METADATA_DB_ADMIN_PASSWORD": ADMIN_PASSWORD,
            "LC_ALL": "C",
        }

    def _run(
        self, *arguments: str, password: str | None = None, timeout: int = 30
    ) -> subprocess.CompletedProcess[str]:
        environment = self._environment.copy()
        if password is not None:
            environment["PGPASSWORD"] = password
        return subprocess.run(
            [*self._command, *arguments],
            cwd=PROJECT_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )

    @contextmanager
    def running(self, evidence: Evidence) -> Iterator[None]:
        daemon = subprocess.run(
            ["docker", "version", "--format", "{{.Server.Version}}"],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )
        # Daemon diagnostics can include configured host paths or credentials.
        access_denied = any(
            message in daemon.stderr.lower()
            for message in ("permission denied", "operation not permitted")
        )
        daemon_state = "available"
        if daemon.returncode != 0 or daemon.stdout.strip() == "":
            daemon_state = "permission denied" if access_denied else "unavailable"
        evidence.check(
            "Docker daemon available for live M12", "available", daemon_state
        )
        try:
            self.wait(evidence, "initial readiness")
            yield
        finally:
            primary_error = sys.exception()
            cleanup = self._run(
                "down", "--volumes", "--remove-orphans", "--timeout", "15", timeout=90
            )
            evidence.record(compose_cleanup_exit_code=cleanup.returncode)
            if primary_error is None:
                evidence.check(
                    "remove only acceptance project resources", 0, cleanup.returncode
                )

    def wait(self, evidence: Evidence, phase: str, *services: str) -> None:
        result = self._run(
            "up", "-d", "--wait", "--wait-timeout", "180", *services, timeout=210
        )
        evidence.check(f"Compose up and wait ({phase}) exit code", 0, result.returncode)

    def service_states(self, evidence: Evidence) -> dict[str, tuple[str, str]]:
        result = self._run("ps", "--all", "--format", "json")
        evidence.check("Compose service status exit code", 0, result.returncode)
        output = result.stdout.strip()
        items = (
            json.loads(output)
            if output.startswith("[")
            else [json.loads(line) for line in output.splitlines()]
        )
        return {item["Service"]: (item["State"], item["Health"]) for item in items}

    def lifecycle(self, evidence: Evidence, command: str, *services: str) -> None:
        result = self._run(command, *services, timeout=60)
        evidence.check(f"Compose {command} exit code", 0, result.returncode)

    def app_sql(
        self, statement: str, *, password: str = APP_PASSWORD
    ) -> subprocess.CompletedProcess[str]:
        return self._run(
            "exec",
            "-T",
            "-e",
            "PGPASSWORD",
            "metadata-db",
            "psql",
            "-XAtw",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            "metadata-db",
            "-U",
            "openmetadata",
            "-d",
            "openmetadata",
            "-c",
            statement,
            password=password,
        )

    def discovery_sql(
        self, host: str, database: str
    ) -> subprocess.CompletedProcess[str]:
        return self._run(
            "exec",
            "-T",
            "-e",
            "PGPASSWORD",
            "discovery-db",
            "psql",
            "-XAtw",
            "-v",
            "ON_ERROR_STOP=1",
            "-h",
            host,
            "-U",
            "discovery",
            "-d",
            database,
            "-c",
            "SELECT current_user, current_database()",
            password=DISCOVERY_PASSWORD,
        )

    def metadata_admin_sql(self, statement: str) -> subprocess.CompletedProcess[str]:
        return self._run(
            "exec",
            "-T",
            "-e",
            "PGPASSWORD",
            "metadata-db",
            "sh",
            "-c",
            "exec psql -XAtw -v ON_ERROR_STOP=1 -h metadata-db "
            '-U "${POSTGRES_USER:-postgres}" -d postgres -c "$1"',
            "psql",
            statement,
            password=ADMIN_PASSWORD,
        )


def _check_postgres(evidence: Evidence, stack: MetadataStack) -> None:
    connection = stack.app_sql(
        "SELECT current_user, current_database(), pg_get_userbyid(datdba), "
        "current_setting('server_version_num')::integer / 10000, "
        "rolcanlogin, rolsuper, rolcreatedb, rolcreaterole "
        "FROM pg_database JOIN pg_roles ON rolname = current_user "
        "WHERE datname = current_database()"
    )
    evidence.check(
        "application database connection exit code", 0, connection.returncode
    )
    evidence.check(
        "database role, database owner, PostgreSQL major, and application privileges",
        "openmetadata|openmetadata|openmetadata|15|t|f|f|f",
        connection.stdout.strip(),
    )

    incorrect = stack.app_sql("SELECT 1", password="incorrect-test-password")
    correct = stack.app_sql("SELECT 1")
    evidence.check("incorrect password rejected", True, incorrect.returncode != 0)
    evidence.check(
        "incorrect password error identifies authentication",
        True,
        "password authentication failed" in incorrect.stderr.lower(),
    )
    evidence.check("correct password exit code", 0, correct.returncode)
    evidence.check("correct password query result", "1", correct.stdout.strip())


def _check_discovery_isolation(evidence: Evidence, stack: MetadataStack) -> None:
    own_database = stack.discovery_sql("discovery-db", "discovery")
    metadata_database = stack.discovery_sql("metadata-db", "openmetadata")
    cluster_acl = stack.metadata_admin_sql(
        "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = 'discovery'), "
        "EXISTS (SELECT FROM pg_database, "
        "aclexplode(coalesce(datacl, acldefault('d', datdba))) AS acl "
        "WHERE datname = 'openmetadata' AND acl.grantee = 0 "
        "AND acl.privilege_type = 'CONNECT')"
    )

    evidence.check(
        "discovery database connection exit code", 0, own_database.returncode
    )
    evidence.check(
        "discovery role and database",
        "discovery|discovery",
        own_database.stdout.strip(),
    )
    evidence.check(
        "metadata DB rejects the discovery login",
        True,
        metadata_database.returncode != 0,
    )
    evidence.check(
        "discovery cross-database attempt reaches metadata authentication",
        True,
        "password authentication failed" in metadata_database.stderr.lower(),
    )
    evidence.check(
        "metadata cluster privilege query exit code", 0, cluster_acl.returncode
    )
    evidence.check(
        "discovery role and PUBLIC CONNECT are absent",
        "f|f",
        cluster_acl.stdout.strip(),
    )


def _check_search_health(evidence: Evidence, client: httpx.Client, phase: str) -> None:
    response = client.get(SEARCH_HEALTH)
    evidence.check(
        f"OpenSearch health HTTP status ({phase})", 200, response.status_code
    )
    health = response.json()
    evidence.check(
        f"OpenSearch is yellow or green ({phase})",
        True,
        health["status"] in {"yellow", "green"},
    )
    evidence.check(
        f"OpenSearch health did not time out ({phase})", False, health["timed_out"]
    )


def _check_saved_data(
    evidence: Evidence,
    stack: MetadataStack,
    client: httpx.Client,
    resource: str,
    document: dict[str, str],
    phase: str,
) -> None:
    row = stack.app_sql(f"SELECT value FROM {resource}")
    evidence.check(f"metadata row query exit code ({phase})", 0, row.returncode)
    evidence.check(
        f"metadata row value ({phase})", document["value"], row.stdout.strip()
    )
    response = client.get(f"/{resource}/_doc/acceptance")
    evidence.check(
        f"OpenSearch document HTTP status ({phase})", 200, response.status_code
    )
    evidence.check(
        f"OpenSearch document value ({phase})", document, response.json()["_source"]
    )


def test_metadata_dependencies_preserve_data_and_recover_readiness(
    evidence: Evidence,
) -> None:
    run_id = uuid4().hex
    project = f"m12-{run_id}"
    resource = f"m12_{run_id}"
    document = {"value": f"probe-{run_id}"}
    stack = MetadataStack(project)
    evidence.record(compose_project=project)

    with (
        stack.running(evidence),
        httpx.Client(base_url=SEARCH_URL, timeout=5, trust_env=False) as client,
    ):
        initial_states = stack.service_states(evidence)
        for service in ("metadata-db", "search"):
            evidence.check(
                f"{service} container state",
                ("running", "healthy"),
                initial_states.get(service),
            )

        _check_postgres(evidence, stack)
        _check_discovery_isolation(evidence, stack)
        _check_search_health(evidence, client, "initial startup")
        root = client.get("/")
        evidence.check("OpenSearch version HTTP status", 200, root.status_code)
        evidence.check("OpenSearch version", "3.4.0", root.json()["version"]["number"])

        write_row = stack.app_sql(
            f"CREATE TABLE {resource} (value text NOT NULL); "
            f"INSERT INTO {resource} (value) VALUES ('{document['value']}')"
        )
        evidence.check("write PostgreSQL row exit code", 0, write_row.returncode)
        create_index = client.put(
            f"/{resource}",
            params={"wait_for_active_shards": "1", "timeout": "3s"},
            json={"settings": {"number_of_shards": 1, "number_of_replicas": 0}},
        )
        evidence.check(
            "create OpenSearch index HTTP status", 200, create_index.status_code
        )
        evidence.check(
            "OpenSearch primary shard ready",
            True,
            create_index.json()["shards_acknowledged"],
        )
        write_document = client.put(
            f"/{resource}/_doc/acceptance",
            params={"refresh": "wait_for"},
            json=document,
        )
        evidence.check(
            "write OpenSearch document HTTP status", 201, write_document.status_code
        )
        _check_saved_data(evidence, stack, client, resource, document, "before restart")

        stack.lifecycle(evidence, "restart", "metadata-db", "search")
        stack.wait(evidence, "after restart", "metadata-db", "search")
        _check_search_health(evidence, client, "after restart")
        _check_saved_data(evidence, stack, client, resource, document, "after restart")

        stack.lifecycle(evidence, "stop", "search")
        stopped_state, _ = stack.service_states(evidence)["search"]
        evidence.check("search container state while stopped", "exited", stopped_state)
        with pytest.raises(httpx.TransportError):
            client.get(SEARCH_HEALTH, timeout=1)
        evidence.check(
            "OpenSearch health endpoint unavailable while stopped", True, True
        )
        postgres_only = stack.app_sql("SELECT 1")
        evidence.check(
            "PostgreSQL query exit code while search is stopped",
            0,
            postgres_only.returncode,
        )
        evidence.check(
            "PostgreSQL query result while search is stopped",
            "1",
            postgres_only.stdout.strip(),
        )

        stack.wait(evidence, "after search recovery", "search")
        _check_search_health(evidence, client, "after search recovery")
        _check_saved_data(
            evidence, stack, client, resource, document, "after search recovery"
        )
