import json
import os
import subprocess
from contextlib import ExitStack, closing
from importlib.metadata import version
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import UUID, uuid4

import pytest

TRINO_URL = "http://localhost:8080"
REST_CATALOG_URL = "http://localhost:8181/catalog"
WAREHOUSE = "discovery"
CATALOG = "lakehouse"
WRITER = "fixture_writer"
READER = "discovery_reader"
EXPECTED_ROWS = [[1, "alpha"], [2, "beta"]]


def _docker_output(*args: str) -> str:
    return subprocess.check_output(["docker", *args], text=True, timeout=10).strip()


def _trino_health(evidence) -> None:
    containers = _docker_output(
        "ps",
        "--filter",
        "label=com.docker.compose.service=trino",
        "--filter",
        "publish=8080",
        "--quiet",
    ).splitlines()
    evidence.check("published Compose Trino container count", 1, len(containers))
    observed = _docker_output(
        "inspect",
        "--format",
        "{{.State.Health.Status}} {{.Config.Image}} {{.Image}}",
        containers[0],
    ).split()
    assert len(observed) == 3, observed
    health, image, image_id = observed
    evidence.record(trino_image=image, trino_image_id=image_id)
    evidence.check("Trino container health", "healthy", health)
    evidence.check("Trino configured image", "trinodb/trino:483", image)
    digests = json.loads(
        _docker_output(
            "image",
            "inspect",
            "--format",
            "{{json .RepoDigests}}",
            image_id,
        )
    )
    evidence.record(trino_repo_digests=digests)

    with urlopen(f"{TRINO_URL}/v1/info", timeout=5) as response:
        evidence.check("Trino info HTTP status", 200, response.status)
        info = json.load(response)
    evidence.check("Trino has finished startup", False, info["starting"])


def _query(cursor, statement: str, query_ids: dict[str, str], action: str) -> list:
    rows = cursor.execute(statement).fetchall()
    query_id = cursor.stats["queryId"]
    assert query_id
    query_ids[action] = query_id
    return rows


def _metadata(load_catalog, schema: str, table: str) -> dict:
    catalog = load_catalog(
        WAREHOUSE, type="rest", uri=REST_CATALOG_URL, warehouse=WAREHOUSE
    )
    iceberg_table = catalog.load_table((schema, table))
    snapshot = iceberg_table.current_snapshot()
    assert snapshot is not None
    location = iceberg_table.metadata_location
    assert location
    s3_url = urlsplit(location)
    assert s3_url.scheme == "s3" and s3_url.hostname == "discovery-test"
    assert not (s3_url.username or s3_url.password or s3_url.query)
    table_uuid = str(iceberg_table.metadata.table_uuid)
    assert UUID(table_uuid).int != 0
    return {
        "metadata_location": location,
        "table_uuid": table_uuid,
        "snapshot_id": snapshot.snapshot_id,
        "format_version": iceberg_table.metadata.format_version,
    }


def _expect_permission_denied(
    cursor, error_type, statement: str, evidence, query_ids, action: str
) -> None:
    with pytest.raises(error_type) as rejection:
        cursor.execute(statement).fetchall()
    error = rejection.value
    assert error.query_id
    query_ids[action] = error.query_id
    evidence.check(action, "PERMISSION_DENIED", error.error_name)


def test_trino_writer_and_discovery_reader_share_iceberg_tables(evidence) -> None:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1", (
        "M06 requires DISCOVERY_ACCEPTANCE=1 and a running, bootstrapped Docker stack"
    )

    import trino
    from pyiceberg.catalog import load_catalog
    from trino.exceptions import TrinoUserError

    token = uuid4().hex
    extra_schema = f"m06_{token}"
    table = f"fixture_{token}"
    forbidden_table = f"reader_{token}"
    forbidden_schema = f"reader_{token}"
    schemas = ("demo", extra_schema)
    query_ids: dict[str, str] = {}
    metadata_before: dict[str, dict] = {}
    metadata_after: dict[str, dict] = {}
    rows_before: dict[str, list] = {}
    rows_after: dict[str, list] = {}
    file_formats: dict[str, list[str]] = {}

    evidence.record(
        trino_endpoint=TRINO_URL,
        rest_catalog_endpoint=REST_CATALOG_URL,
        warehouse=WAREHOUSE,
        trino_python_version=version("trino"),
        pyiceberg_version=version("pyiceberg"),
        sql_users=[WRITER, READER],
        fixture_identities=[f"{CATALOG}.{schema}.{table}" for schema in schemas],
    )
    _trino_health(evidence)

    with ExitStack() as resources:
        writer = resources.enter_context(
            closing(
                trino.dbapi.connect(
                    host="localhost",
                    port=8080,
                    user=WRITER,
                    request_timeout=10,
                    max_attempts=1,
                )
            )
        ).cursor()
        reader = resources.enter_context(
            closing(
                trino.dbapi.connect(
                    host="localhost",
                    port=8080,
                    user=READER,
                    request_timeout=10,
                    max_attempts=1,
                )
            )
        ).cursor()
        cleanup = resources.enter_context(ExitStack())
        try:
            sql_version = _query(reader, "SELECT version()", query_ids, "Trino version")
            evidence.record(trino_version=sql_version)
            evidence.check("Trino SQL version", [["483"]], sql_version)
            namespaces = _query(
                reader, f"SHOW SCHEMAS FROM {CATALOG}", query_ids, "bootstrap schemas"
            )
            evidence.check(
                "bootstrap schema demo visible", True, ["demo"] in namespaces
            )

            _query(
                writer,
                f"CREATE SCHEMA {CATALOG}.{extra_schema}",
                query_ids,
                "create temporary schema",
            )
            cleanup.callback(
                _query,
                writer,
                f"DROP SCHEMA IF EXISTS {CATALOG}.{extra_schema}",
                query_ids,
                "drop temporary schema",
            )
            namespaces = _query(
                reader, f"SHOW SCHEMAS FROM {CATALOG}", query_ids, "updated schemas"
            )
            evidence.check(
                "new schema visible to discovery reader",
                True,
                [extra_schema] in namespaces,
            )

            for schema in schemas:
                name = f"{CATALOG}.{schema}.{table}"
                _query(
                    writer,
                    f"CREATE TABLE {name} (id INTEGER, label VARCHAR) "
                    "WITH (format = 'PARQUET', format_version = 2)",
                    query_ids,
                    f"create {schema} fixture",
                )
                cleanup.callback(
                    _query,
                    writer,
                    f"DROP TABLE IF EXISTS {name}",
                    query_ids,
                    f"drop {schema} fixture",
                )
                _query(
                    writer,
                    f"INSERT INTO {name} VALUES (2, 'beta'), (1, 'alpha')",
                    query_ids,
                    f"insert {schema} fixture rows",
                )
                select = f"SELECT id, label FROM {name} ORDER BY id"
                rows_before[schema] = _query(
                    reader, select, query_ids, f"read {schema} fixture rows"
                )
                evidence.check(
                    f"{schema} fixture rows", EXPECTED_ROWS, rows_before[schema]
                )
                metadata_before[schema] = _metadata(load_catalog, schema, table)
                evidence.check(
                    f"{schema} Iceberg format version",
                    2,
                    metadata_before[schema]["format_version"],
                )
                files = _query(
                    reader,
                    f'SELECT file_format FROM {CATALOG}.{schema}."{table}$files"',
                    query_ids,
                    f"read {schema} data files",
                )
                file_formats[schema] = [row[0] for row in files]
                evidence.check(
                    f"{schema} data files have Parquet format",
                    ["PARQUET"],
                    sorted(set(file_formats[schema])),
                )

                reader_created_table = f"{CATALOG}.{schema}.{forbidden_table}"
                cleanup.callback(
                    _query,
                    writer,
                    f"DROP TABLE IF EXISTS {reader_created_table}",
                    query_ids,
                    f"clean up unexpected {schema} reader table",
                )
                for operation, statement in (
                    ("INSERT", f"INSERT INTO {name} VALUES (3, 'forbidden')"),
                    ("DROP TABLE", f"DROP TABLE {name}"),
                    (
                        "CREATE TABLE",
                        f"CREATE TABLE {reader_created_table} (id INTEGER)",
                    ),
                ):
                    _expect_permission_denied(
                        reader,
                        TrinoUserError,
                        statement,
                        evidence,
                        query_ids,
                        f"reader denied {operation} in {schema}",
                    )

            reader_created_schema = f"{CATALOG}.{forbidden_schema}"
            cleanup.callback(
                _query,
                writer,
                f"DROP SCHEMA IF EXISTS {reader_created_schema}",
                query_ids,
                "clean up unexpected reader schema",
            )
            _expect_permission_denied(
                reader,
                TrinoUserError,
                f"CREATE SCHEMA {reader_created_schema}",
                evidence,
                query_ids,
                "reader denied CREATE SCHEMA",
            )
            for schema in schemas:
                name = f"{CATALOG}.{schema}.{table}"
                rows_after[schema] = _query(
                    reader,
                    f"SELECT id, label FROM {name} ORDER BY id",
                    query_ids,
                    f"read {schema} fixture rows after refusals",
                )
                evidence.check(
                    f"{schema} rows after refusals", EXPECTED_ROWS, rows_after[schema]
                )
                metadata_after[schema] = _metadata(load_catalog, schema, table)
                evidence.check(
                    f"{schema} Iceberg metadata after refusals",
                    metadata_before[schema],
                    metadata_after[schema],
                )
        finally:
            try:
                cleanup.close()
            finally:
                evidence.record(
                    query_ids=query_ids,
                    rows_before=rows_before,
                    rows_after=rows_after,
                    file_formats=file_formats,
                    metadata_before=metadata_before,
                    metadata_after=metadata_after,
                    snapshot_ids=[
                        metadata["snapshot_id"] for metadata in metadata_before.values()
                    ],
                )


@pytest.mark.parametrize(
    ("response", "curl_status", "healthy"),
    [
        pytest.param('{"starting": true}', 0, False, id="starting"),
        pytest.param('{"starting": false}', 0, True, id="ready"),
        pytest.param(
            '{"nodeVersion": {"version": "483"}}', 0, False, id="missing-flag"
        ),
        pytest.param('{"starting": false}', 22, False, id="http-error"),
    ],
)
def test_trino_configured_healthcheck_observes_startup_state(
    response: str, curl_status: int, healthy: bool, evidence
) -> None:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1"
    root = Path(__file__).resolve().parents[2]
    config = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            os.devnull,
            "-f",
            "compose.trino.yaml",
            "config",
            "--format",
            "json",
        ],
        cwd=root,
        env=os.environ.copy()
        | {
            "S3_ACCESS_KEY": "healthcheck-fixture",
            "S3_SECRET_KEY": "healthcheck-fixture",
        },
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )
    service = json.loads(config.stdout)["services"]["trino"]
    command = service["healthcheck"]["test"]
    assert command[0] == "CMD"
    # Substitute only the HTTP boundary; execute the configured image's real checker.
    shim_setup = """set -eu
mkdir -p /tmp/healthcheck-bin
cat > /tmp/healthcheck-bin/curl <<'SHIM'
#!/bin/bash
printf '%s\\n' "$HEALTHCHECK_RESPONSE"
exit "$HEALTHCHECK_CURL_STATUS"
SHIM
chmod +x /tmp/healthcheck-bin/curl
export PATH="/tmp/healthcheck-bin:$PATH"
exec "$@"
"""

    checked = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--pull",
            "never",
            "--env",
            f"HEALTHCHECK_RESPONSE={response}",
            "--env",
            f"HEALTHCHECK_CURL_STATUS={curl_status}",
            "--entrypoint",
            "/bin/bash",
            service["image"],
            "-c",
            shim_setup,
            "healthcheck-fixture",
            *command[1:],
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert checked.returncode not in (125, 126, 127), checked.stderr
    evidence.record(
        healthcheck_command=command,
        controlled_response=response,
        curl_status=curl_status,
        checker_exit_code=checked.returncode,
    )
    evidence.check("startup-aware healthcheck result", healthy, checked.returncode == 0)
