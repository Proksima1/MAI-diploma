"""Verify Iceberg v2 interoperability using the live discovery stack."""

import asyncio
import json
import os
import re
import socket
import subprocess
from contextlib import ExitStack, closing
from importlib.metadata import version
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import pytest

CATALOG = "lakehouse"
WRITER = "fixture_writer"
READER = "discovery_reader"
COLUMNS = (("id", "bigint"), ("label", "varchar"))
FIRST_ROWS = ((1, "alpha"), (2, "beta"))
SECOND_ROWS = (*FIRST_ROWS, (3, "gamma"))
TRINO_ROWS = ((10, "delta"),)
IMAGES = {
    "trino": "trinodb/trino:483",
    "lakekeeper": "quay.io/lakekeeper/catalog:v0.13.3",
    "storage": "chrislusf/seaweedfs:4.36",
    "catalog-db": "postgres:17",
}
PACKAGE_PINS = {
    "pyiceberg": "0.12.0",
    "pyarrow": "25.0.1",
    "trino": "0.339.0",
    "httpx": "0.28.1",
}


def _docker(*args):
    return subprocess.check_output(
        ("docker", *args),
        cwd=Path(__file__).resolve().parents[2],
        text=True,
        timeout=10,
        stderr=subprocess.DEVNULL,
    ).strip()


def _record_runtime(evidence, warehouse, storage_endpoint):
    installed = {package: version(package) for package in PACKAGE_PINS}
    evidence.record(installed_versions=installed)
    evidence.check("installed versions match runtime lock", PACKAGE_PINS, installed)

    images = {}
    for service, expected in IMAGES.items():
        container = _docker("compose", "ps", "--quiet", service)
        evidence.check(f"{service} has one container", 1, len(container.splitlines()))
        state = json.loads(
            _docker(
                "inspect",
                "--format",
                '{"ref":{{json .Config.Image}},"id":{{json .Image}},"running":{{json .State.Running}}}',
                container,
            )
        )
        images[service] = state
        evidence.record(deployed_images=images)
        evidence.check(f"{service} is running", True, state["running"])
        evidence.check(f"{service} image pin", expected, state["ref"])
        evidence.check(
            f"{service} immutable image ID",
            True,
            bool(re.fullmatch(r"sha256:[a-f0-9]{64}", state["id"])),
        )
        if service == "trino":
            properties = dict(
                line.split("=", 1)
                for line in _docker(
                    "exec", container, "cat", "/etc/trino/catalog/lakehouse.properties"
                ).splitlines()
                if line.startswith(("iceberg.rest-catalog.", "s3.endpoint="))
            )
            evidence.check(
                "SQL catalog warehouse",
                warehouse,
                properties["iceberg.rest-catalog.warehouse"],
            )
            evidence.check(
                "Trino uses service-side S3",
                storage_endpoint,
                properties["s3.endpoint"],
            )


def _warehouse_id(rest_url, warehouse, evidence):
    import httpx

    with httpx.Client(timeout=10, trust_env=False) as client:
        response = client.get(
            f"{rest_url.removesuffix('/catalog')}/management/v1/warehouse"
        )
        response.raise_for_status()
        matches = [
            item
            for item in response.json()["warehouses"]
            if item.get("name", item.get("warehouse-name")) == warehouse
        ]
        evidence.check("one matching Lakekeeper warehouse", 1, len(matches))
        warehouse_id = matches[0].get("id") or matches[0]["warehouse-id"]
        config = client.get(f"{rest_url}/v1/config", params={"warehouse": warehouse})
        config.raise_for_status()
    prefix = (config.json().get("defaults", {}) | config.json().get("overrides", {}))[
        "prefix"
    ]
    evidence.record(warehouse_id=str(UUID(warehouse_id)), rest_prefix=prefix)


def _check_endpoint(url):
    parsed = urlsplit(url)
    assert (
        parsed.scheme in ("http", "https")
        and parsed.hostname
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
    ), "M10 service endpoints must be plain HTTP(S) URLs"


def _s3_settings(role, endpoint, region):
    key = "S3_ACCESS_KEY" if role == WRITER else "S3_READER_ACCESS_KEY"
    secret = "S3_SECRET_KEY" if role == WRITER else "S3_READER_SECRET_KEY"
    for name in (key, secret):
        if not os.getenv(name):
            pytest.fail(f"M10 requires {name}")
    return {
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": endpoint,
        "s3.region": region,
        "s3.access-key-id": os.environ[key],
        "s3.secret-access-key": os.environ[secret],
        "s3.force-virtual-addressing": "false",
        "s3.connect-timeout": "5",
        "s3.request-timeout": "10",
    }


@pytest.fixture
def live_stack(evidence, monkeypatch, host_rest_catalog):
    if os.getenv("DISCOVERY_ACCEPTANCE") != "1":
        pytest.fail("M10 requires DISCOVERY_ACCEPTANCE=1 and the live M04–M09 stack")

    from pyiceberg.io.pyarrow import PyArrowFileIO
    from requests import Session
    from requests.exceptions import RequestException
    from trino.dbapi import connect
    from trino.exceptions import Error as TrinoError

    from discovery.iceberg import IcebergMetadataAdapter

    rest_url = os.getenv("LAKEKEEPER_URL", "http://localhost:8181").rstrip("/")
    if not rest_url.endswith("/catalog"):
        rest_url += "/catalog"
    warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "discovery")
    namespace = os.getenv("LAKEKEEPER_NAMESPACE", "demo")
    assert re.fullmatch(r"[a-z_][a-z_0-9]*", namespace)
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:8333")
    storage_endpoint = os.getenv("LAKEKEEPER_STORAGE_ENDPOINT", "http://storage:8333")
    region = os.getenv("S3_REGION", "us-east-1")
    endpoint = os.getenv(
        "TRINO_ENDPOINT",
        f"http://{os.getenv('TRINO_HOST', 'localhost')}:{os.getenv('TRINO_PORT', '8080')}",
    ).rstrip("/")
    for url in (rest_url, endpoint, s3_endpoint, storage_endpoint):
        _check_endpoint(url)
    trino = urlsplit(endpoint)
    evidence.record(
        warehouse_name=warehouse,
        namespace=namespace,
        sql_catalog=CATALOG,
        rest_endpoint=rest_url,
        trino_endpoint=endpoint,
        s3_endpoint=s3_endpoint,
        sql_users=[WRITER, READER],
    )
    _record_runtime(evidence, warehouse, storage_endpoint)
    _warehouse_id(rest_url, warehouse, evidence)
    writer_s3 = _s3_settings(WRITER, s3_endpoint, region)
    reader_s3 = _s3_settings(READER, s3_endpoint, region)

    request = Session.request

    def bounded_catalog_request(session, method, url, **kwargs):
        if url.startswith(f"{rest_url}/") and kwargs.get("timeout") is None:
            kwargs["timeout"] = 10
        return request(session, method, url, **kwargs)

    monkeypatch.setattr(Session, "request", bounded_catalog_request)
    writer_catalog = host_rest_catalog(
        "m10-writer", type="rest", uri=rest_url, warehouse=warehouse, **writer_s3
    )
    reader_adapter = IcebergMetadataAdapter.connect_rest(
        CATALOG,
        uri=rest_url,
        warehouse=warehouse,
        s3_endpoint=s3_endpoint,
        s3_region=region,
        s3_access_key=reader_s3["s3.access-key-id"],
        s3_secret_key=reader_s3["s3.secret-access-key"],
    )
    reader_catalog = host_rest_catalog(
        "m10-verifier", type="rest", uri=rest_url, warehouse=warehouse, **reader_s3
    )

    with ExitStack() as connections:

        def connect_cursor(user):
            connection = connections.enter_context(
                closing(
                    connect(
                        host=trino.hostname,
                        port=trino.port,
                        http_scheme=trino.scheme,
                        user=user,
                        catalog=CATALOG,
                        schema=namespace,
                        request_timeout=10,
                        max_attempts=1,
                        session_properties={"query_max_run_time": "30s"}
                        if user == WRITER
                        else None,
                    )
                )
            )
            return connections.enter_context(closing(connection.cursor()))

        writer = connect_cursor(WRITER)
        reader = connect_cursor(READER)
        trino_version = reader.execute("SELECT version()").fetchone()[0]
        evidence.record(trino_version=trino_version)
        evidence.check("live Trino version", "483", trino_version)
        names = tuple(
            (namespace, f"m10_{side}_{uuid4().hex}") for side in ("arrow", "sql")
        )
        qualified = tuple(_sql_name(name) for name in names)
        evidence.record(test_tables=[list(name) for name in names])

        try:
            yield (
                names,
                writer,
                reader,
                writer_catalog,
                reader_catalog,
                reader_adapter,
                PyArrowFileIO(reader_s3),
                endpoint,
                s3_endpoint,
            )
        finally:
            cleanup = {}
            for name in qualified:
                try:
                    writer.execute(f"DROP TABLE IF EXISTS {name}").fetchall()
                    cleanup[name] = "dropped"
                except (TrinoError, RequestException, OSError) as error:
                    cleanup[name] = type(error).__name__
            evidence.record(cleanup=cleanup)
            evidence.check(
                "both test tables cleaned up",
                dict.fromkeys(qualified, "dropped"),
                cleanup,
            )


def _sql_name(identifier, suffix=""):
    namespace, table = identifier
    return f'"{CATALOG}"."{namespace}"."{table}{suffix}"'


def _read_metadata(
    evidence, label, reader, catalog, s3, name, endpoint, info, read_metadata_json
):
    metadata_table = _sql_name(name, "$metadata_log_entries")
    rows = reader.execute(
        f"SELECT file, latest_snapshot_id, latest_schema_id FROM {metadata_table}"
    ).fetchall()
    metadata_query_id = reader.query_id
    expected_entry = (
        info["metadata_location"],
        info["current_snapshot_id"],
        info["schema_id"],
    )
    actual_entries = [tuple(row) for row in rows if row[0] == info["metadata_location"]]
    evidence.check(
        f"{label} Trino metadata log entry", [expected_entry], actual_entries
    )

    snapshot_rows = reader.execute(
        f"SELECT snapshot_id, parent_id, manifest_list FROM {_sql_name(name, '$snapshots')}"
    ).fetchall()
    snapshot_query_id = reader.query_id
    expected_snapshots = [
        (item["snapshot_id"], item["parent_snapshot_id"], item["manifest_list"])
        for item in info["snapshots"]
    ]
    evidence.check(
        f"{label} exact integer Trino snapshot IDs",
        True,
        all(type(row[0]) is int for row in snapshot_rows),
    )
    evidence.check(
        f"{label} Trino snapshot history",
        sorted(expected_snapshots),
        sorted(tuple(row) for row in snapshot_rows),
    )
    evidence.check(
        f"{label} SQL column types",
        COLUMNS,
        tuple(
            tuple(row[:2])
            for row in reader.execute(f"DESCRIBE {_sql_name(name)}").fetchall()
        ),
    )
    evidence.record(
        **{
            f"{label}_metadata_query_ids": [
                metadata_query_id,
                snapshot_query_id,
                reader.query_id,
            ]
        }
    )

    location = actual_entries[0][0]
    evidence.check(
        f"{label} physical metadata location", True, location.startswith("s3://")
    )
    loaded = catalog.load_table(name)
    loaded.refresh()
    evidence.check(
        f"{label} REST FileIO endpoint",
        endpoint,
        loaded.io.properties.get("s3.endpoint"),
    )
    evidence.check(
        f"{label} reader FileIO type", type(s3).__name__, type(loaded.io).__name__
    )
    evidence.check(
        f"{label} REST FileIO uses configured reader identity",
        True,
        all(
            loaded.io.properties.get(key) == s3.properties[key]
            for key in ("s3.access-key-id", "s3.secret-access-key")
        ),
    )
    with s3.new_input(location).open() as metadata_file:
        metadata = read_metadata_json(metadata_file)

    schema = next(
        item
        for item in metadata["schemas"]
        if item["schema-id"] == metadata["current-schema-id"]
    )
    fields = [(field["id"], field["name"], field["type"]) for field in schema["fields"]]
    adapter_fields = [
        (field["id"], field["name"], field["type"])
        for field in info["schema"]["fields"]
    ]
    evidence.check(f"{label} physical schema field IDs/types", fields, adapter_fields)
    evidence.check(
        f"{label} schema column names", ["id", "label"], [field[1] for field in fields]
    )
    evidence.check(
        f"{label} Iceberg column types",
        ["long", "string"],
        [field[2] for field in fields],
    )
    evidence.check(
        f"{label} physical schema ID", metadata["current-schema-id"], info["schema_id"]
    )
    evidence.check(f"{label} physical UUID", metadata["table-uuid"], info["table_uuid"])
    evidence.check(f"{label} physical format", 2, metadata["format-version"])
    evidence.check(f"{label} adapter format", 2, info["format_version"])
    evidence.check(
        f"{label} default file format",
        "parquet",
        metadata["properties"].get("write.format.default", "parquet").lower(),
    )
    evidence.check(
        f"{label} physical snapshot ID",
        metadata["current-snapshot-id"],
        info["current_snapshot_id"],
    )
    evidence.check(
        f"{label} physical snapshot history",
        sorted(expected_snapshots),
        sorted(
            (item["snapshot-id"], item.get("parent-snapshot-id"), item["manifest-list"])
            for item in metadata["snapshots"]
        ),
    )
    evidence.check(f"{label} adapter identity", list(name), info["identifier"])
    evidence.check(f"{label} adapter catalog", CATALOG, info["catalog_id"])
    return loaded


def _pin(info, name):
    from pydantic import StrictInt

    from discovery.contracts import TableIdentity, TableVersion
    from discovery.validator import PinnedTable

    return PinnedTable(
        identity=TableIdentity(catalog_id=CATALOG, table_uuid=UUID(info["table_uuid"])),
        version=TableVersion[StrictInt](
            metadata_location=info["metadata_location"],
            schema_id=info["schema_id"],
            partition_spec_id=info["partition_spec_id"],
            ref="main",
            snapshot_id=info["current_snapshot_id"],
        ),
        catalog=CATALOG,
        schema=name[0],
        table=name[1],
    )


def _check_rows(evidence, label, result, expected):
    columns = tuple(column.name for column in result.columns)
    evidence.record(
        **{
            label: {
                "status": result.status,
                "query_id": result.query_id,
                "columns": columns,
                "rows": result.rows,
            }
        }
    )
    evidence.check(f"{label} status", "succeeded", result.status)
    evidence.check(f"{label} column order", ("id", "label"), columns)
    evidence.check(f"{label} row multiset", sorted(expected), sorted(result.rows))
    evidence.check(f"{label} query ID present", True, bool(result.query_id))


async def _check_pinned_reads(evidence, endpoint, first, second, sql_pin):
    import httpx

    from discovery.validator import ReadRows, TrinoValidator

    first_read, second_read, sql_read = (
        ReadRows(target=pin, columns=("id", "label"))
        for pin in (first, second, sql_pin)
    )
    async with TrinoValidator(endpoint=endpoint, user=READER) as validator:
        s1 = await validator.execute(first_read, timeout_s=20)
        s2 = await validator.execute(second_read, timeout_s=20)
        sql = await validator.execute(sql_read, timeout_s=20)
    _check_rows(evidence, "arrow_s1", s1, FIRST_ROWS)
    _check_rows(evidence, "arrow_s2", s2, SECOND_ROWS)
    _check_rows(evidence, "sql_snapshot", sql, TRINO_ROWS)
    evidence.check("S1 and S2 results differ", True, s1.rows != s2.rows)

    attempts = []
    async with httpx.AsyncHTTPTransport(retries=0, trust_env=False) as real_transport:
        connection_errors = []

        async def observe(request):
            attempts.append((request.method, str(request.url)))
            try:
                return await real_transport.handle_async_request(request)
            except httpx.ConnectError as error:
                connection_errors.append(type(error).__name__)
                raise

        with socket.socket() as refused_socket:
            refused_socket.bind(("127.0.0.1", 0))
            unreachable = f"http://127.0.0.1:{refused_socket.getsockname()[1]}"
            async with TrinoValidator(
                endpoint=unreachable,
                user=READER,
                transport=httpx.MockTransport(observe),
            ) as validator:
                failed = await validator.execute(first_read, timeout_s=10)

    stage = "submit" if attempts == [("POST", f"{unreachable}/v1/statement")] else None
    evidence.record(
        refused_endpoint={
            "attempts": attempts,
            "stage": stage,
            "status": failed.status,
            "query_id": failed.query_id,
            "rows": failed.rows,
        }
    )
    evidence.check(
        "one attempt at the replacement endpoint",
        [("POST", f"{unreachable}/v1/statement")],
        attempts,
    )
    evidence.check("connection failure status", "transport_error", failed.status)
    evidence.check("connection failure during submission", "submit", stage)
    evidence.check(
        "real connection failure observed", ["ConnectError"], connection_errors
    )
    evidence.check("connection failure query ID", None, failed.query_id)
    evidence.check("connection failure rows", (), failed.rows)

    async with TrinoValidator(endpoint=endpoint, user=READER) as validator:
        repeated = await validator.execute(first_read, timeout_s=20)
    _check_rows(evidence, "arrow_s1_new_connection", repeated, FIRST_ROWS)
    evidence.check(
        "distinct query IDs",
        4,
        len(
            {
                s1.query_id,
                s2.query_id,
                sql.query_id,
                repeated.query_id,
            }
        ),
    )


def test_pyiceberg_and_trino_share_iceberg_v2_tables(
    live_stack, evidence, read_metadata_json
):
    import pyarrow as pa  # type: ignore[import-untyped]
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    (
        (arrow_name, sql_name),
        writer,
        reader,
        writer_catalog,
        reader_catalog,
        adapter,
        s3,
        trino_endpoint,
        host_s3_endpoint,
    ) = live_stack
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "label", StringType(), required=False),
    )
    table = writer_catalog.create_table(
        arrow_name,
        schema,
        properties={"format-version": "2", "write.format.default": "parquet"},
    )
    evidence.check("writer FileIO type", type(s3).__name__, type(table.io).__name__)
    evidence.check(
        "writer FileIO endpoint",
        host_s3_endpoint,
        table.io.properties.get("s3.endpoint"),
    )
    table.append(
        pa.table(
            {
                "id": pa.array([row[0] for row in FIRST_ROWS], type=pa.int64()),
                "label": pa.array([row[1] for row in FIRST_ROWS], type=pa.string()),
            }
        )
    )
    table.refresh()
    evidence.check(
        "writer FileIO endpoint after commit and refresh",
        host_s3_endpoint,
        table.io.properties.get("s3.endpoint"),
    )
    evidence.check(
        "writer identity after commit and refresh",
        True,
        table.io.properties.get("s3.access-key-id") == os.environ["S3_ACCESS_KEY"]
        and table.io.properties.get("s3.secret-access-key")
        == os.environ["S3_SECRET_KEY"],
    )
    first = adapter.load_table(arrow_name)
    first_pin = _pin(first, arrow_name)
    evidence.record(
        arrow_s1_metadata=first, snapshot_ids=[first["current_snapshot_id"]]
    )

    table.append(
        pa.table(
            {
                "id": pa.array([SECOND_ROWS[-1][0]], type=pa.int64()),
                "label": pa.array([SECOND_ROWS[-1][1]], type=pa.string()),
            }
        )
    )
    second = adapter.load_table(arrow_name)
    evidence.record(arrow_s2_metadata=second)
    evidence.check(
        "different snapshot IDs after append",
        True,
        first["current_snapshot_id"] != second["current_snapshot_id"],
    )
    evidence.check(
        "PyIceberg table UUID stable", first["table_uuid"], second["table_uuid"]
    )
    evidence.check("PyIceberg table schema stable", first["schema"], second["schema"])
    evidence.check("PyIceberg history has two snapshots", 2, len(second["snapshots"]))
    current = next(
        item
        for item in second["snapshots"]
        if item["snapshot_id"] == second["current_snapshot_id"]
    )
    evidence.check(
        "S2 parent is S1", first["current_snapshot_id"], current["parent_snapshot_id"]
    )
    evidence.check(
        "S1 unchanged in S2 history",
        first["snapshots"],
        [
            item
            for item in second["snapshots"]
            if item["snapshot_id"] == first["current_snapshot_id"]
        ],
    )
    _read_metadata(
        evidence,
        "arrow",
        reader,
        reader_catalog,
        s3,
        arrow_name,
        host_s3_endpoint,
        second,
        read_metadata_json,
    )

    qualified = _sql_name(sql_name)
    writer.execute(
        f"CREATE TABLE {qualified} (id bigint, label varchar) "
        "WITH (format = 'PARQUET', format_version = 2)"
    ).fetchall()
    writer.execute(f"INSERT INTO {qualified} VALUES (10, 'delta')").fetchall()
    sql_metadata = adapter.load_table(sql_name)
    evidence.record(
        fixture_identities=[second, sql_metadata],
        snapshot_ids=[
            first["current_snapshot_id"],
            second["current_snapshot_id"],
            sql_metadata["current_snapshot_id"],
        ],
    )
    evidence.check(
        "separate table UUIDs", True, second["table_uuid"] != sql_metadata["table_uuid"]
    )
    sql_table = _read_metadata(
        evidence,
        "sql",
        reader,
        reader_catalog,
        s3,
        sql_name,
        host_s3_endpoint,
        sql_metadata,
        read_metadata_json,
    )
    arrow_rows = (
        sql_table.scan(
            selected_fields=("id", "label"),
            snapshot_id=sql_metadata["current_snapshot_id"],
        )
        .to_arrow()
        .to_pylist()
    )
    evidence.check(
        "Trino writer rows readable with PyIceberg",
        sorted(TRINO_ROWS),
        sorted((row["id"], row["label"]) for row in arrow_rows),
    )
    sql_rows = reader.execute(f"SELECT id, label FROM {qualified}").fetchall()
    evidence.record(sql_reader_query_id=reader.query_id)
    evidence.check(
        "SQL writer rows visible to reader",
        sorted(TRINO_ROWS),
        sorted(tuple(row) for row in sql_rows),
    )
    asyncio.run(
        _check_pinned_reads(
            evidence,
            trino_endpoint,
            first_pin,
            _pin(second, arrow_name),
            _pin(sql_metadata, sql_name),
        )
    )
