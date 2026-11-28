"""Verify the SQL and physical Iceberg delete behavior of the live M11 stack."""

import asyncio
import json
import os
import subprocess
from contextlib import closing
from dataclasses import asdict, dataclass
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import pytest

CATALOG = "lakehouse"
WRITER = "fixture_writer"
READER = "discovery_reader"
S1_ROWS = ((1, "alpha"), (2, "beta"), (3, "gamma"))
OVERWRITE_ROWS = ((4, "delta"), (5, "epsilon"))
DELETE_ROWS = ((1, "alpha"), (3, "gamma"))
DELETE_KEY = 2
DATA = 0
POSITION = 1
EQUALITY = 2
POSITION_FIELD_IDS = [2147483546, 2147483545]
WRITER_JAR = (
    Path(__file__).resolve().parents[1]
    / "fixtures/m11-equality-writer/target/m11-equality-writer.jar"
)


@dataclass(frozen=True)
class LiveTable:
    identifier: tuple[str, str]
    writer: Any
    writer_catalog: Any
    reader_catalog: Any
    metadata_adapter: Any
    java_env: dict[str, str]
    endpoint: str

    @property
    def qualified_name(self) -> str:
        return ".".join((CATALOG, *self.identifier))


@pytest.fixture(autouse=True)
def require_live_environment():
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1", (
        "M11 requires DISCOVERY_ACCEPTANCE=1 and the running M04–M06 stack"
    )


@pytest.fixture
def live_table(evidence, host_rest_catalog):
    from trino.dbapi import connect

    from discovery.iceberg import IcebergMetadataAdapter

    required_keys = (
        "S3_ACCESS_KEY",
        "S3_SECRET_KEY",
        "S3_READER_ACCESS_KEY",
        "S3_READER_SECRET_KEY",
    )
    missing = [key for key in required_keys if os.getenv(key, "") == ""]
    assert len(missing) == 0, f"Missing M11 environment variables {', '.join(missing)}"

    rest_base = os.getenv("LAKEKEEPER_URL", "http://localhost:8181").rstrip("/")
    rest_uri = rest_base.removesuffix("/catalog") + "/catalog"
    warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "discovery")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:8333")
    s3_region = os.getenv("S3_REGION", "us-east-1")
    namespace = os.getenv("LAKEKEEPER_NAMESPACE", "demo")
    endpoint = os.getenv(
        "TRINO_ENDPOINT",
        f"http://{os.getenv('TRINO_HOST', 'localhost')}:{os.getenv('TRINO_PORT', '8080')}",
    )
    trino_url = urlsplit(endpoint)
    java_env = os.environ | {
        "LAKEKEEPER_URL": rest_base,
        "LAKEKEEPER_WAREHOUSE": warehouse,
        "S3_ENDPOINT": s3_endpoint,
        "S3_REGION": s3_region,
    }
    catalog_properties = {
        "type": "rest",
        "uri": rest_uri,
        "warehouse": warehouse,
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": s3_endpoint,
        "s3.region": s3_region,
    }
    writer_catalog = host_rest_catalog(
        "m11-writer",
        **catalog_properties,
        **{
            "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
        },
    )
    reader_catalog = host_rest_catalog(
        "m11-reader",
        **catalog_properties,
        **{
            "s3.access-key-id": os.environ["S3_READER_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["S3_READER_SECRET_KEY"],
        },
    )
    metadata_adapter = IcebergMetadataAdapter.connect_rest(
        CATALOG,
        uri=rest_uri,
        warehouse=warehouse,
        s3_endpoint=s3_endpoint,
        s3_region=s3_region,
        s3_access_key=os.environ["S3_READER_ACCESS_KEY"],
        s3_secret_key=os.environ["S3_READER_SECRET_KEY"],
    )
    identifier = (namespace, f"m11_{uuid4().hex}")
    assert namespace.isascii() and namespace.isidentifier()
    evidence.record(
        trino_endpoint=endpoint,
        rest_catalog_endpoint=rest_uri,
        s3_endpoint=s3_endpoint,
        warehouse=warehouse,
        sql_users=[WRITER, READER],
        pyiceberg_version=version("pyiceberg"),
        pyarrow_version=version("pyarrow"),
        trino_client_version=version("trino"),
        lakekeeper_pin="0.13.3",
        seaweedfs_pin="4.36",
        java_fixture_iceberg_pin="1.9.2",
        table_changes_supported=False,
    )

    with (
        closing(
            connect(
                host=trino_url.hostname,
                port=trino_url.port,
                http_scheme=trino_url.scheme,
                user=WRITER,
                request_timeout=10,
                max_attempts=1,
            )
        ) as connection,
        closing(connection.cursor()) as writer,
    ):
        live = LiveTable(
            identifier,
            writer,
            writer_catalog,
            reader_catalog,
            metadata_adapter,
            java_env,
            endpoint,
        )
        evidence.record(fixture_table=live.qualified_name)
        evidence.check(
            "live Trino version",
            [["483"]],
            writer.execute("SELECT version()").fetchall(),
        )
        writer.execute(
            f"CREATE TABLE {live.qualified_name} (id bigint, payload varchar) "
            "WITH (format = 'PARQUET', format_version = 2)"
        ).fetchall()
        try:
            yield live
        finally:
            try:
                writer.execute(f"DROP TABLE {live.qualified_name}").fetchall()
            except Exception as error:
                evidence.record(
                    cleanup={"status": "failed", "error_type": type(error).__name__}
                )
                raise
            else:
                evidence.record(cleanup={"status": "passed"})


def _arrow_rows(rows):
    import pyarrow as pa  # type: ignore[import-untyped]

    return pa.table(
        {
            "id": pa.array([row[0] for row in rows], type=pa.int64()),
            "payload": pa.array([row[1] for row in rows], type=pa.string()),
        }
    )


def _load_pin(live, evidence):
    from pydantic import StrictInt

    from discovery.contracts import TableIdentity, TableVersion
    from discovery.validator import PinnedTable

    table = live.reader_catalog.load_table(live.identifier)
    table.refresh()
    evidence.check(
        "reader FileIO retains host endpoint after refresh",
        os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        table.io.properties.get("s3.endpoint"),
    )
    evidence.check(
        "reader FileIO retains reader identity after refresh",
        True,
        table.io.properties.get("s3.access-key-id")
        == os.environ["S3_READER_ACCESS_KEY"]
        and table.io.properties.get("s3.secret-access-key")
        == os.environ["S3_READER_SECRET_KEY"],
    )
    info = live.metadata_adapter.load_table(live.identifier)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    snapshot_id = info["current_snapshot_id"]
    assert type(snapshot_id) is int
    assert type(snapshot.snapshot_id) is int
    evidence.check(
        "REST and adapter agree on snapshot", snapshot.snapshot_id, snapshot_id
    )
    evidence.check(
        "REST and adapter agree on metadata path",
        table.metadata_location,
        info["metadata_location"],
    )
    evidence.check(
        "REST and adapter agree on UUID",
        str(table.metadata.table_uuid),
        info["table_uuid"],
    )
    pin = PinnedTable(
        identity=TableIdentity.model_validate(
            {"catalog_id": CATALOG, "table_uuid": info["table_uuid"]}
        ),
        version=TableVersion[StrictInt].model_validate(
            {
                "metadata_location": info["metadata_location"],
                "schema_id": info["schema_id"],
                "partition_spec_id": info["partition_spec_id"],
                "ref": "main",
                "snapshot_id": snapshot_id,
            }
        ),
        catalog=CATALOG,
        schema=live.identifier[0],
        table=live.identifier[1],
    )
    return table, snapshot, pin


def _active_files(table, snapshot, evidence, label):
    from pyiceberg.manifest import ManifestEntryStatus

    manifests = snapshot.manifests(table.io)
    entries = [
        entry
        for manifest in manifests
        for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False)
        if entry.status in {ManifestEntryStatus.ADDED, ManifestEntryStatus.EXISTING}
    ]
    files = [entry.data_file for entry in entries]
    evidence.record(
        **{
            f"{label}_files": {
                "snapshot_id": snapshot.snapshot_id,
                "parent_snapshot_id": snapshot.parent_snapshot_id,
                "manifest_list": snapshot.manifest_list,
                "manifest_paths": [manifest.manifest_path for manifest in manifests],
                "entries": [
                    {
                        "path": file.file_path,
                        "kind": int(file.content),
                        "record_count": file.record_count,
                        "equality_ids": file.equality_ids,
                    }
                    for file in files
                ],
            }
        }
    )
    assert all(file.file_path.startswith("s3://") for file in files)
    return files


def _data_paths(files):
    return sorted(file.file_path for file in files if file.content == DATA)


@pytest.fixture
def appended_table(live_table, evidence):
    from discovery.direct_read import TABLE_CHANGES_SUPPORTED

    writer_table = live_table.writer_catalog.load_table(live_table.identifier)
    evidence.check("Iceberg format v2", 2, writer_table.metadata.format_version)
    assert writer_table.spec().is_unpartitioned()
    evidence.check("table changes disabled", True, TABLE_CHANGES_SUPPORTED is False)
    writer_table.append(_arrow_rows(S1_ROWS))
    writer_table.refresh()
    evidence.check(
        "writer FileIO retains host endpoint after append and refresh",
        os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        writer_table.io.properties.get("s3.endpoint"),
    )
    evidence.check(
        "writer FileIO retains writer identity after append and refresh",
        True,
        writer_table.io.properties.get("s3.access-key-id")
        == os.environ["S3_ACCESS_KEY"]
        and writer_table.io.properties.get("s3.secret-access-key")
        == os.environ["S3_SECRET_KEY"],
    )

    table, snapshot, pin = _load_pin(live_table, evidence)
    evidence.record(
        fixture_identities=[pin.identity.model_dump(mode="json")],
        snapshot_ids=[pin.version.snapshot_id],
    )
    files = _active_files(table, snapshot, evidence, "s1")
    paths = _data_paths(files)
    evidence.check("one initial data file", 1, len(paths))
    evidence.check(
        "only a data file is active in S1", [DATA], [file.content for file in files]
    )
    evidence.check("S1 data file row count", len(S1_ROWS), files[0].record_count)
    return writer_table, snapshot, pin, paths


def _check_sql_and_guard(
    live, evidence, table, first, second, expected_rows, delete_kinds
):
    from discovery.direct_read import check_direct_read
    from discovery.validator import ReadRows, TrinoValidator

    assert first.identity == second.identity
    assert first.version.snapshot_id != second.version.snapshot_id
    evidence.record(
        snapshot_ids=[first.version.snapshot_id, second.version.snapshot_id]
    )

    async def read_pins():
        async with TrinoValidator(
            endpoint=live.endpoint, user=READER, catalog=CATALOG
        ) as validator:
            return [
                await validator.execute(
                    ReadRows(target=pin, columns=("id", "payload")), timeout_s=20
                )
                for pin in (first, second)
            ]

    sql_results = asyncio.run(read_pins())
    for label, pin, expected, query in zip(
        ("historical", "current"),
        (first, second),
        (S1_ROWS, expected_rows),
        sql_results,
        strict=True,
    ):
        snapshot_id = pin.version.snapshot_id
        evidence.record(
            **{
                f"{label}_sql": {
                    "snapshot_id": snapshot_id,
                    "query_id": query.query_id,
                    "status": query.status,
                    "rows": query.rows,
                    "error_name": query.error.error_name
                    if query.error is not None
                    else None,
                }
            }
        )
        evidence.check(f"S{snapshot_id} SQL status", "succeeded", query.status)
        evidence.check(
            f"S{snapshot_id} query ID",
            True,
            isinstance(query.query_id, str) and len(query.query_id) > 0,
        )
        evidence.check(
            f"S{snapshot_id} exact row multiset", expected, tuple(sorted(query.rows))
        )
        kinds = delete_kinds if label == "current" else ()
        decision = check_direct_read(table, snapshot_id)
        evidence.record(**{f"{label}_guard": asdict(decision)})
        evidence.check(
            f"S{snapshot_id} direct-read decision",
            {
                "snapshot_id": snapshot_id,
                "allowed": len(kinds) == 0,
                "reason": "no_delete_files"
                if len(kinds) == 0
                else "delete_files_present",
                "delete_kinds": kinds,
            },
            asdict(decision),
        )
    evidence.check(
        "distinct SQL query IDs", 2, len({query.query_id for query in sql_results})
    )


def test_overwrite_replaces_data_paths_and_preserves_historical_read(
    live_table, appended_table, evidence
):
    writer_table, initial, first, initial_paths = appended_table

    writer_table.overwrite(_arrow_rows(OVERWRITE_ROWS))
    table, current, second = _load_pin(live_table, evidence)

    assert current.snapshot_id != initial.snapshot_id
    ancestry = []
    ancestor = current
    while ancestor.snapshot_id != initial.snapshot_id:
        assert ancestor.snapshot_id not in ancestry
        ancestry.append(ancestor.snapshot_id)
        assert ancestor.parent_snapshot_id is not None
        ancestor = table.snapshot_by_id(ancestor.parent_snapshot_id)
        assert ancestor is not None
    evidence.record(overwrite_ancestry=[*ancestry, initial.snapshot_id])
    files = _active_files(table, current, evidence, "s2")
    replacement_paths = _data_paths(files)
    evidence.check("replacement data paths exist", True, len(replacement_paths) > 0)
    evidence.check(
        "overwrite replaced the original data paths",
        True,
        set(replacement_paths).isdisjoint(initial_paths),
    )
    evidence.check(
        "overwrite physical record count",
        len(OVERWRITE_ROWS),
        sum(file.record_count for file in files if file.content == DATA),
    )
    _check_sql_and_guard(live_table, evidence, table, first, second, OVERWRITE_ROWS, ())


def _delete_file(table, current, initial, initial_paths, expected_kind, evidence):
    evidence.check(
        "S2 is a child of S1", initial.snapshot_id, current.parent_snapshot_id
    )
    files = _active_files(table, current, evidence, "s2")
    evidence.check("original data file stays active", initial_paths, _data_paths(files))
    deletes = [file for file in files if file.content != DATA]
    evidence.check(
        "exactly one delete file of expected kind",
        [expected_kind],
        [file.content for file in deletes],
    )
    delete = deletes[0]
    evidence.check("delete record count", 1, delete.record_count)
    return delete


def _read_parquet(table, path):
    from pyarrow.parquet import ParquetFile  # type: ignore[import-untyped]

    with table.io.new_input(path).open() as handle:
        return ParquetFile(handle).read()


def _parquet_field_ids(rows):
    return [int(field.metadata[b"PARQUET:field_id"]) for field in rows.schema]


def test_position_delete_uses_physical_path_and_row_position(
    live_table, appended_table, evidence
):
    _, initial, first, initial_paths = appended_table

    live_table.writer.execute(
        f"DELETE FROM {live_table.qualified_name} WHERE id = {DELETE_KEY}"
    ).fetchall()
    table, current, second = _load_pin(live_table, evidence)

    delete = _delete_file(table, current, initial, initial_paths, POSITION, evidence)
    positions = _read_parquet(table, delete.file_path)
    evidence.check(
        "position Parquet field IDs", POSITION_FIELD_IDS, _parquet_field_ids(positions)
    )
    evidence.check("position Parquet row count", 1, positions.num_rows)
    path = positions.column(0)[0].as_py()
    position = positions.column(1)[0].as_py()
    evidence.record(position_delete={"data_path": path, "position": position})
    evidence.check("position delete targets original path", initial_paths[0], path)
    source_rows = _read_parquet(table, path)
    evidence.check(
        "position is a valid zero-based offset",
        True,
        type(position) is int and 0 <= position < source_rows.num_rows,
    )
    evidence.check(
        "position targets the deleted key",
        DELETE_KEY,
        source_rows["id"][position].as_py(),
    )
    _check_sql_and_guard(
        live_table, evidence, table, first, second, DELETE_ROWS, ("position",)
    )


def test_equality_delete_uses_physical_key_and_iceberg_field_id(
    live_table, appended_table, evidence
):
    _, initial, first, initial_paths = appended_table
    assert WRITER_JAR.is_file(), f"Build the M11 equality writer JAR at {WRITER_JAR}"

    writer = subprocess.run(
        [
            "java",
            "-jar",
            str(WRITER_JAR),
            *live_table.identifier,
            str(initial.snapshot_id),
            str(DELETE_KEY),
        ],
        env=live_table.java_env,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    if writer.returncode != 0:
        diagnostic = writer.stderr
        for key in (
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY",
            "S3_READER_ACCESS_KEY",
            "S3_READER_SECRET_KEY",
        ):
            diagnostic = diagnostic.replace(live_table.java_env[key], "[redacted]")
        pytest.fail(
            f"Equality writer failed with exit {writer.returncode}\n{diagnostic}"
        )
    writer_report = json.loads(writer.stdout)
    table, current, second = _load_pin(live_table, evidence)

    delete = _delete_file(table, current, initial, initial_paths, EQUALITY, evidence)
    field_id = table.schema().find_field("id").field_id
    evidence.check(
        "writer output agrees with REST snapshot, manifest path and id field",
        {
            "snapshot_id": current.snapshot_id,
            "delete_path": delete.file_path,
            "equality_field_id": field_id,
        },
        writer_report,
    )
    assert type(writer_report["snapshot_id"]) is int
    assert type(writer_report["equality_field_id"]) is int
    evidence.check(
        "manifest equality IDs match Iceberg field ID",
        [field_id],
        list(delete.equality_ids),
    )
    keys = _read_parquet(table, delete.file_path)
    evidence.check("equality Parquet field IDs", [field_id], _parquet_field_ids(keys))
    evidence.check(
        "equality Parquet contains only the requested key",
        [DELETE_KEY],
        keys.column(0).to_pylist(),
    )
    _check_sql_and_guard(
        live_table, evidence, table, first, second, DELETE_ROWS, ("equality",)
    )
