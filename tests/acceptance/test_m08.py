"""Verify the Iceberg adapter against Lakekeeper and independent S3 metadata."""

import json
import os
import re
import socket
import subprocess
from contextlib import closing
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import pytest


@pytest.fixture(autouse=True)
def require_live_environment():
    if os.getenv("DISCOVERY_ACCEPTANCE") != "1":
        pytest.fail("M08 requires DISCOVERY_ACCEPTANCE=1 and the M05–M07 live stack")


@pytest.fixture
def reader_settings() -> dict[str, str]:
    required = ("S3_READER_ACCESS_KEY", "S3_READER_SECRET_KEY")
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        pytest.fail(f"M08 requires environment variables {', '.join(missing)}")
    return {
        "uri": os.getenv("LAKEKEEPER_URL", "http://localhost:8181").rstrip("/")
        + "/catalog",
        "warehouse": os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
        "s3_endpoint": os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        "s3_region": os.getenv("S3_REGION", "us-east-1"),
        "s3_access_key": os.environ[required[0]],
        "s3_secret_key": os.environ[required[1]],
    }


@pytest.fixture
def iceberg_tables(tmp_path: Path, reader_settings: dict[str, str], host_rest_catalog):
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField
    from trino.dbapi import connect

    from discovery.fixtures import write_fixtures
    from discovery.iceberg import IcebergMetadataAdapter

    prefix = f"m08_{uuid4().hex[:12]}"
    manifest_path = write_fixtures(prefix, 7, output_dir=tmp_path)
    fixtures = json.loads(manifest_path.read_text())["tables"]
    identity_by_table = {
        (item["namespace"], item["table"]): item["table_uuid"]
        for item in fixtures.values()
    }
    assert set(fixtures) == {"customers", "orders", "customer_events"}
    empty_table = ("demo", f"{prefix}_empty")
    empty_created = False

    with (
        closing(
            connect(
                host=os.getenv("TRINO_HOST", "localhost"),
                port=int(os.getenv("TRINO_PORT", "8080")),
                user="fixture_writer",
                catalog="lakehouse",
            )
        ) as connection,
        closing(connection.cursor()) as cursor,
    ):
        try:
            writer_catalog = host_rest_catalog(
                "m08-empty-writer",
                uri=reader_settings["uri"],
                warehouse=reader_settings["warehouse"],
                **{
                    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                    "s3.endpoint": reader_settings["s3_endpoint"],
                    "s3.region": reader_settings["s3_region"],
                    "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
                    "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
                },
            )
            empty = writer_catalog.create_table(
                empty_table,
                schema=Schema(NestedField(1, "sample_id", LongType(), required=False)),
                properties={"format-version": "2"},
            )
            empty_created = True
            assert empty.current_snapshot() is None
            assert empty.metadata.snapshots == []
            assert empty.metadata.refs == {}
            yield fixtures, empty_table
        finally:
            if empty_created:
                cursor.execute(
                    f"DROP TABLE lakehouse.{empty_table[0]}.{empty_table[1]}"
                ).fetchall()
            reader = IcebergMetadataAdapter.connect_rest("m08", **reader_settings)
            for identifier, expected_uuid in identity_by_table.items():
                namespace, table = identifier
                assert reader.load_table(identifier)["table_uuid"] == expected_uuid
                cursor.execute(f"DROP TABLE lakehouse.{namespace}.{table}").fetchall()
                cursor.execute(f"DROP SCHEMA lakehouse.{namespace} RESTRICT").fetchall()


def _expected_table(metadata: dict[str, Any]) -> dict[str, Any]:
    current_snapshot = metadata.get("current-snapshot-id")
    return {
        "table_uuid": metadata["table-uuid"],
        "format_version": metadata["format-version"],
        "schema_id": metadata["current-schema-id"],
        "partition_spec_id": metadata["default-spec-id"],
        "schema": next(
            schema | {"identifier-field-ids": schema.get("identifier-field-ids", [])}
            for schema in metadata["schemas"]
            if schema["schema-id"] == metadata["current-schema-id"]
        ),
        "current_snapshot_id": None if current_snapshot == -1 else current_snapshot,
        "refs": {
            name: {"type": ref["type"], "snapshot_id": ref["snapshot-id"]}
            for name, ref in metadata.get("refs", {}).items()
        },
        "snapshots": [
            {
                "snapshot_id": snapshot["snapshot-id"],
                "parent_snapshot_id": snapshot.get("parent-snapshot-id"),
                "timestamp_ms": snapshot["timestamp-ms"],
                "schema_id": snapshot.get("schema-id"),
                "manifest_list": snapshot["manifest-list"],
            }
            for snapshot in metadata.get("snapshots", [])
        ],
    }


def test_reads_metadata_only_for_m07_and_empty_table(
    evidence, monkeypatch, iceberg_tables, reader_settings, read_metadata_json
):
    from pyarrow import parquet  # type: ignore[import-untyped]
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.table import Table
    from requests import Session

    from discovery.iceberg import IcebergMetadataAdapter

    fixtures, empty_table = iceberg_tables
    fixture_ids = {
        (item["namespace"], item["table"]): item for item in fixtures.values()
    }
    identifiers = [*fixture_ids, empty_table]
    catalog_url = urlsplit(reader_settings["uri"])
    catalog_path = re.escape(catalog_url.path)
    config_route = f"{catalog_path}/v1/config"
    tables_route = f"{catalog_path}/v1/[^/]+/namespaces/[^/]+/tables"
    allowed_route = re.compile(f"{config_route}|{tables_route}(?:/[^/]+)?")
    requests_seen = []
    table_responses = []
    forbidden_calls: list[str] = []
    send = Session.send

    def observe(client, request, **kwargs):
        url = urlsplit(request.url)
        requests_seen.append({"method": request.method, "path": url.path})
        assert (url.scheme, url.netloc) == (catalog_url.scheme, catalog_url.netloc)
        assert request.method == "GET"
        assert allowed_route.fullmatch(url.path), url.path
        response = send(client, request, **kwargs)
        if re.fullmatch(f"{tables_route}/[^/]+", url.path):
            response.raise_for_status()
            payload = response.json()
            table_responses.append(
                {
                    "path": url.path,
                    "metadata": payload["metadata"],
                    "metadata_location": payload["metadata-location"],
                }
            )
        return response

    def observed_table_operation(operation, identifier):
        before = len(table_responses)
        value = operation(identifier)
        responses = table_responses[before:]
        assert len(responses) == 1, (
            "Each metadata operation must load exactly one table"
        )
        response = responses[0]
        namespace, table = identifier
        assert response["path"].endswith(f"/namespaces/{namespace}/tables/{table}")
        return value, response

    def deny_io(*args, **kwargs):
        forbidden_calls.append("FileIO, scan or Parquet")
        pytest.fail("M08 adapter must finish without FileIO, scan or Parquet calls")

    engine = subprocess.check_output(
        ["docker", "compose", "ps", "--quiet", "lakekeeper"],
        cwd=Path(__file__).resolve().parents[2],
        text=True,
        timeout=10,
    ).strip()
    assert engine, "Start the Lakekeeper Compose service before M08 acceptance"
    lakekeeper_image = subprocess.check_output(
        ["docker", "inspect", "--format", "{{.Config.Image}}", engine],
        text=True,
        timeout=10,
    ).strip()
    evidence.record(
        pyiceberg_version=version("pyiceberg"),
        pyarrow_version=version("pyarrow"),
        trino_client_version=version("trino"),
        lakekeeper_image=lakekeeper_image,
        catalog_origin=f"{catalog_url.scheme}://{catalog_url.hostname}:{catalog_url.port}",
    )
    results = {}
    try:
        with monkeypatch.context() as adapter_stage:
            adapter_stage.setattr(Session, "send", observe)
            adapter_stage.setattr(PyArrowFileIO, "new_input", deny_io)
            adapter_stage.setattr(PyArrowFileIO, "new_output", deny_io)
            adapter_stage.setattr(PyArrowFileIO, "delete", deny_io)
            adapter_stage.setattr(Table, "scan", deny_io)
            adapter_stage.setattr(parquet, "read_table", deny_io)
            adapter_stage.setattr(parquet, "ParquetFile", deny_io)
            reader = IcebergMetadataAdapter.connect_rest("m08", **reader_settings)
            for identifier in identifiers:
                listing = reader.list_tables(identifier[:-1])
                evidence.check(
                    f"{identifier} listed", True, list(identifier) in listing
                )
                info, table_response = observed_table_operation(
                    reader.load_table, identifier
                )
                refs, refs_response = observed_table_operation(
                    reader.list_refs, identifier
                )
                snapshots, snapshots_response = observed_table_operation(
                    reader.list_snapshots, identifier
                )
                evidence.check(
                    f"{identifier} load preserves REST metadata and snapshot order",
                    _expected_table(table_response["metadata"])
                    | {
                        "catalog_id": "m08",
                        "identifier": list(identifier),
                        "metadata_location": table_response["metadata_location"],
                    },
                    info,
                )
                evidence.check(
                    f"{identifier} refs match their REST response",
                    _expected_table(refs_response["metadata"])["refs"],
                    refs,
                )
                evidence.check(
                    f"{identifier} snapshots preserve their REST response order",
                    _expected_table(snapshots_response["metadata"])["snapshots"],
                    snapshots,
                )
                results[identifier] = info, refs, snapshots
    finally:
        evidence.record(
            catalog_http=requests_seen, adapter_forbidden_calls=forbidden_calls
        )

    seen_paths = {request["path"] for request in requests_seen}
    evidence.check(
        "catalog config GET observed",
        True,
        any(re.fullmatch(config_route, path) for path in seen_paths),
    )
    for namespace, table in identifiers:
        evidence.check(
            f"{namespace} list GET observed",
            True,
            any(
                re.fullmatch(tables_route, path)
                and path.endswith(f"/namespaces/{namespace}/tables")
                for path in seen_paths
            ),
        )
        evidence.check(
            f"{namespace}.{table} load GET observed",
            True,
            any(
                re.fullmatch(f"{tables_route}/[^/]+", path)
                and path.endswith(f"/namespaces/{namespace}/tables/{table}")
                for path in seen_paths
            ),
        )

    s3 = PyArrowFileIO(
        {
            "s3.endpoint": reader_settings["s3_endpoint"],
            "s3.region": reader_settings["s3_region"],
            "s3.access-key-id": reader_settings["s3_access_key"],
            "s3.secret-access-key": reader_settings["s3_secret_key"],
        }
    )

    # Separate REST loads may order snapshots differently from physical JSON.
    # Sort full records, retaining duplicate entries and checking every field.
    def canonical_snapshots(items):
        return sorted(items, key=lambda item: json.dumps(item, sort_keys=True))

    checked_locations = []
    snapshot_ids: list[int] = []
    for identifier, (info, refs, snapshots) in results.items():
        location = info["metadata_location"]
        assert isinstance(location, str)
        assert location.startswith("s3://") and location.endswith(".metadata.json")
        if identifier in fixture_ids:
            fixture = fixture_ids[identifier]
            evidence.check(
                f"{identifier} M07 location", fixture["metadata_location"], location
            )
            evidence.check(
                f"{identifier} M07 UUID", fixture["table_uuid"], info["table_uuid"]
            )
            evidence.check(
                f"{identifier} M07 snapshot",
                fixture["snapshot_id"],
                info["current_snapshot_id"],
            )
            evidence.check(f"{identifier} has snapshots", True, bool(snapshots))
        else:
            evidence.check("empty table snapshot", None, info["current_snapshot_id"])
            evidence.check("empty table refs", {}, refs)
            evidence.check("empty table history", [], snapshots)
        with s3.new_input(location).open() as metadata_file:
            metadata = read_metadata_json(metadata_file)
        checked_locations.append(location)
        expected = _expected_table(metadata)
        evidence.check(f"{identifier} v2 format", 2, expected["format_version"])

        evidence.check(
            f"{identifier} physical metadata agreement (canonical snapshot order)",
            expected
            | {
                "catalog_id": "m08",
                "identifier": list(identifier),
                "metadata_location": location,
                "snapshots": canonical_snapshots(expected["snapshots"]),
            },
            info | {"snapshots": canonical_snapshots(info["snapshots"])},
        )
        evidence.check(f"{identifier} refs operation", expected["refs"], refs)
        evidence.check(
            f"{identifier} physical snapshots agreement (canonical order)",
            canonical_snapshots(expected["snapshots"]),
            canonical_snapshots(snapshots),
        )
        evidence.check(
            f"{identifier} JSON round trip", info, json.loads(json.dumps(info))
        )
        for snapshot in snapshots:
            assert isinstance(snapshot, dict)
            snapshot_id = snapshot["snapshot_id"]
            assert type(snapshot_id) is int
            snapshot_ids.append(snapshot_id)

    evidence.record(
        seed=7,
        fixture_identities=[info for info, _, _ in results.values()],
        snapshot_ids=snapshot_ids,
        verification_s3_endpoint=reader_settings["s3_endpoint"],
        verification_s3_metadata_paths=checked_locations,
    )


def test_catalog_failures_are_distinct(evidence, reader_settings):
    from pyiceberg.exceptions import (
        ForbiddenError,
        NoSuchNamespaceError,
        ServiceUnavailableError,
    )

    from discovery.iceberg import (
        IcebergCatalogUnavailable,
        IcebergMetadataAdapter,
        IcebergObjectNotFound,
        UnsupportedIcebergCapability,
    )

    class FailingCatalog:
        def __init__(self, error: Exception) -> None:
            self.error = error

        def list_tables(self, namespace):
            raise self.error

        def load_table(self, identifier):
            raise self.error

    # A bound socket without listen() reserves a port and refuses connections.
    with socket.socket() as endpoint:
        endpoint.bind(("127.0.0.1", 0))
        refused_port = endpoint.getsockname()[1]
        unreachable = reader_settings | {
            "uri": f"http://127.0.0.1:{refused_port}/catalog"
        }
        with pytest.raises(IcebergCatalogUnavailable) as caught:
            reader = IcebergMetadataAdapter.connect_rest("m08-offline", **unreachable)
            reader.list_tables(("demo",))
    evidence.check(
        "connection refusal has a cause", True, caught.value.__cause__ is not None
    )

    for error, expected in [
        (NotImplementedError("unsupported"), UnsupportedIcebergCapability),
        (NoSuchNamespaceError("absent"), IcebergObjectNotFound),
        (ServiceUnavailableError("unavailable"), IcebergCatalogUnavailable),
        (ForbiddenError("denied"), ForbiddenError),
    ]:
        adapter = IcebergMetadataAdapter(FailingCatalog(error), catalog_id="m08")
        with pytest.raises(expected) as rejected:
            adapter.list_tables(("demo",))
        evidence.check(
            "catalog failure category", expected.__name__, type(rejected.value).__name__
        )
        if expected is not ForbiddenError:
            evidence.check(
                "catalog failure retains original cause",
                True,
                rejected.value.__cause__ is error,
            )
