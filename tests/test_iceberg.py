import json
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from discovery.iceberg import (
    IcebergCatalogUnavailable,
    IcebergMetadataAdapter,
    UnsupportedIcebergCapability,
)

NAMESPACE = ("sales.eu", "latest")
TABLE = (*NAMESPACE, "order.items")
TABLE_UUID = UUID("294bc4cb-f736-4ab2-8ff8-e44f7f295884")
FIRST_SNAPSHOT = 2**60 + 1
CURRENT_SNAPSHOT = 2**60 + 7
LOCATION = "s3://warehouse/orders/metadata/00001.metadata.json"
SCHEMA = {
    "type": "struct",
    "schema-id": 3,
    "identifier-field-ids": [],
    "fields": [
        {
            "id": 7,
            "name": "order",
            "required": True,
            "type": {
                "type": "struct",
                "fields": [
                    {"id": 11, "name": "amount", "required": False, "type": "long"}
                ],
            },
        },
    ],
}


class Schema:
    def __init__(self, value: dict[str, Any]) -> None:
        self.value = value
        self.schema_id = value["schema-id"]

    def model_dump(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs["by_alias"]
        return self.value

    def model_dump_json(self, **kwargs: Any) -> str:
        return json.dumps(self.model_dump(**kwargs))


class Catalog:
    def __init__(self, table: "Table") -> None:
        self.table = table
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def list_tables(self, namespace: tuple[str, ...]) -> list[tuple[str, ...]]:
        self.calls.append(("list_tables", namespace))
        if namespace == NAMESPACE:
            return [TABLE, (*NAMESPACE, "another")]
        return []

    def load_table(self, identifier: tuple[str, ...]) -> "Table":
        self.calls.append(("load_table", identifier))
        return self.table


class Table:
    def __init__(self) -> None:
        self.metadata_location = LOCATION
        self.metadata = SimpleNamespace(
            table_uuid=TABLE_UUID,
            format_version=2,
            current_schema_id=3,
            default_spec_id=8,
            current_snapshot_id=CURRENT_SNAPSHOT,
            schemas=[Schema(SCHEMA)],
            refs={
                "main": SimpleNamespace(
                    snapshot_ref_type="branch", snapshot_id=CURRENT_SNAPSHOT
                ),
                "release": SimpleNamespace(
                    snapshot_ref_type="tag", snapshot_id=FIRST_SNAPSHOT
                ),
            },
            snapshots=[
                SimpleNamespace(
                    snapshot_id=FIRST_SNAPSHOT,
                    parent_snapshot_id=None,
                    timestamp_ms=1700000000000,
                    schema_id=None,
                    manifest_list="s3://warehouse/orders/metadata/first.avro",
                ),
                SimpleNamespace(
                    snapshot_id=CURRENT_SNAPSHOT,
                    parent_snapshot_id=FIRST_SNAPSHOT,
                    timestamp_ms=1700001000000,
                    schema_id=3,
                    manifest_list="s3://warehouse/orders/metadata/current.avro",
                ),
            ],
        )

    def schema(self) -> Schema:
        return self.metadata.schemas[0]

    def refs(self) -> dict[str, Any]:
        return self.metadata.refs

    def snapshots(self) -> list[Any]:
        return self.metadata.snapshots


@pytest.fixture
def catalog() -> Catalog:
    return Catalog(Table())


def test_list_tables_sorts_identifiers_and_preserves_namespace_components(catalog):
    adapter = IcebergMetadataAdapter(catalog, catalog_id="warehouse")

    assert adapter.list_tables(NAMESPACE) == [
        [*NAMESPACE, "another"],
        list(TABLE),
    ]
    assert adapter.list_tables(("empty",)) == []
    assert catalog.calls == [("list_tables", NAMESPACE), ("list_tables", ("empty",))]


def test_load_table_returns_one_complete_serializable_metadata_version(catalog):
    adapter = IcebergMetadataAdapter(catalog, catalog_id="warehouse")

    result = adapter.load_table(TABLE)

    assert catalog.calls == [("load_table", TABLE)]
    assert json.loads(json.dumps(result)) == result
    assert type(result["current_snapshot_id"]) is int
    assert result == {
        "catalog_id": "warehouse",
        "identifier": list(TABLE),
        "table_uuid": str(TABLE_UUID),
        "format_version": 2,
        "metadata_location": LOCATION,
        "schema_id": 3,
        "partition_spec_id": 8,
        "schema": SCHEMA,
        "current_snapshot_id": CURRENT_SNAPSHOT,
        "refs": {
            "main": {"type": "branch", "snapshot_id": CURRENT_SNAPSHOT},
            "release": {"type": "tag", "snapshot_id": FIRST_SNAPSHOT},
        },
        "snapshots": [
            {
                "snapshot_id": FIRST_SNAPSHOT,
                "parent_snapshot_id": None,
                "timestamp_ms": 1700000000000,
                "schema_id": None,
                "manifest_list": "s3://warehouse/orders/metadata/first.avro",
            },
            {
                "snapshot_id": CURRENT_SNAPSHOT,
                "parent_snapshot_id": FIRST_SNAPSHOT,
                "timestamp_ms": 1700001000000,
                "schema_id": 3,
                "manifest_list": "s3://warehouse/orders/metadata/current.avro",
            },
        ],
    }
    assert adapter.list_refs(TABLE) == result["refs"]
    assert adapter.list_snapshots(TABLE) == result["snapshots"]
    assert catalog.calls == [("load_table", TABLE)] * 3


def test_renames_preserve_identity_and_metadata_location_versions(catalog):
    adapter = IcebergMetadataAdapter(catalog, catalog_id="warehouse")
    before = adapter.load_table(TABLE)
    renamed = json.loads(json.dumps(SCHEMA))
    renamed["fields"][0]["name"] = "purchase"
    renamed["fields"][0]["type"]["fields"][0]["name"] = "total"
    catalog.table.metadata.schemas = [Schema(renamed)]
    catalog.table.metadata_location = LOCATION.replace("00001", "00002")

    after = adapter.load_table((*NAMESPACE, "renamed.items"))

    assert after["identifier"] != before["identifier"]
    assert (after["catalog_id"], after["table_uuid"]) == (
        before["catalog_id"],
        before["table_uuid"],
    )
    assert after["schema"] == renamed
    assert after["metadata_location"] != before["metadata_location"]
    assert after["current_snapshot_id"] == before["current_snapshot_id"]


def test_empty_table_has_no_synthetic_snapshot_or_refs(catalog):
    catalog.table.metadata.current_snapshot_id = None
    catalog.table.metadata.refs = {}
    catalog.table.metadata.snapshots = []
    adapter = IcebergMetadataAdapter(catalog, catalog_id="warehouse")

    result = adapter.load_table(TABLE)

    assert result["current_snapshot_id"] is None
    assert result["snapshots"] == adapter.list_snapshots(TABLE) == []
    assert result["refs"] == adapter.list_refs(TABLE) == {}


@pytest.mark.parametrize(
    ("operation", "identifier"),
    [
        ("list_tables", ()),
        ("list_tables", ("sales", "")),
        ("load_table", ("table",)),
        ("list_refs", ("", "table")),
        ("list_snapshots", ("sales", "")),
    ],
)
def test_invalid_components_fail_before_catalog_call(catalog, operation, identifier):
    adapter = IcebergMetadataAdapter(catalog, catalog_id="warehouse")

    with pytest.raises(ValueError):
        getattr(adapter, operation)(identifier)

    assert catalog.calls == []


def test_empty_catalog_id_is_invalid(catalog):
    with pytest.raises(ValueError):
        IcebergMetadataAdapter(catalog, catalog_id="")


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (TimeoutError, IcebergCatalogUnavailable),
        (ConnectionError, IcebergCatalogUnavailable),
        (NotImplementedError, UnsupportedIcebergCapability),
    ],
)
def test_catalog_failures_keep_original_cause(catalog, monkeypatch, failure, expected):
    error = failure("catalog call failed")

    def fail(namespace):
        raise error

    monkeypatch.setattr(catalog, "list_tables", fail)

    with pytest.raises(expected) as caught:
        IcebergMetadataAdapter(catalog, catalog_id="warehouse").list_tables(NAMESPACE)

    assert caught.value.__cause__ is error


def test_unsupported_format_version_is_explicit(catalog):
    catalog.table.metadata.format_version = 1

    with pytest.raises(UnsupportedIcebergCapability):
        IcebergMetadataAdapter(catalog, catalog_id="warehouse").load_table(TABLE)


def test_import_requires_no_pyiceberg_dependency():
    script = """
import importlib.abc
import sys

class NoIceberg(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] == 'pyiceberg':
            raise AssertionError(fullname)

sys.meta_path.insert(0, NoIceberg())
from discovery.iceberg import IcebergMetadataAdapter
assert set(IcebergMetadataAdapter.CAPABILITIES) == {
    'list_tables', 'load_table', 'list_refs', 'list_snapshots',
}
"""
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, result.stderr


def test_rest_factory_passes_file_io_and_catalog_configuration(catalog, monkeypatch):
    calls = []

    def load_catalog(name, **properties):
        calls.append((name, properties))
        return catalog

    pyiceberg = ModuleType("pyiceberg")
    pyiceberg.__path__ = []
    catalog_module = ModuleType("pyiceberg.catalog")
    monkeypatch.setattr(catalog_module, "load_catalog", load_catalog, raising=False)
    monkeypatch.setitem(sys.modules, "pyiceberg", pyiceberg)
    monkeypatch.setitem(sys.modules, "pyiceberg.catalog", catalog_module)

    adapter = IcebergMetadataAdapter.connect_rest(
        "warehouse",
        uri="http://catalog:8181/catalog",
        warehouse="physical-warehouse",
        s3_endpoint="http://storage:8333",
        s3_region="us-east-1",
        s3_access_key="reader",
        s3_secret_key="test-only",
    )

    assert adapter.load_table(TABLE)["catalog_id"] == "warehouse"
    assert len(calls) == 1
    _, properties = calls[0]
    assert properties == {
        "type": "rest",
        "uri": "http://catalog:8181/catalog",
        "warehouse": "physical-warehouse",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "s3.endpoint": "http://storage:8333",
        "s3.region": "us-east-1",
        "s3.access-key-id": "reader",
        "s3.secret-access-key": "test-only",
    }
