"""Generate reproducible integration tables in the local Iceberg warehouse."""

import fcntl
import json
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from importlib import import_module
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from discovery.artifacts import artifacts_dir

CATALOG = "lakehouse"
FORMAT_VERSION = 1
MAX_SEED = 2**32 - 1
TABLE_SPECS = {
    "customers": ("crm", (("customer_id", "BIGINT"), ("customer_name", "VARCHAR"))),
    "orders": ("sales", (("order_id", "BIGINT"), ("customer_id", "BIGINT"))),
    "customer_events": ("events", (("event_id", "BIGINT"), ("customer_id", "BIGINT"))),
}

TableNames = dict[str, tuple[str, str, str]]
FixtureRows = tuple[tuple[int, int | str], ...]


class FixtureError(RuntimeError):
    """A fixture set could not be verified, written, or published."""


def fixture_names(prefix: str) -> TableNames:
    """Return the qualified table names for a fixture prefix."""
    if (
        not isinstance(prefix, str)
        or re.fullmatch(r"[a-z][a-z0-9_]{0,39}", prefix) is None
    ):
        raise FixtureError("prefix must match [a-z][a-z0-9_]{0,39}")
    return {
        table: (CATALOG, f"{prefix}_{suffix}", table)
        for table, (suffix, _) in TABLE_SPECS.items()
    }


def fixture_rows(seed: int) -> dict[str, FixtureRows]:
    """Return the fixture rows in primary column order."""
    if type(seed) is not int or not 0 <= seed <= MAX_SEED:
        raise FixtureError(f"seed must be an integer between 0 and {MAX_SEED}")
    base = 1000 * seed
    return {
        "customers": ((base + 1, "Ada"), (base + 2, "Boris"), (base + 3, "Chen")),
        "orders": ((1, base + 1), (2, base + 2), (3, base + 2), (4, base + 3)),
        "customer_events": ((1, base + 101), (2, base + 102), (3, base + 103)),
    }


def _endpoint(variable: str, default: str) -> str:
    try:
        endpoint = urlsplit(os.getenv(variable, default))
        port = endpoint.port
    except ValueError as exc:
        raise FixtureError(f"{variable} must be a valid HTTP(S) endpoint") from exc
    if (
        endpoint.scheme not in {"http", "https"}
        or endpoint.hostname is None
        or endpoint.username is not None
        or endpoint.password is not None
        or endpoint.query != ""
        or endpoint.fragment != ""
    ):
        raise FixtureError(
            f"{variable} must be an HTTP(S) endpoint without credentials, query, or fragment"
        )
    host = endpoint.hostname
    if ":" in host:
        host = f"[{host}]"
    if port is not None and port != {"http": 80, "https": 443}[endpoint.scheme]:
        host = f"{host}:{port}"
    return urlunsplit((endpoint.scheme, host, endpoint.path.rstrip("/"), "", ""))


def _catalog_profile() -> dict[str, str]:
    uri = _endpoint("LAKEKEEPER_URL", "http://localhost:8181")
    if not uri.endswith("/catalog"):
        uri += "/catalog"
    return {
        "name": CATALOG,
        "warehouse": os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
        "uri": uri,
    }


def _sql_name(*parts: str) -> str:
    return ".".join('"' + part.replace('"', '""') + '"' for part in parts)


class _FixtureStore:
    def __init__(self, connection: Any, catalog: Any) -> None:
        self._connection = connection
        self._catalog = catalog

    def _query(
        self, sql: str, params: tuple[object, ...] | None = None
    ) -> list[list[Any]]:
        cursor = self._connection.cursor()
        try:
            cursor.execute(sql, params)
            return cursor.fetchall()
        finally:
            cursor.close()

    def list_namespaces(self) -> set[str]:
        return {
            names[0] for names in self._catalog.list_namespaces() if len(names) == 1
        }

    def list_objects(self, namespace: str) -> set[str]:
        information_schema = _sql_name(CATALOG, "information_schema", "tables")
        rows = self._query(
            f"SELECT table_name FROM {information_schema} WHERE table_schema = ?",
            (namespace,),
        )
        return {name for (name,) in rows}

    def table_metadata(self, namespace: str, table: str) -> dict[str, object]:
        iceberg_table = self._catalog.load_table((namespace, table))
        return {
            "table_uuid": str(iceberg_table.metadata.table_uuid),
            "snapshot_id": iceberg_table.metadata.current_snapshot_id,
            "metadata_location": iceberg_table.metadata_location,
        }

    def create_namespace(self, namespace: str) -> None:
        self._query(f"CREATE SCHEMA {_sql_name(CATALOG, namespace)}")

    def create_table(
        self, namespace: str, table: str, columns: tuple[tuple[str, str], ...]
    ) -> None:
        definition = ", ".join(
            f"{_sql_name(column)} {kind}" for column, kind in columns
        )
        self._query(
            f"CREATE TABLE {_sql_name(CATALOG, namespace, table)} ({definition}) "
            "WITH (format_version = 2, format = 'PARQUET')"
        )

    def insert_rows(self, namespace: str, table: str, rows: FixtureRows) -> None:
        values = ", ".join("(?, ?)" for _ in rows)
        params = tuple(value for row in rows for value in row)
        self._query(
            f"INSERT INTO {_sql_name(CATALOG, namespace, table)} VALUES {values}",
            params,
        )

    def drop_table(self, namespace: str, table: str) -> None:
        self._query(f"DROP TABLE {_sql_name(CATALOG, namespace, table)}")


@contextmanager
def _open_fixture_store() -> Iterator[_FixtureStore]:
    profile = _catalog_profile()
    trino = urlsplit(_endpoint("TRINO_URL", "http://localhost:8080"))
    catalog = import_module("pyiceberg.catalog").load_catalog(
        CATALOG, type="rest", uri=profile["uri"], warehouse=profile["warehouse"]
    )
    connection = import_module("trino.dbapi").connect(
        host=trino.hostname,
        port=trino.port or {"http": 80, "https": 443}[trino.scheme],
        http_scheme=trino.scheme,
        user="fixture_writer",
        catalog=CATALOG,
    )
    try:
        yield _FixtureStore(connection, catalog)
    finally:
        connection.close()


def _read_manifest_uuids(
    directory: Path, prefix: str, profile: dict[str, str], names: TableNames
) -> dict[str, str]:
    manifest_path = directory / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if (
            not isinstance(manifest, dict)
            or type(manifest.get("format_version")) is not int
            or manifest["format_version"] != FORMAT_VERSION
            or manifest.get("prefix") != prefix
            or manifest.get("catalog") != profile
        ):
            raise FixtureError("incompatible manifest header")
        fixture_rows(manifest["seed"])
        tables = manifest["tables"]
        if not isinstance(tables, dict) or tables.keys() != names.keys():
            raise FixtureError("incorrect table set")
        uuids = {}
        for role, (catalog, namespace, table) in names.items():
            entry = tables[role]
            if not isinstance(entry, dict) or (catalog, namespace, table) != (
                entry.get("catalog"),
                entry.get("namespace"),
                entry.get("table"),
            ):
                raise FixtureError(f"incorrect identity for {role}")
            _validate_table_metadata(entry)
            if type(entry.get("row_count")) is not int or entry["row_count"] <= 0:
                raise FixtureError(f"incorrect row count for {role}")
            uuids[role] = entry["table_uuid"]
        return uuids
    except OSError as exc:
        detail = type(exc).__name__
    except (ValueError, KeyError):
        detail = "invalid manifest contents"
    except FixtureError as exc:
        detail = str(exc)
    raise FixtureError(
        f"cannot reset from manifest {manifest_path}: {detail}"
    ) from None


def _validate_table_metadata(metadata: dict[str, object]) -> None:
    table_uuid = metadata.get("table_uuid")
    location = metadata.get("metadata_location")
    if (
        not isinstance(table_uuid, str)
        or table_uuid == ""
        or type(metadata.get("snapshot_id")) is not int
        or not isinstance(location, str)
        or location == ""
    ):
        raise FixtureError("incomplete Iceberg table metadata")


def _verify_table_uuid(
    store: _FixtureStore, namespace: str, table: str, expected_uuid: str
) -> None:
    if store.table_metadata(namespace, table).get("table_uuid") != expected_uuid:
        raise FixtureError(
            f"Iceberg table UUID mismatch for {CATALOG}.{namespace}.{table}"
        )


def _verify_namespaces(
    store: _FixtureStore,
    directory: Path,
    prefix: str,
    profile: dict[str, str],
    names: TableNames,
    *,
    reset: bool,
) -> dict[str, str]:
    target_namespaces = {namespace for _, namespace, _ in names.values()}
    present = store.list_namespaces() & target_namespaces
    if not reset:
        if len(present) > 0:
            raise FixtureError(
                f"fixture schema already exists: {', '.join(sorted(present))}"
            )
        if directory.exists() or directory.is_symlink():
            raise FixtureError(f"fixture output already exists: {directory}")
        return {}

    if directory.is_symlink():
        raise FixtureError(f"fixture output is a symbolic link: {directory}")
    uuids = _read_manifest_uuids(directory, prefix, profile, names)
    if present != target_namespaces:
        missing = ", ".join(sorted(target_namespaces - present))
        raise FixtureError(f"fixture schema missing: {missing}")
    for role, (_, namespace, table) in names.items():
        if store.list_objects(namespace) != {table}:
            raise FixtureError(
                f"unexpected objects in fixture schema {CATALOG}.{namespace}"
            )
        _verify_table_uuid(store, namespace, table, uuids[role])
    return uuids


def _write_json(path: Path, contents: dict[str, Any]) -> None:
    temporary_path = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(contents, temporary, indent=2)
            temporary.write("\n")
        temporary_path.replace(path)
    finally:
        if temporary_path is not None:
            with suppress(FileNotFoundError):
                temporary_path.unlink()


def _ground_truth(seed: int) -> dict[str, Any]:
    return {
        "format_version": FORMAT_VERSION,
        "seed": seed,
        "relations": [
            {
                "source": {"table": source, "column": "customer_id"},
                "target": {"table": "customers", "column": "customer_id"},
                "expected": expected,
            }
            for source, expected in (("orders", True), ("customer_events", False))
        ],
    }


def write_fixtures(
    prefix: str,
    seed: int,
    *,
    reset: bool = False,
    output_dir: Path | None = None,
) -> Path:
    """Write and verify an Iceberg fixture set, returning its manifest path."""
    names = fixture_names(prefix)
    rows = fixture_rows(seed)
    profile = _catalog_profile()
    if output_dir is None:
        output_dir = artifacts_dir() / "fixtures"
    directory = output_dir / prefix
    manifest_path = directory / "manifest.json"
    completed: list[str] = []
    stage = f"locking fixture output {directory}"
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        with (output_dir / f".{prefix}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            stage = "connecting to the integration warehouse"
            with _open_fixture_store() as store:
                stage = f"checking fixture set {prefix}"
                uuids = _verify_namespaces(
                    store, directory, prefix, profile, names, reset=reset
                )
                if reset:
                    for role, (catalog, namespace, table) in names.items():
                        stage = f"dropping {catalog}.{namespace}.{table}"
                        _verify_table_uuid(store, namespace, table, uuids[role])
                        store.drop_table(namespace, table)
                        completed.append(stage)

                tables = {}
                for role, (catalog, namespace, table) in names.items():
                    if not reset:
                        stage = f"creating schema {catalog}.{namespace}"
                        store.create_namespace(namespace)
                        completed.append(stage)
                    qualified_name = f"{catalog}.{namespace}.{table}"
                    stage = f"creating table {qualified_name}"
                    store.create_table(namespace, table, TABLE_SPECS[role][1])
                    completed.append(stage)
                    stage = f"inserting rows into {qualified_name}"
                    store.insert_rows(namespace, table, rows[role])
                    completed.append(stage)
                    stage = f"reading Iceberg metadata for {qualified_name}"
                    metadata = store.table_metadata(namespace, table)
                    _validate_table_metadata(metadata)
                    tables[role] = {
                        "catalog": catalog,
                        "namespace": namespace,
                        "table": table,
                        "table_uuid": metadata["table_uuid"],
                        "snapshot_id": metadata["snapshot_id"],
                        "metadata_location": metadata["metadata_location"],
                        "row_count": len(rows[role]),
                    }
                stage = "closing the integration warehouse connection"
            stage = f"publishing fixture files in {directory}"
            directory.mkdir(exist_ok=reset)
            _write_json(directory / "ground_truth.json", _ground_truth(seed))
            _write_json(
                manifest_path,
                {
                    "format_version": FORMAT_VERSION,
                    "seed": seed,
                    "prefix": prefix,
                    "catalog": profile,
                    "tables": tables,
                },
            )
    except Exception as exc:  # noqa: BLE001 - prevent backend errors from leaking into the CLI.
        actions = ", ".join(completed) if len(completed) > 0 else "none"
        detail = str(exc) if isinstance(exc, FixtureError) else type(exc).__name__
        raise FixtureError(
            f"{stage} failed: {detail}. Completed changes: {actions}"
        ) from None
    return manifest_path
