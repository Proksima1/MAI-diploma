"""Verify Iceberg snapshot profiles, PostgreSQL publication and GET accounting."""

import asyncio
import json
import os
import subprocess
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from importlib import import_module
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import Engine
from test_m11 import (
    DELETE_KEY,
    OVERWRITE_ROWS,
    S1_ROWS,
    WRITER_JAR,
    _arrow_rows,
    _load_pin,
)
from test_m11 import (
    appended_table as _m11_appended_table,
)
from test_m11 import (
    live_table as _m11_live_table,
)
from test_m19 import engine as _m19_engine
from test_m19 import isolated_engine as _m19_isolated_engine

from discovery.contracts import TableIdentity, TableVersion
from discovery.db import JobRepository
from discovery.db.budgets import BudgetRepository
from discovery.db.jobs import JobLease, LeaseLostError
from discovery.db.schema import (
    BUDGET_DIMENSIONS,
    budget_ledger,
    budget_reservations,
    jobs,
)
from discovery.direct_read import AccountedS3Reader
from discovery.fixtures import write_fixtures
from discovery.iceberg import IcebergMetadataAdapter

appended_table = _m11_appended_table
live_table = _m11_live_table
engine = _m19_engine
isolated_engine = _m19_isolated_engine

WAREHOUSE = "m21_warehouse"
DOMAIN = "m21_domain"
SOURCE = "lakehouse"
LEASE_DURATION = timedelta(minutes=3)
LIMITS = dict.fromkeys(BUDGET_DIMENSIONS, 1 << 32)


@dataclass(frozen=True)
class Pin:
    identity: TableIdentity
    version: TableVersion


def _pin(adapter: IcebergMetadataAdapter, identifier: tuple[str, str]) -> Pin:
    info = adapter.load_table(identifier)
    return Pin(
        TableIdentity.model_validate(
            {"catalog_id": SOURCE, "table_uuid": info["table_uuid"]}
        ),
        TableVersion.model_validate(
            {
                "metadata_location": info["metadata_location"],
                "schema_id": info["schema_id"],
                "partition_spec_id": info["partition_spec_id"],
                "snapshot_id": info["current_snapshot_id"],
                "ref": "main",
            }
        ),
    )


def _claim(engine: Engine, pin: Pin) -> JobLease:
    repository = JobRepository(engine)
    repository.enqueue(
        job_type="collect_table_profile",
        idempotency_key=uuid4().hex,
        payload={"table_identity": pin.identity.model_dump(mode="json")},
        target_version=pin.version.model_dump(mode="json"),
    )
    lease = repository.claim(owner="m21", lease_duration=LEASE_DURATION)
    assert lease is not None
    return lease


def _expire(engine: Engine, lease: JobLease) -> None:
    with engine.begin() as connection:
        connection.execute(
            update(jobs)
            .where(jobs.c.id == lease.job.id)
            .values(lease_expires_at=text("clock_timestamp() - interval '1 second'"))
        )


class ProfilingRun:
    def __init__(self, engine: Engine, evidence: Any) -> None:
        self.engine = engine
        self.evidence = evidence
        self.budget = BudgetRepository(engine)
        self.calls: list[tuple[str, str, int]] = []
        self.profiles: Any = None
        self.runner = asyncio.Runner()
        self.upstream = httpx.AsyncClient(timeout=10, trust_env=False)
        self.allowed: dict[str, tuple[str, str]] = {}
        self.replace: Callable[[str], httpx.Response | None] | None = None
        self.reader = AccountedS3Reader(
            endpoint=os.environ["S3_ENDPOINT"],
            access_key_id=os.environ["S3_READER_ACCESS_KEY"],
            secret_access_key=os.environ["S3_READER_SECRET_KEY"],
            region=os.getenv("S3_REGION", "us-east-1"),
            transport=httpx.MockTransport(self.forward),
        )
        self.collector: Any = None
        self.budget.put_policy("m21-domain", WAREHOUSE, DOMAIN, LIMITS)
        self.budget.put_policy("m21-warehouse", WAREHOUSE, None, LIMITS)

    def collect(
        self,
        lease: JobLease,
        allowed: dict[str, str],
        *,
        replace: Callable[[str], httpx.Response | None] | None = None,
    ) -> Any:
        self.allowed = {
            f"/{parts.netloc}{unquote(parts.path)}": (uri, kind)
            for uri, kind in allowed.items()
            for parts in (urlsplit(uri),)
        }
        self.replace = replace
        self.calls.clear()
        self.evidence.record(
            allowed_metadata=allowed,
            fixture_identities=[lease.job.payload],
            target_version=lease.job.target_version,
            job_id=str(lease.job.id),
            attempt=lease.attempt_no,
        )
        if self.collector is None:
            self.profiles = import_module("discovery.profiles")
            self.collector = self.profiles.ProfileCollector(
                budget=self.budget,
                reader=self.reader,
                repository=self.profiles.ProfileRepository(self.engine),
                cache=self.profiles.ProfileCache(),
            )
        return self.runner.run(
            self.collector.collect(lease=lease, warehouse=WAREHOUSE, domain=DOMAIN)
        )

    async def forward(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert not request.url.query
        uri, kind = self.allowed[request.url.path]
        response = self.replace(uri) if self.replace is not None else None
        if response is None:
            response = await self.upstream.send(request)
        self.calls.append((uri, kind, len(response.content)))
        return response

    def close(self) -> None:
        self.runner.run(self.reader.__aexit__(None, None, None))
        self.runner.run(self.upstream.aclose())
        self.runner.close()

    def ledger(self, lease: JobLease) -> list[dict[str, Any]]:
        with self.engine.connect() as connection:
            entries = connection.execute(
                select(
                    budget_ledger.c.operation,
                    budget_ledger.c.state,
                    budget_ledger.c.outcome,
                    budget_ledger.c.actual,
                    budget_reservations.c.action_key,
                    budget_reservations.c.source,
                    budget_reservations.c.estimate,
                )
                .join(budget_reservations)
                .where(
                    budget_ledger.c.job_id == lease.job.id,
                    budget_ledger.c.attempt_no == lease.attempt_no,
                )
            ).mappings()
            return [dict(row) for row in entries]

    def check_io(
        self, lease: JobLease, expected: set[str], *, outcome: str = "success"
    ) -> None:
        rows = self.ledger(lease)
        self.evidence.record(
            **{
                f"io_{lease.job.id}_{lease.attempt_no}": {
                    "calls": self.calls,
                    "ledger": rows,
                }
            }
        )
        self.evidence.check(
            "Exact GET paths", sorted(expected), sorted(uri for uri, _, _ in self.calls)
        )
        self.evidence.check(
            "One ledger row per metadata GET", len(self.calls), len(rows)
        )
        for uri, kind, size in self.calls:
            matching = [row for row in rows if uri in row["action_key"]]
            self.evidence.check(f"One ledger row for {kind} {uri}", 1, len(matching))
            row = matching[0]
            self.evidence.check(
                f"GET charge for {uri}",
                ("direct", "GET", "finalized", outcome, 1, size, 0, 0),
                (
                    row["source"],
                    row["operation"],
                    row["state"],
                    row["outcome"],
                    row["actual"]["metadata_requests"],
                    row["actual"]["metadata_bytes"],
                    row["actual"]["query_count"],
                    row["actual"]["physical_input_bytes"],
                ),
            )
            assert kind in row["action_key"]
            assert str(lease.job.id) in row["action_key"]
            assert row["estimate"]["metadata_requests"] == 1
            assert row["estimate"]["metadata_bytes"] > 0
            assert row["estimate"]["wall_ms"] > 0
            assert row["estimate"]["physical_input_bytes"] == 0

    def stored(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        with self.engine.connect() as connection:
            files = connection.execute(
                text("SELECT * FROM file_metrics ORDER BY file_path")
            ).mappings()
            columns = connection.execute(
                text("SELECT * FROM column_profiles ORDER BY field_id")
            ).mappings()
            return [dict(row) for row in files], [dict(row) for row in columns]


@pytest.fixture
def run(engine: Engine, evidence: Any) -> Iterator[ProfilingRun]:
    profiling = ProfilingRun(engine, evidence)
    try:
        yield profiling
    finally:
        profiling.close()


def _metadata(
    table: Any, pin: Pin
) -> tuple[dict[str, str], dict[str, tuple[Any, ...]]]:
    from pyiceberg.manifest import ManifestEntryStatus

    paths = {pin.version.metadata_location: "metadata"}
    files = {}
    snapshot = table.snapshot_by_id(pin.version.snapshot_id)
    if snapshot is not None:
        paths[snapshot.manifest_list] = "manifest_list"
        for manifest in snapshot.manifests(table.io):
            paths[manifest.manifest_path] = "manifest"
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=False):
                if entry.status != ManifestEntryStatus.DELETED:
                    file = entry.data_file
                    files[file.file_path] = (
                        ("data", "position", "equality")[int(file.content)],
                        manifest.manifest_path,
                        manifest.partition_spec_id,
                        file.record_count,
                        file.file_size_in_bytes,
                    )
    return paths, files


def _complete(
    run: ProfilingRun,
    result: Any,
    pin: Pin,
    lease: JobLease,
    files: dict[str, tuple[Any, ...]],
    field_ids: set[int],
    *,
    physical: int,
    deletes: tuple[str, ...] = (),
) -> None:
    run.evidence.check(
        "Pinned collection result",
        (
            pin.identity,
            pin.version,
            "snapshot",
            "complete",
            sum(row[0] == "data" for row in files.values()),
            physical,
            None if deletes else physical,
            list(deletes),
        ),
        (
            result.table_identity,
            result.table_version,
            result.scope,
            result.status,
            result.data_file_count,
            result.physical_row_count,
            result.live_row_count,
            list(result.delete_kinds),
        ),
    )
    with run.engine.connect() as connection:
        attempt = (
            connection.execute(
                text(
                    "SELECT status, result FROM job_attempts WHERE job_id = :id AND attempt_no = :n"
                ),
                {"id": lease.job.id, "n": lease.attempt_no},
            )
            .mappings()
            .one()
        )
    run.evidence.check("Job attempt completed", "succeeded", attempt["status"])
    run.evidence.check(
        "Job result published with pin",
        pin.version.model_dump(mode="json"),
        attempt["result"]["table_version"],
    )
    _check_stored(run, pin, files, field_ids)


def _check_stored(
    run: ProfilingRun, pin: Pin, files: dict[str, tuple[Any, ...]], field_ids: set[int]
) -> None:
    persisted_files, persisted_columns = run.stored()
    identity, version = (
        pin.identity.model_dump(mode="json"),
        pin.version.model_dump(mode="json"),
    )
    file_rows = [row for row in persisted_files if row["table_version"] == version]
    columns = [row for row in persisted_columns if row["table_version"] == version]
    run.evidence.check("One row per pinned file", len(files), len(file_rows))
    run.evidence.check(
        "Pinned file facts",
        files,
        {
            row["file_path"]: (
                row["content"],
                row["manifest_path"],
                row["partition_spec_id"],
                row["record_count"],
                row["file_size_in_bytes"],
            )
            for row in file_rows
        },
    )
    run.evidence.check(
        "Pinned schema field IDs",
        sorted(field_ids),
        [row["field_id"] for row in columns],
    )
    for row in [*file_rows, *columns]:
        run.evidence.check("Persisted table identity", identity, row["table_identity"])
    for row in columns:
        run.evidence.check(
            "Persisted column identity",
            {"table_uuid": identity["table_uuid"], "field_id": row["field_id"]},
            row["column_identity"],
        )
        run.evidence.check(
            "NDV quality and value",
            ("unknown", None),
            (row["metrics"]["ndv"]["quality"], row["metrics"]["ndv"]["value"]),
        )
    run.evidence.record(
        **{
            f"profile_{pin.version.metadata_location}": {
                "version": version,
                "columns": columns,
                "files": file_rows,
            }
        }
    )


def _catalog(host_rest_catalog: Any) -> Any:
    return host_rest_catalog(
        "m21",
        type="rest",
        uri=os.environ["LAKEKEEPER_URL"].rstrip("/").removesuffix("/catalog")
        + "/catalog",
        warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
        **{
            "s3.endpoint": os.environ["S3_ENDPOINT"],
            "s3.region": os.getenv("S3_REGION", "us-east-1"),
            "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
            "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
        },
    )


@pytest.fixture
def customers(host_rest_catalog: Any, evidence: Any) -> Iterator[tuple[Any, Pin, int]]:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1"
    prefix = f"m21_{uuid4().hex}"
    catalog = _catalog(host_rest_catalog)
    try:
        manifest = json.loads(write_fixtures(prefix, seed=7).read_bytes())
        fixture = manifest["tables"]["customers"]
        identifier = (fixture["namespace"], fixture["table"])
        table = catalog.load_table(identifier)
        pin = _pin(IcebergMetadataAdapter(catalog, catalog_id=SOURCE), identifier)
        evidence.check(
            "M07 fixture identity, metadata location and snapshot match the M08 pin",
            (
                fixture["table_uuid"],
                fixture["metadata_location"],
                fixture["snapshot_id"],
            ),
            (
                str(pin.identity.table_uuid),
                pin.version.metadata_location,
                pin.version.snapshot_id,
            ),
        )
        evidence.record(fixture_manifest=manifest)
        yield table, pin, fixture["row_count"]
    finally:
        for role in ("crm", "sales", "events"):
            namespace = (f"{prefix}_{role}",)
            if namespace in catalog.list_namespaces():
                for identifier in catalog.list_tables(namespace):
                    catalog.drop_table(identifier)
                catalog.drop_namespace(namespace)


def test_fixture_profiles_reuse_manifests_across_pinned_metadata_versions(
    customers: tuple[Any, Pin, int], run: ProfilingRun
) -> None:
    table, pin, rows = customers
    paths, files = _metadata(table, pin)
    field_ids = {field.field_id for field in table.schema().fields}
    cold = _claim(run.engine, pin)

    result = run.collect(cold, paths)

    _complete(run, result, pin, cold, files, field_ids, physical=rows)
    run.check_io(cold, set(paths))
    run.evidence.check(
        "Cold cache", (0, len(paths)), (result.cache_hits, result.cache_misses)
    )
    warm = _claim(run.engine, pin)
    result = run.collect(warm, paths)
    _complete(run, result, pin, warm, files, field_ids, physical=rows)
    run.check_io(warm, set())
    run.evidence.check(
        "Warm cache", (len(paths), 0), (result.cache_hits, result.cache_misses)
    )

    with table.update_schema() as schema:
        schema.rename_column("customer_name", "renamed_customer_name")
    table.refresh()
    version = pin.version.model_copy(
        update={
            "metadata_location": table.metadata_location,
            "schema_id": table.schema().schema_id,
        }
    )
    revised = Pin(pin.identity, version)
    run.evidence.check(
        "Schema commit retains the snapshot",
        pin.version.snapshot_id,
        table.current_snapshot().snapshot_id,
    )
    assert revised.version.metadata_location != pin.version.metadata_location
    next_paths, next_files = _metadata(table, revised)
    newer = _claim(run.engine, revised)
    result = run.collect(newer, next_paths)

    _complete(run, result, revised, newer, next_files, field_ids, physical=rows)
    run.check_io(newer, {version.metadata_location})
    _check_stored(run, pin, files, field_ids)
    run.evidence.check(
        "Schema commit reuses the manifest objects",
        (len(paths) - 1, 1),
        (result.cache_hits, result.cache_misses),
    )


@pytest.mark.parametrize("operation", ["position", "equality", "overwrite"])
def test_profile_preserves_history_and_handles_m11_file_changes(
    live_table: Any,
    appended_table: Any,
    run: ProfilingRun,
    operation: str,
) -> None:
    writer, initial, first, original_paths = appended_table
    if operation == "position":
        live_table.writer.execute(
            f"DELETE FROM {live_table.qualified_name} WHERE id = {DELETE_KEY}"
        ).fetchall()
    elif operation == "equality":
        assert WRITER_JAR.is_file()
        completed = subprocess.run(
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
            timeout=90,
            check=False,
        )
        run.evidence.check(
            "Equality delete fixture writer succeeded", 0, completed.returncode
        )
        run.evidence.record(equality_writer=json.loads(completed.stdout))
    else:
        writer.overwrite(_arrow_rows(OVERWRITE_ROWS))
    table, _, second = _load_pin(live_table, run.evidence)
    before, after = (
        Pin(first.identity, first.version),
        Pin(second.identity, second.version),
    )
    old_paths, old_files = _metadata(table, before)
    paths, files = _metadata(table, after)
    ids = {field.field_id for field in table.schema().fields}
    old_lease = _claim(run.engine, before)

    original = run.collect(old_lease, old_paths)
    _complete(run, original, before, old_lease, old_files, ids, physical=len(S1_ROWS))
    run.check_io(old_lease, set(old_paths))
    new_lease = _claim(run.engine, after)
    result = run.collect(new_lease, paths)

    kinds = () if operation == "overwrite" else (operation,)
    physical = len(S1_ROWS) if kinds else len(OVERWRITE_ROWS)
    _complete(
        run, result, after, new_lease, files, ids, physical=physical, deletes=kinds
    )
    run.check_io(new_lease, set(paths) - set(old_paths))
    run.evidence.check(
        "Only the expected delete files are active",
        list(kinds),
        sorted(row[0] for row in files.values() if row[0] != "data"),
    )
    active_data = {path for path, row in files.items() if row[0] == "data"}
    run.evidence.check(
        "Original data files survive only row deletes",
        bool(kinds),
        bool(active_data & set(original_paths)),
    )
    _check_stored(run, before, old_files, ids)


@pytest.fixture
def empty_table(host_rest_catalog: Any) -> Iterator[tuple[Any, Pin]]:
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    catalog = _catalog(host_rest_catalog)
    identifier = (os.getenv("LAKEKEEPER_NAMESPACE", "demo"), f"m21_empty_{uuid4().hex}")
    table = catalog.create_table(identifier, Schema(NestedField(1, "id", LongType())))
    try:
        yield (
            table,
            _pin(IcebergMetadataAdapter(catalog, catalog_id=SOURCE), identifier),
        )
    finally:
        catalog.drop_table(identifier)


def test_empty_snapshot_publishes_one_set_of_column_profiles(
    empty_table: tuple[Any, Pin], run: ProfilingRun
) -> None:
    table, pin = empty_table
    assert pin.version.snapshot_id is None
    ids = {field.field_id for field in table.schema().fields}
    allowed = {pin.version.metadata_location: "metadata"}
    first = _claim(run.engine, pin)

    initial = run.collect(first, allowed)
    _complete(run, initial, pin, first, {}, ids, physical=0)
    run.check_io(first, set(allowed))
    second = _claim(run.engine, pin)
    result = run.collect(second, allowed)

    _complete(run, result, pin, second, {}, ids, physical=0)
    run.check_io(second, set())


def test_budget_refusal_preserves_published_profile_and_performs_no_get(
    customers: tuple[Any, Pin, int], run: ProfilingRun
) -> None:
    table, pin, _ = customers
    paths, _ = _metadata(table, pin)
    initial = _claim(run.engine, pin)
    run.collect(initial, paths)
    stored = run.stored()
    with table.transaction() as transaction:
        transaction.set_properties({"m21.fixture": "budget"})
    table.refresh()
    changed = Pin(
        pin.identity,
        pin.version.model_copy(update={"metadata_location": table.metadata_location}),
    )
    expected_paths, _ = _metadata(table, changed)
    run.budget.put_policy(
        "m21-domain", WAREHOUSE, DOMAIN, LIMITS | {"metadata_requests": 0}
    )
    lease = _claim(run.engine, changed)

    deferred = run.collect(lease, expected_paths)

    run.evidence.check(
        "Admission refusal",
        ("deferred", "insufficient_budget"),
        (deferred.status, deferred.reason),
    )
    run.check_io(lease, set())
    run.evidence.check(
        "Previously committed profile and no partial writes", stored, run.stored()
    )


@pytest.mark.parametrize("failure", ["wrong-pin", "malformed-manifest", "s3"])
def test_failed_collection_charges_started_requests_and_can_retry(
    customers: tuple[Any, Pin, int], run: ProfilingRun, failure: str
) -> None:
    table, pin, rows = customers
    paths, files = _metadata(table, pin)
    metadata_uri = pin.version.metadata_location
    if failure == "wrong-pin":
        target = Pin(
            pin.identity.model_copy(update={"table_uuid": uuid4()}), pin.version
        )
    else:
        target = pin
    lease = _claim(run.engine, target)

    def replace(uri: str) -> httpx.Response | None:
        if failure == "s3" and uri == metadata_uri:
            return httpx.Response(503)
        if failure == "malformed-manifest" and paths[uri] == "manifest":
            return httpx.Response(200, content=b"invalid avro")
        return None

    with pytest.raises((ValueError, RuntimeError, httpx.HTTPError)):
        run.collect(lease, paths, replace=replace)

    expected = set(paths) if failure == "malformed-manifest" else {metadata_uri}
    run.check_io(lease, expected, outcome="failed" if failure == "s3" else "success")
    run.evidence.check("Failed collection publishes nothing", ([], []), run.stored())
    if failure == "s3":
        JobRepository(run.engine).retry(
            lease, error="fixture transport failure", delay=timedelta(), max_attempts=2
        )
        retry = JobRepository(run.engine).claim(
            owner="m21", lease_duration=LEASE_DURATION
        )
        assert retry is not None
        run.evidence.check(
            "Retry increments attempt on the same job",
            (lease.job.id, 2),
            (retry.job.id, retry.attempt_no),
        )
        result = run.collect(retry, paths)
        _complete(
            run,
            result,
            pin,
            retry,
            files,
            {field.field_id for field in table.schema().fields},
            physical=rows,
        )
        run.check_io(retry, set(paths))


@pytest.mark.parametrize("expire_at", ["admission", "publication"])
def test_expired_lease_cannot_publish_or_start_further_gets(
    customers: tuple[Any, Pin, int], run: ProfilingRun, expire_at: str
) -> None:
    table, pin, _ = customers
    paths, _ = _metadata(table, pin)
    lease = _claim(run.engine, pin)
    if expire_at == "admission":
        _expire(run.engine, lease)
    last_object = next(uri for uri, kind in paths.items() if kind == "manifest")
    assert len(paths) == 3

    def expire_during_get(uri: str) -> None:
        if expire_at == "publication" and uri == last_object:
            _expire(run.engine, lease)

    with pytest.raises(LeaseLostError):
        run.collect(lease, paths, replace=expire_during_get)

    run.check_io(lease, set(paths) if expire_at == "publication" else set())
    run.evidence.check("Expired attempt publishes nothing", ([], []), run.stored())
    with run.engine.connect() as connection:
        count = connection.execute(select(budget_reservations.c.id)).all()
    run.evidence.check("No reservation after expiry", len(run.calls), len(count))


def test_sparse_and_truncated_iceberg_metrics_keep_quality_and_field_identity(
    live_table: Any, run: ProfilingRun
) -> None:
    import pyarrow as pa  # type: ignore[import-untyped]
    from pyiceberg.types import BinaryType, IntegerType, LongType

    writer = live_table.writer_catalog.load_table(live_table.identifier)
    with writer.update_schema() as schema:
        schema.add_column("blob", BinaryType())
        schema.add_column("overflow", BinaryType())
        schema.add_column("counter", IntegerType())
    with writer.transaction() as transaction:
        transaction.set_properties(
            {
                "write.metadata.metrics.column.id": "counts",
                "write.metadata.metrics.column.payload": "truncate(2)",
                "write.metadata.metrics.column.blob": "truncate(2)",
                "write.metadata.metrics.column.overflow": "truncate(2)",
                "write.metadata.metrics.column.counter": "full",
            }
        )
    writer.append(
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int64()),
                "payload": pa.array(["alpha", "gamma"], type=pa.string()),
                "blob": pa.array([b"abc", b"xyz"], type=pa.binary()),
                "overflow": pa.array([b"abc", b"\xff\xffz"], type=pa.binary()),
                "counter": pa.array([4, 8], type=pa.int32()),
            }
        )
    )
    before, _, pin_before = _load_pin(live_table, run.evidence)
    original = Pin(pin_before.identity, pin_before.version)
    with writer.update_schema() as schema:
        schema.update_column("counter", field_type=LongType())
    table, _, pinned = _load_pin(live_table, run.evidence)
    pin = Pin(pinned.identity, pinned.version)
    run.evidence.check(
        "The promoted schema uses the original snapshot",
        original.version.snapshot_id,
        pin.version.snapshot_id,
    )
    paths, files = _metadata(table, pin)
    fields = {field.name: field.field_id for field in before.schema().fields}
    overflow_id = fields["overflow"]
    snapshot = table.current_snapshot()
    manifest = snapshot.manifests(table.io)[0]
    (entry,) = manifest.fetch_manifest_entry(table.io)
    file = entry.data_file
    run.evidence.check(
        "Fixture Avro contains the binary lower bound and omits the overflowing upper bound",
        (b"ab".hex(), False),
        (file.lower_bounds[overflow_id].hex(), overflow_id in file.upper_bounds),
    )
    lease = _claim(run.engine, pin)

    result = run.collect(lease, paths)

    _complete(run, result, pin, lease, files, set(fields.values()), physical=2)
    run.check_io(lease, set(paths))
    file_rows, column_rows = run.stored()
    profiles = {row["field_id"]: row["metrics"] for row in column_rows}
    id_metrics = profiles[fields["id"]]
    overflow = profiles[overflow_id]
    run.evidence.check(
        "Missing upper bound leaves the binary lower bound usable",
        ("conservative", True, "unknown", None, 1, 0),
        (
            overflow["lower_bounds"]["quality"],
            overflow["lower_bounds"]["value"] is not None,
            overflow["upper_bounds"]["quality"],
            overflow["upper_bounds"]["value"],
            overflow["lower_bounds"]["covered_files"],
            overflow["upper_bounds"]["covered_files"],
        ),
    )
    for metric in (
        "column_sizes",
        "value_counts",
        "null_value_counts",
        "nan_value_counts",
    ):
        expected = {
            str(field_id): value
            for field_id, value in (getattr(file, metric) or {}).items()
        }
        run.evidence.check(
            f"File preserves raw {metric} by Iceberg field ID",
            expected,
            file_rows[0][metric] or {},
        )
    run.evidence.check(
        "An explicit zero null count remains exact and physical",
        (0, "exact", "physical_data_files", 1, 1),
        tuple(
            id_metrics["null_value_counts"][key]
            for key in (
                "value",
                "quality",
                "scope",
                "covered_files",
                "applicable_files",
            )
        ),
    )
    for metric in ("lower_bounds", "upper_bounds"):
        run.evidence.check(
            f"Missing ID {metric} remains unknown",
            (None, "unknown", 0, 1),
            tuple(
                id_metrics[metric][key]
                for key in ("value", "quality", "covered_files", "applicable_files")
            ),
        )
        for field in ("payload", "blob"):
            bound = profiles[fields[field]][metric]
            run.evidence.check(
                f"Truncated {field} {metric} is conservative",
                "conservative",
                bound["quality"],
            )
            assert bound["value"] is not None
        run.evidence.check(
            f"Promoted integer {metric} preserved as raw but not decoded against new type",
            ("unknown", None, True),
            (
                profiles[fields["counter"]][metric]["quality"],
                profiles[fields["counter"]][metric]["value"],
                str(fields["counter"]) in file_rows[0][metric],
            ),
        )
