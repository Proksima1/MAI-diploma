"""Verify actual I/O charges against jobs, ledgers and both PostgreSQL windows."""

import asyncio
import gzip
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError
from trino.dbapi import connect

from discovery import db, direct_read
from discovery.contracts import TableIdentity, TableVersion
from discovery.db import budgets
from discovery.db.budgets import BudgetAdmission, BudgetRepository, BudgetSource
from discovery.db.jobs import JobLease
from discovery.db.schema import BUDGET_DIMENSIONS
from discovery.iceberg import IcebergMetadataAdapter
from discovery.validator import PinnedTable, ReadRows, TrinoValidator

ROOT = Path(__file__).resolve().parents[2]
PREVIOUS = "0004_budget_reservations"
ZERO = dict.fromkeys(BUDGET_DIMENSIONS, 0)
ESTIMATE = ZERO | {
    "physical_input_bytes": 100,
    "cpu_ms": 100,
    "wall_ms": 100,
    "query_count": 1,
    "metadata_bytes": 100,
    "metadata_requests": 1,
    "concurrency": 1,
}
READER = "discovery_reader"


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    admin = db.create_discovery_engine()
    schema = f"m19_{uuid4().hex}"
    try:
        with admin.begin() as connection:
            assert (
                int(connection.exec_driver_sql("SHOW server_version_num").scalar_one())
                // 10000
                == 17
            )
            connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
        try:
            url = admin.url.update_query_dict(
                {"options": f"-c search_path={schema} -c statement_timeout=6000"}
            )
            monkeypatch.setenv(
                "DISCOVERY_DATABASE_URL", url.render_as_string(hide_password=False)
            )
            engine = db.create_discovery_engine()
            try:
                yield engine
            finally:
                engine.dispose()
        finally:
            with admin.begin() as connection:
                connection.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    finally:
        admin.dispose()


def _migrate(direction: str, revision: str) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", direction, revision],
        cwd=ROOT,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if result.returncode:
        pytest.fail(f"Alembic {direction} {revision} failed", pytrace=False)


@pytest.fixture
def engine(isolated_engine: Engine) -> Engine:
    _migrate("upgrade", "head")
    return isolated_engine


@pytest.fixture
def repository(engine: Engine) -> BudgetRepository:
    repo = BudgetRepository(engine)
    _policies(repo)
    return repo


def _policies(repo: BudgetRepository) -> None:
    for policy, domain in (("domain", "sales"), ("warehouse", None)):
        repo.put_policy(policy, "lake", domain, dict.fromkeys(ZERO, 10_000))


@pytest.fixture
def lease(engine: Engine) -> JobLease:
    jobs = db.JobRepository(engine)
    jobs.enqueue(job_type="m19", idempotency_key="m19", payload={})
    claimed = jobs.claim(owner="m19", lease_duration=timedelta(minutes=3))
    assert claimed is not None
    return claimed


def _reserve(
    repo: BudgetRepository,
    lease: JobLease,
    operation: str = "SELECT",
    submission: int = 1,
) -> BudgetAdmission:
    source: BudgetSource = "trino" if operation == "SELECT" else "direct"
    admission = repo.reserve(
        f"{lease.job.id}:{lease.attempt_no}:{operation}:{submission}",
        "lake",
        "sales",
        source,
        {**ESTIMATE},
    )
    assert admission.status == "reserved"
    assert admission.reservation_id is not None
    return admission


def _symbol(module: Any, name: str) -> Any:
    value = getattr(module, name, None)
    if value is None:
        pytest.fail(
            f"{getattr(module, '__name__', type(module).__name__)}.{name} is missing",
            pytrace=False,
        )
    return value


def _accounting(
    repo: BudgetRepository, lease: JobLease, admission: BudgetAdmission
) -> Any:
    return _symbol(budgets, "ExecutionAccounting")(
        repository=repo,
        reservation_id=admission.reservation_id,
        job_id=lease.job.id,
        attempt_no=lease.attempt_no,
    )


def _start(
    repo: BudgetRepository,
    lease: JobLease,
    admission: BudgetAdmission,
    *,
    source: BudgetSource = "trino",
    operation: str = "SELECT",
) -> Any:
    return _symbol(repo, "begin_execution")(
        admission.reservation_id,
        source=source,
        job_id=lease.job.id,
        attempt_no=lease.attempt_no,
        operation=operation,
    )


def _observation(
    revision: int,
    *,
    physical_input_bytes: int | None,
    terminal: bool,
    outcome: str = "success",
    lower_bound: dict[str, int] | None = None,
    cpu_ms: int = 0,
    wall_ms: int = 0,
) -> Any:
    kwargs: dict[str, Any] = {}
    if lower_bound is not None:
        kwargs["lower_bound"] = ZERO | lower_bound
    return _symbol(budgets, "CostObservation")(
        revision=revision,
        actual=ZERO
        | {
            "physical_input_bytes": physical_input_bytes,
            "query_count": 1,
            "cpu_ms": cpu_ms,
            "wall_ms": wall_ms,
        },
        outcome=outcome,
        terminal=terminal,
        incomplete_reason="missing_metrics" if physical_input_bytes is None else None,
        **kwargs,
    )


def _rows(engine: Engine, sql: str, *parameters: object) -> list[tuple[Any, ...]]:
    with engine.connect() as connection:
        return [tuple(row) for row in connection.exec_driver_sql(sql, parameters)]


def _ledger(engine: Engine, reservation_id: UUID | None) -> dict[str, Any]:
    [(entry,)] = _rows(
        engine,
        "SELECT to_jsonb(budget_ledger) FROM budget_ledger WHERE reservation_id = %s",
        reservation_id,
    )
    return entry


def _windows(engine: Engine, admission: BudgetAdmission) -> list[tuple[Any, ...]]:
    return _rows(
        engine,
        "SELECT used, reserved FROM budget_windows WHERE id IN (%s, %s) ORDER BY policy_id",
        admission.warehouse_window_id,
        admission.domain_window_id,
    )


def _sql_evidence(
    engine: Engine, admission: BudgetAdmission, record: dict[str, Any]
) -> dict[str, Any]:
    return {
        "ledger": {
            name: record[name]
            for name in (
                "reservation_id",
                "job_id",
                "attempt_no",
                "operation",
                "query_id",
                "state",
                "outcome",
                "revision",
                "terminal",
                "actual",
                "lower_bound",
                "overshoot",
            )
        },
        "windows": [
            {
                "scope": scope,
                "window_id": str(window_id),
                "used": used,
                "reserved": reserved,
            }
            for (scope, window_id), (used, reserved) in zip(
                (
                    ("domain", admission.domain_window_id),
                    ("warehouse", admission.warehouse_window_id),
                ),
                _windows(engine, admission),
                strict=True,
            )
        ],
    }


def _parallel(call: Callable[[], Any]) -> list[Any]:
    barrier = Barrier(2, timeout=8)

    def invoke() -> Any:
        barrier.wait()
        return call()

    with ThreadPoolExecutor(max_workers=2) as workers:
        futures = [workers.submit(invoke) for _ in range(2)]
        return [future.result(timeout=8) for future in futures]


def test_upgrade_preserves_admission_and_empty_ledger_can_be_downgraded(
    isolated_engine: Engine, evidence: Any
) -> None:
    _migrate("upgrade", PREVIOUS)
    start = datetime(2026, 12, 13, 19, tzinfo=UTC)
    sorted_windows = (("domain", uuid4()), ("warehouse", uuid4()))
    reservation_id = uuid4()
    estimate_json = json.dumps(ESTIMATE)
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO budget_policies (id, warehouse, domain, limits) VALUES "
            "('domain', 'lake', 'sales', %s::jsonb), ('warehouse', 'lake', NULL, %s::jsonb)",
            (json.dumps(dict.fromkeys(ZERO, 10_000)),) * 2,
        )
        for policy, window_id in sorted_windows:
            connection.exec_driver_sql(
                "INSERT INTO budget_windows (id, policy_id, window_start, window_end, reserved, used) "
                "VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb)",
                (
                    window_id,
                    policy,
                    start,
                    start + timedelta(hours=1),
                    estimate_json,
                    json.dumps(ZERO),
                ),
            )
        connection.exec_driver_sql(
            "INSERT INTO budget_reservations (id, action_key, source, warehouse_window_id, domain_window_id, estimate) "
            "VALUES (%s, 'legacy', 'trino', %s, %s, %s::jsonb)",
            (reservation_id, sorted_windows[1][1], sorted_windows[0][1], estimate_json),
        )
    existing = _rows(
        isolated_engine, "SELECT to_jsonb(budget_reservations) FROM budget_reservations"
    )

    _migrate("upgrade", "head")

    evidence.check(
        "Ledger installed", True, inspect(isolated_engine).has_table("budget_ledger")
    )
    assert _rows(isolated_engine, "SELECT count(*) FROM budget_ledger") == [(0,)]
    repo = BudgetRepository(isolated_engine, clock=lambda connection: start)
    reservation = repo.reserve("legacy", "lake", "sales", "trino", {**ESTIMATE})
    assert (reservation.status, reservation.reservation_id, reservation.is_new) == (
        "reserved",
        reservation_id,
        False,
    )
    assert [item.active_slots for item in repo.list_policies(limit=10, offset=0)] == [
        1,
        1,
    ]
    assert _windows(isolated_engine, reservation) == [(ZERO, ESTIMATE)] * 2

    _migrate("downgrade", PREVIOUS)
    assert not inspect(isolated_engine).has_table("budget_ledger")
    assert (
        _rows(
            isolated_engine,
            "SELECT to_jsonb(budget_reservations) FROM budget_reservations",
        )
        == existing
    )
    _migrate("upgrade", "head")
    assert _rows(isolated_engine, "SELECT count(*) FROM budget_ledger") == [(0,)]


def test_parallel_claim_is_single_and_fences_identity(
    engine: Engine, repository: BudgetRepository, lease: JobLease, evidence: Any
) -> None:
    admission = _reserve(repository, lease)

    evidence.check(
        "One execution claims concurrent starts",
        [False, True],
        sorted(_parallel(lambda: _start(repository, lease, admission))),
    )
    with pytest.raises((ValueError, RuntimeError)):
        _start(repository, lease, admission, operation="another-select")
    with pytest.raises((ValueError, RuntimeError)):
        _start(repository, lease, admission, source="direct")
    record = _ledger(engine, admission.reservation_id)
    evidence.check(
        "Pending ledger references the live attempt",
        (str(lease.job.id), lease.attempt_no, "SELECT", "pending"),
        (record["job_id"], record["attempt_no"], record["operation"], record["state"]),
    )
    assert _windows(engine, admission) == [(ZERO, ESTIMATE)] * 2


def test_expired_attempt_cannot_start_execution(
    engine: Engine, repository: BudgetRepository, lease: JobLease
) -> None:
    admission = _reserve(repository, lease)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE jobs SET lease_expires_at = clock_timestamp() WHERE id = %s",
            (lease.job.id,),
        )
    with pytest.raises((ValueError, RuntimeError)):
        _start(repository, lease, admission)
    assert _rows(engine, "SELECT count(*) FROM budget_ledger") == [(0,)]
    assert _windows(engine, admission) == [(ZERO, ESTIMATE)] * 2


def test_query_identity_cannot_be_renamed_or_shared(
    engine: Engine, repository: BudgetRepository, lease: JobLease
) -> None:
    first = _reserve(repository, lease)
    second = _reserve(repository, lease, submission=2)
    assert _start(repository, lease, first)
    assert _start(repository, lease, second)
    bind = _symbol(repository, "bind_query")
    bind(first.reservation_id, "20261213_190000_00001_test")
    bind(first.reservation_id, "20261213_190000_00001_test")

    with pytest.raises((ValueError, RuntimeError)):
        bind(first.reservation_id, "20261213_190000_00002_test")
    with pytest.raises((ValueError, RuntimeError)):
        bind(second.reservation_id, "20261213_190000_00001_test")

    assert (
        _ledger(engine, first.reservation_id)["query_id"]
        == "20261213_190000_00001_test"
    )
    assert _ledger(engine, second.reservation_id)["query_id"] is None


def test_concurrent_observations_and_late_correction_change_original_windows(
    engine: Engine, lease: JobLease, evidence: Any
) -> None:
    now = datetime(2026, 12, 13, 19, 59, tzinfo=UTC)

    def clock(connection: Connection) -> datetime:
        return now

    repo = BudgetRepository(engine, clock=clock)
    _policies(repo)
    admission = _reserve(repo, lease)
    assert _start(repo, lease, admission)
    query_id = "20261213_190000_00001_test"
    _symbol(repo, "bind_query")(admission.reservation_id, query_id)
    record = _symbol(repo, "record_cost")
    reconcile = _symbol(repo, "reconcile_query")
    partial = _observation(
        1,
        physical_input_bytes=None,
        terminal=False,
        outcome="timed_out",
        lower_bound={"physical_input_bytes": 40},
    )
    _parallel(lambda: record(admission.reservation_id, partial))

    expected_used = ZERO | {"query_count": 1, "physical_input_bytes": 40}
    used, reserved = _windows(engine, admission)[0]
    evidence.check(
        "A concurrent partial replay charges one lower bound", expected_used, used
    )
    assert reserved["physical_input_bytes"] == 60
    assert _windows(engine, admission) == [(used, reserved)] * 2
    assert all(
        item.active_slots == 1 for item in repo.list_policies(limit=10, offset=0)
    )
    with pytest.raises((ValueError, RuntimeError)):
        record(
            admission.reservation_id,
            _observation(1, physical_input_bytes=50, terminal=True),
        )

    db.JobRepository(engine).complete(lease, result={})
    confirmed = _observation(
        2, physical_input_bytes=None, terminal=True, outcome="timed_out"
    )
    reconcile(query_id, confirmed)
    assert all(
        item.active_slots == 0 for item in repo.list_policies(limit=10, offset=0)
    )
    assert _windows(engine, admission)[0][0] == expected_used
    assert _windows(engine, admission)[0][1]["physical_input_bytes"] == 60
    assert _ledger(engine, admission.reservation_id)["state"] == "unknown"

    now += timedelta(minutes=2)
    current = _reserve(repo, lease, submission=2)
    final = _observation(
        3, physical_input_bytes=140, terminal=True, outcome="timed_out"
    )
    _parallel(lambda: reconcile(query_id, final))
    final_record = _ledger(engine, admission.reservation_id)
    evidence.check(
        "Overshoot is preserved above the estimate",
        40,
        final_record["overshoot"]["physical_input_bytes"],
    )
    assert (
        _windows(engine, admission)
        == [(expected_used | {"physical_input_bytes": 140}, ZERO)] * 2
    )
    assert _windows(engine, current) == [(ZERO, ESTIMATE)] * 2

    reconcile(
        query_id,
        _observation(4, physical_input_bytes=80, terminal=True, outcome="timed_out"),
    )
    reconcile(query_id, final)
    reconcile(
        query_id,
        _observation(5, physical_input_bytes=None, terminal=False, outcome="timed_out"),
    )
    evidence.check(
        "Downward correction is charged in both original windows",
        [(expected_used | {"physical_input_bytes": 80}, ZERO)] * 2,
        _windows(engine, admission),
    )
    corrected = _ledger(engine, admission.reservation_id)
    assert (corrected["state"], corrected["revision"], corrected["terminal"]) == (
        "finalized",
        5,
        True,
    )
    assert corrected["overshoot"]["physical_input_bytes"] == 0
    assert _rows(
        engine,
        "SELECT status FROM budget_reservations WHERE id = %s",
        admission.reservation_id,
    ) == [("finalized",)]


def test_observation_rolls_back_both_windows_and_ledger_on_storage_error(
    engine: Engine, repository: BudgetRepository, lease: JobLease
) -> None:
    admission = _reserve(repository, lease)
    assert _start(repository, lease, admission)
    before = _ledger(engine, admission.reservation_id)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "ALTER TABLE budget_windows ADD CHECK (policy_id <> 'domain' OR (used->>'query_count')::int = 0)"
        )

    with pytest.raises(SQLAlchemyError):
        _symbol(repository, "record_cost")(
            admission.reservation_id,
            _observation(1, physical_input_bytes=140, terminal=True),
        )

    assert _ledger(engine, admission.reservation_id) == before
    assert _windows(engine, admission) == [(ZERO, ESTIMATE)] * 2
    assert _rows(
        engine,
        "SELECT status FROM budget_reservations WHERE id = %s",
        admission.reservation_id,
    ) == [("reserved",)]


def _trino_endpoint() -> str:
    return f"http://{os.getenv('TRINO_HOST', 'localhost')}:{os.getenv('TRINO_PORT', '8080')}"


def _pin(metadata: dict[str, Any]) -> PinnedTable:
    schema, name = metadata["identifier"]
    return PinnedTable(
        identity=TableIdentity(
            catalog_id="lakehouse", table_uuid=metadata["table_uuid"]
        ),
        version=TableVersion[int](
            metadata_location=metadata["metadata_location"],
            schema_id=metadata["schema_id"],
            partition_spec_id=metadata["partition_spec_id"],
            ref="main",
            snapshot_id=metadata["current_snapshot_id"],
        ),
        catalog="lakehouse",
        schema=schema,
        table=name,
    )


@pytest.fixture
def live_target(request: pytest.FixtureRequest, evidence: Any) -> Iterator[PinnedTable]:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1"
    endpoint = httpx.URL(_trino_endpoint())
    identifier = ("demo", f"m19_{uuid4().hex}")
    qualified = ".".join(("lakehouse", *identifier))
    with (
        closing(
            connect(
                host=endpoint.host,
                port=endpoint.port or 80,
                user="fixture_writer",
                request_timeout=30,
                max_attempts=1,
            )
        ) as connection,
        closing(connection.cursor()) as cursor,
    ):
        evidence.check(
            "Trino version", [["483"]], cursor.execute("SELECT version()").fetchall()
        )
        if getattr(request, "param", False):
            data = (
                "SELECT id, rpad(CAST(id AS varchar), 65536, 'm19') AS label "
                "FROM UNNEST(sequence(1, 8192)) AS records(id)"
            )
        else:
            data = (
                "SELECT * FROM (VALUES (1, 'alpha'), (2, 'beta')) AS records(id, label)"
            )
        cursor.execute(
            f"CREATE TABLE {qualified} WITH (format = 'PARQUET', format_version = 2) AS {data}"
        ).fetchall()
        try:
            catalog = IcebergMetadataAdapter.connect_rest(
                "lakehouse",
                uri=f"{os.environ['LAKEKEEPER_URL'].rstrip('/')}/catalog",
                warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
                s3_endpoint=os.environ["S3_ENDPOINT"],
                s3_region=os.getenv("S3_REGION", "us-east-1"),
                s3_access_key=os.environ["S3_READER_ACCESS_KEY"],
                s3_secret_key=os.environ["S3_READER_SECRET_KEY"],
            )
            target = _pin(catalog.load_table(identifier))
            evidence.record(
                fixture_identities=[qualified],
                snapshot_ids=[target.version.snapshot_id],
                table_uuid=str(target.identity.table_uuid),
            )
            yield target
        finally:
            cursor.execute(f"DROP TABLE IF EXISTS {qualified}").fetchall()


@pytest.fixture
def fake_action() -> ReadRows:
    return ReadRows(
        target=_pin(
            {
                "identifier": ("demo", "m19_sample"),
                "table_uuid": str(uuid4()),
                "metadata_location": "s3://lakehouse/metadata.json",
                "schema_id": 0,
                "partition_spec_id": 0,
                "current_snapshot_id": 7,
            }
        ),
        columns=("id",),
    )


def test_trino_accounts_pinned_reads_and_blocks_reusing_a_reservation(
    engine: Engine,
    repository: BudgetRepository,
    lease: JobLease,
    live_target: PinnedTable,
    evidence: Any,
) -> None:
    admissions = [_reserve(repository, lease, submission=index) for index in (1, 2)]
    action = ReadRows(target=live_target, columns=("id", "label"))
    endpoint = _trino_endpoint()
    posts: list[str] = []

    async def run() -> list[Any]:
        accounts = [
            _accounting(repository, lease, admission) for admission in admissions
        ]
        async with httpx.AsyncClient(timeout=10) as client:

            async def forward(request: httpx.Request) -> httpx.Response:
                if request.method == "POST":
                    posts.append(request.content.decode())
                return await client.send(request)

            async with TrinoValidator(
                endpoint=endpoint, transport=httpx.MockTransport(forward)
            ) as validator:
                execute = _symbol(validator, "execute")
                results = [
                    await execute(action, timeout_s=20, accounting=account)
                    for account in accounts
                ]
                with pytest.raises(_symbol(budgets, "AlreadyStartedError")):
                    await execute(action, timeout_s=20, accounting=accounts[0])
                return results

    results = asyncio.run(run())
    assert len(posts) == 2
    assert all(
        f"FOR VERSION AS OF {live_target.version.snapshot_id}" in sql for sql in posts
    )
    assert len({result.query_id for result in results}) == 2
    evidence.record(query_ids=[result.query_id for result in results])
    reads = []
    for result, admission in zip(results, admissions, strict=True):
        assert result.status == "succeeded"
        assert sorted(result.rows) == [(1, "alpha"), (2, "beta")]
        assert result.stats.final
        assert result.stats.physical_input_bytes > 0
        record = _ledger(engine, admission.reservation_id)
        evidence.check(
            "Completed read uses the final statement metrics",
            {
                "physical_input_bytes": result.stats.physical_input_bytes,
                "cpu_ms": result.stats.cpu_time_millis,
                "wall_ms": result.stats.wall_time_millis,
                "query_count": 1,
                "metadata_requests": 0,
                "metadata_bytes": 0,
            },
            {
                dimension: record["actual"][dimension]
                for dimension in ZERO
                if dimension != "concurrency"
            },
        )
        assert (record["query_id"], record["state"], record["operation"]) == (
            result.query_id,
            "finalized",
            "SELECT",
        )
        reads.append(
            {
                "statement": {
                    "state": result.stats.state,
                    "final": result.stats.final,
                    "physical_input_bytes": result.stats.physical_input_bytes,
                    "cpu_ms": result.stats.cpu_time_millis,
                    "wall_ms": result.stats.wall_time_millis,
                },
                **_sql_evidence(engine, admission, record),
            }
        )
    evidence.record(accounted_selects=reads)


@pytest.mark.parametrize("live_target", [True], indirect=True)
@pytest.mark.parametrize("hide_final", [False, True], ids=["published", "withheld"])
def test_trino_accounts_cancelled_live_query(
    engine: Engine,
    repository: BudgetRepository,
    lease: JobLease,
    live_target: PinnedTable,
    evidence: Any,
    hide_final: bool,
) -> None:
    admission = _reserve(repository, lease)
    endpoint = _trino_endpoint()
    action = ReadRows(target=live_target, columns=("label",))
    cancellation = asyncio.Event()
    headers = {"X-Trino-User": READER}
    query_id = ""
    deletes: list[int] = []

    async def run() -> tuple[Any, dict[str, Any]]:
        nonlocal query_id
        accounting = _accounting(repository, lease, admission)
        async with httpx.AsyncClient(base_url=endpoint, timeout=5) as client:

            async def query_info() -> dict[str, Any]:
                response = await client.get(f"/v1/query/{query_id}", headers=headers)
                response.raise_for_status()
                return response.json()

            async def forward(request: httpx.Request) -> httpx.Response:
                nonlocal query_id
                if request.method == "POST":
                    response = await client.send(request)
                    query_id = response.json()["id"]
                    return response
                if request.url.path == f"/v1/query/{query_id}":
                    assert request.headers.get("X-Trino-User") == READER
                    if hide_final:
                        return httpx.Response(410)
                    return await client.send(request)
                if request.method == "DELETE":
                    response = await client.send(request)
                    deletes.append(response.status_code)
                    return response
                if "/executing/" in request.url.path:
                    assert (
                        _ledger(engine, admission.reservation_id)["query_id"]
                        == query_id
                    )
                    async with asyncio.timeout(12):
                        while True:
                            info = await query_info()
                            assert info["state"] not in {"FINISHED", "FAILED"}
                            size = info["queryStats"]["physicalInputDataSize"]
                            if info["state"] == "RUNNING" and size != "0B":
                                break
                            await asyncio.sleep(0.02)
                    # Preserve a real in-flight coordinator query while withholding its next page.
                    cancellation.set()
                    await asyncio.Future()
                return await client.send(request)

            async with TrinoValidator(
                endpoint=endpoint, transport=httpx.MockTransport(forward)
            ) as validator:
                result = await _symbol(validator, "execute")(
                    action,
                    timeout_s=30,
                    cancel=cancellation,
                    accounting=accounting,
                )
            async with asyncio.timeout(5):
                while True:
                    details = await query_info()
                    if details["state"] == "FAILED" and details.get("finalQueryInfo"):
                        return result, details
                    await asyncio.sleep(0.03)

    result, details = asyncio.run(run())
    assert len(deletes) == 1 and 200 <= deletes[0] < 300
    assert result.query_id == details["queryId"]
    assert details["errorCode"]["name"] == "USER_CANCELED"
    record = _ledger(engine, admission.reservation_id)
    evidence.check(
        "Live cancellation has a confirmed terminal outcome",
        (True, "cancelled"),
        (record["terminal"], record["outcome"]),
    )
    assert all(
        item.active_slots == 0 for item in repository.list_policies(limit=10, offset=0)
    )
    evidence.record(
        query_ids=[query_id],
        cancelled_query_http_status=deletes[0],
        initial_cancellation_accounting=_sql_evidence(engine, admission, record),
        final_details_withheld=hide_final,
    )
    stats = details["queryStats"]
    physical = _exact_bytes(stats["physicalInputDataSize"])
    cpu_ms = _duration_ms(stats["totalCpuTime"])
    wall_ms = _duration_ms(stats["totalScheduledTime"])
    assert physical > 0
    if hide_final:
        assert record["state"] == "unknown"
        assert record["actual"]["physical_input_bytes"] is None
        assert _windows(engine, admission)[0][1]["physical_input_bytes"] > 0
        late = _observation(
            2,
            physical_input_bytes=physical,
            terminal=True,
            outcome="cancelled",
            cpu_ms=cpu_ms,
            wall_ms=wall_ms,
        )
        reconcile = _symbol(repository, "reconcile_query")
        reconcile(query_id, late)
        reconcile(query_id, late)
        record = _ledger(engine, admission.reservation_id)
    assert record["state"] == "finalized"
    evidence.check(
        "Cancelled query physical input matches Trino",
        physical,
        record["actual"]["physical_input_bytes"],
    )
    assert record["actual"]["cpu_ms"] == cpu_ms
    assert record["actual"]["wall_ms"] == wall_ms
    evidence.record(
        final_query_stats={
            "query_id": query_id,
            "state": details["state"],
            "final": details["finalQueryInfo"],
            "error_name": details["errorCode"]["name"],
            "physical_input_bytes": physical,
            "cpu_ms": cpu_ms,
            "wall_ms": wall_ms,
        },
        final_cancellation_accounting=_sql_evidence(engine, admission, record),
    )
    for used, reserved in _windows(engine, admission):
        assert used["physical_input_bytes"] == physical
        assert reserved["physical_input_bytes"] == 0


def _exact_bytes(value: int | str) -> int:
    if isinstance(value, int):
        return value
    return int(value.removesuffix("B"))


def _duration_ms(value: str) -> int:
    for unit, factor in (
        ("ns", Decimal("0.000001")),
        ("us", Decimal("0.001")),
        ("ms", Decimal(1)),
        ("s", Decimal(1000)),
        ("m", Decimal(60000)),
    ):
        if value.endswith(unit):
            return round(Decimal(value.removesuffix(unit)) * factor)
    raise AssertionError(f"Unexpected Trino duration {value!r}")


def _s3_reader(*, transport: httpx.AsyncBaseTransport | None = None) -> Any:
    reader_type = _symbol(direct_read, "AccountedS3Reader")
    if transport is not None:
        return reader_type(
            endpoint="http://s3.test",
            access_key_id="fixture",
            secret_access_key="fixture",
            transport=transport,
        )
    return reader_type(
        endpoint=os.environ["S3_ENDPOINT"],
        access_key_id=os.environ["S3_READER_ACCESS_KEY"],
        secret_access_key=os.environ["S3_READER_SECRET_KEY"],
        region=os.getenv("S3_REGION", "us-east-1"),
    )


def test_s3_bills_head_get_error_and_explicit_retry_for_lakekeeper_object(
    engine: Engine,
    repository: BudgetRepository,
    lease: JobLease,
    live_target: PinnedTable,
    evidence: Any,
) -> None:
    admissions = [
        _reserve(repository, lease, "HEAD"),
        *[_reserve(repository, lease, "GET", index) for index in (1, 2, 3)],
    ]
    location = live_target.version.metadata_location

    async def run() -> tuple[int, bytes]:
        accounts = [_accounting(repository, lease, item) for item in admissions]
        reader = _s3_reader()
        size = await reader.head(location, accounting=accounts[0])
        body = await reader.get(location, accounting=accounts[1])
        with pytest.raises((httpx.HTTPError, RuntimeError, OSError)):
            await reader.get(f"{location}.missing", accounting=accounts[2])
        assert await reader.get(location, accounting=accounts[3]) == body
        return size, body

    size, body = asyncio.run(run())
    assert size == len(body) and size > 100
    metadata = gzip.decompress(body) if body.startswith(b"\x1f\x8b") else body
    assert json.loads(metadata)["table-uuid"] == str(live_target.identity.table_uuid)
    actual = []
    requests = []
    for admission in admissions:
        entry = _ledger(engine, admission.reservation_id)
        requests.append(_sql_evidence(engine, admission, entry))
        assert entry["actual"]["query_count"] == 0
        assert entry["actual"]["physical_input_bytes"] == 0
        assert entry["actual"]["cpu_ms"] == 0
        assert entry["actual"]["wall_ms"] >= 0
        actual.append(
            (
                entry["operation"],
                entry["outcome"],
                entry["actual"]["metadata_requests"],
                entry["actual"]["metadata_bytes"],
            )
        )
    evidence.check(
        "HEAD, GET, failed GET and explicit retry charge distinct attempts",
        [
            ("HEAD", "success", 1, 0),
            ("GET", "success", 1, size),
            ("GET", "failed", 1, 0),
            ("GET", "success", 1, size),
        ],
        actual,
    )
    assert (
        _ledger(engine, admissions[1].reservation_id)["overshoot"]["metadata_bytes"]
        == size - 100
    )
    evidence.record(s3_object_size_bytes=size, s3_request_accounting=requests)


def test_trino_post_timeout_without_id_is_unknown_and_never_resent(
    engine: Engine, repository: BudgetRepository, lease: JobLease, fake_action: ReadRows
) -> None:
    admission = _reserve(repository, lease)
    requests: list[str] = []

    async def transport(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        await asyncio.Future()
        raise AssertionError("POST must time out")

    async def run() -> Any:
        async with TrinoValidator(
            endpoint="http://trino.test", transport=httpx.MockTransport(transport)
        ) as validator:
            return await _symbol(validator, "execute")(
                fake_action,
                timeout_s=0.1,
                accounting=_accounting(repository, lease, admission),
            )

    result = asyncio.run(run())
    assert result.status == "timed_out"
    assert requests == ["POST"]
    entry = _ledger(engine, admission.reservation_id)
    assert (entry["state"], entry["query_id"], entry["terminal"]) == (
        "unknown",
        None,
        False,
    )
    assert entry["actual"]["query_count"] is None
    windows = _windows(engine, admission)
    assert windows[0] == windows[1]
    used, reserved = windows[0]
    assert used == ZERO
    assert reserved["query_count"] == 1
    assert reserved["physical_input_bytes"] == 100
    assert all(
        item.active_slots == 1 for item in repository.list_policies(limit=10, offset=0)
    )


def test_trino_task_cancel_persists_partial_stats_and_propagates_cancelled_error(
    engine: Engine, repository: BudgetRepository, lease: JobLease, fake_action: ReadRows
) -> None:
    admission = _reserve(repository, lease)
    endpoint = "http://trino.test"
    query_id = "20261213_190000_00001_test"
    started = asyncio.Event()
    calls: list[tuple[str, str]] = []

    async def transport(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "id": query_id,
                    "nextUri": f"{endpoint}/v1/statement/executing/{query_id}/1",
                    "stats": {"state": "RUNNING", "physicalInputBytes": 31},
                },
            )
        assert _ledger(engine, admission.reservation_id)["query_id"] == query_id
        if request.method == "DELETE":
            return httpx.Response(204)
        if request.url.path == f"/v1/query/{query_id}":
            return httpx.Response(410)
        started.set()
        await asyncio.Future()
        raise AssertionError("Pending GET must be cancelled")

    async def run() -> None:
        async with TrinoValidator(
            endpoint=endpoint, transport=httpx.MockTransport(transport)
        ) as validator:
            task = asyncio.create_task(
                _symbol(validator, "execute")(
                    fake_action,
                    timeout_s=10,
                    accounting=_accounting(repository, lease, admission),
                )
            )
            async with asyncio.timeout(3):
                await started.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

    asyncio.run(run())
    assert ("GET", f"/v1/query/{query_id}") in calls
    assert [method for method, _ in calls].count("DELETE") == 1
    entry = _ledger(engine, admission.reservation_id)
    assert (entry["state"], entry["outcome"], entry["terminal"]) == (
        "unknown",
        "cancelled",
        True,
    )
    assert entry["actual"]["physical_input_bytes"] is None
    assert entry["lower_bound"]["physical_input_bytes"] == 31
    assert all(
        item.active_slots == 0 for item in repository.list_policies(limit=10, offset=0)
    )
    assert _windows(engine, admission)[0][1]["physical_input_bytes"] == 69


class _BrokenBody(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b"known"
        raise httpx.ReadError("Body interrupted")


def test_s3_partial_raw_body_charges_lower_bound_and_retry_has_new_ledger(
    engine: Engine, repository: BudgetRepository, lease: JobLease
) -> None:
    original = _reserve(repository, lease, "GET")
    retry = _reserve(repository, lease, "GET", submission=2)
    requests: list[str] = []
    raw_body = b"known contents"

    def transport(request: httpx.Request) -> httpx.Response:
        assert request.url == httpx.URL("http://s3.test/bucket/metadata.json")
        assert request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 ")
        requests.append(request.method)
        if len(requests) == 1:
            return httpx.Response(
                200, headers={"Content-Length": "14"}, stream=_BrokenBody()
            )
        return httpx.Response(200, stream=httpx.ByteStream(raw_body))

    async def run() -> None:
        reader = _s3_reader(transport=httpx.MockTransport(transport))
        first = _accounting(repository, lease, original)
        location = "s3://bucket/metadata.json"
        with pytest.raises((httpx.HTTPError, RuntimeError, OSError)):
            await reader.get(location, accounting=first)
        with pytest.raises(_symbol(budgets, "AlreadyStartedError")):
            await reader.get(location, accounting=first)
        assert (
            await reader.get(location, accounting=_accounting(repository, lease, retry))
            == raw_body
        )

    asyncio.run(run())
    assert requests == ["GET", "GET"]
    entry = _ledger(engine, original.reservation_id)
    assert entry["state"] == "unknown"
    assert entry["actual"]["metadata_requests"] == 1
    assert entry["actual"]["metadata_bytes"] is None
    assert entry["lower_bound"]["metadata_bytes"] == 5
    completed = _ledger(engine, retry.reservation_id)
    assert completed["state"] == "finalized"
    assert completed["actual"]["metadata_bytes"] == len(raw_body)
    assert completed["actual"]["metadata_requests"] == 1
