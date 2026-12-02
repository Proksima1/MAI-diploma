"""Exercise the durable job queue against an isolated PostgreSQL schema."""

import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from threading import Barrier, Event
from time import monotonic, sleep
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from discovery import db

ROOT = Path(__file__).resolve().parents[2]
DATABASE_URL_VAR = "DISCOVERY_DATABASE_URL"
REGISTRY_REVISION = "0001_registry"
JOBS_REVISION = "0002_jobs"
LEASE_DURATION = timedelta(minutes=1)
TIMEOUT = 8


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    admin_engine = db.create_discovery_engine()
    schema = f"m16_{uuid4().hex}"
    try:
        with admin_engine.begin() as connection:
            version = int(
                connection.exec_driver_sql("SHOW server_version_num").scalar_one()
            )
            assert version // 10000 == 17
            connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
        try:
            url = admin_engine.url.update_query_dict(
                {
                    "options": f"-c search_path={schema} -c statement_timeout=6000",
                    "connect_timeout": "3",
                }
            )
            monkeypatch.setenv(
                DATABASE_URL_VAR, url.render_as_string(hide_password=False)
            )
            engine = db.create_discovery_engine()
            try:
                yield engine
            finally:
                engine.dispose()
        finally:
            with admin_engine.begin() as connection:
                connection.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    finally:
        admin_engine.dispose()


def _migrate(direction: str, revision: str) -> None:
    migration = subprocess.run(
        [sys.executable, "-m", "alembic", direction, revision],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if (
        f"Can't locate revision identified by '{JOBS_REVISION}'"
        in migration.stdout + migration.stderr
    ):
        pytest.fail(f"Alembic revision {JOBS_REVISION} is missing", pytrace=False)
    if migration.returncode != 0:
        pytest.fail(f"Alembic {direction} {revision} failed", pytrace=False)


@pytest.fixture
def queue_engine(isolated_engine: Engine) -> Engine:
    _migrate("upgrade", "head")
    return isolated_engine


@pytest.fixture
def repository(queue_engine: Engine) -> Any:
    repository_type = getattr(db, "JobRepository", None)
    if repository_type is None:
        pytest.fail("discovery.db does not export JobRepository", pytrace=False)
    return repository_type(queue_engine)


@pytest.fixture
def job_request() -> dict[str, Any]:
    return {
        "job_type": "profile_table",
        "idempotency_key": uuid4().hex,
        "payload": {"table": "orders", "hints": {"column": "id", "sample": True}},
        "target_version": {"snapshot_id": 713, "sequence_number": 2},
        "priority": 5,
    }


def _rows(engine: Engine, query: str, *parameters: object) -> list[list[Any]]:
    with engine.connect() as connection:
        return [list(row) for row in connection.exec_driver_sql(query, parameters)]


def _job_snapshot(engine: Engine, job_id: UUID) -> list[list[Any]]:
    return _rows(engine, "SELECT to_jsonb(jobs) FROM jobs WHERE id = %s", job_id)


def _attempt_snapshot(engine: Engine, job_id: UUID) -> list[list[Any]]:
    return _rows(
        engine,
        "SELECT to_jsonb(job_attempts) FROM job_attempts WHERE job_id = %s "
        "ORDER BY attempt_no",
        job_id,
    )


def test_job_migration_preserves_registry_and_recreates_empty_queue(
    isolated_engine: Engine, evidence: Any
) -> None:
    _migrate("upgrade", REGISTRY_REVISION)
    table_id = uuid4()
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql("INSERT INTO catalogs VALUES ('m16', 'M16')")
        connection.exec_driver_sql(
            "INSERT INTO assets VALUES ('m16', %s, 'sales.orders')", (table_id,)
        )

    _migrate("upgrade", JOBS_REVISION)
    _migrate("upgrade", JOBS_REVISION)

    expected_tables = {"alembic_version", "catalogs", "assets", "jobs", "job_attempts"}
    evidence.check(
        "Isolated queue migration installs both tables",
        sorted(expected_tables),
        sorted(inspect(isolated_engine).get_table_names()),
    )
    evidence.check(
        "Queue migration revision after repeated upgrade",
        [[JOBS_REVISION]],
        _rows(isolated_engine, "SELECT version_num FROM alembic_version"),
    )
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO jobs (id, job_type, idempotency_key, payload, priority, "
            "created_at, status, attempt_count) "
            "VALUES (%s, 'test', %s, '{}'::jsonb, 0, clock_timestamp(), 'queued', 0)",
            (uuid4(), uuid4().hex),
        )

    _migrate("downgrade", REGISTRY_REVISION)
    evidence.check(
        "Downgrade drops the queue tables",
        sorted(expected_tables - {"jobs", "job_attempts"}),
        sorted(inspect(isolated_engine).get_table_names()),
    )
    _migrate("upgrade", JOBS_REVISION)
    evidence.check(
        "Registry row survives the migration round trip",
        [["m16", str(table_id), "sales.orders"]],
        _rows(isolated_engine, "SELECT catalog_id, table_uuid::text, fqn FROM assets"),
    )
    evidence.check(
        "Queue comes back empty after re-upgrade",
        [[0, 0]],
        _rows(
            isolated_engine,
            "SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM job_attempts)",
        ),
    )


def test_enqueue_returns_same_current_job_before_and_after_completion(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any], evidence: Any
) -> None:
    job = repository.enqueue(**job_request)
    reordered = {
        **job_request,
        "payload": {"hints": {"sample": True, "column": "id"}, "table": "orders"},
        "target_version": {"sequence_number": 2, "snapshot_id": 713},
    }

    queued = repository.enqueue(**reordered)
    lease = repository.claim(owner="reader", lease_duration=LEASE_DURATION)
    assert lease is not None
    running = repository.enqueue(**reordered)
    repository.complete(lease, result={"row_count": 42})
    completed = repository.enqueue(**reordered)

    assert isinstance(job.id, UUID)
    assert (queued.id, running.id, completed.id) == (job.id, job.id, job.id)
    assert (queued.status, running.status, completed.status) == (
        "queued",
        "running",
        "succeeded",
    )
    evidence.check(
        "The logical job retains its UUID and request fields",
        [[str(job.id), job_request["payload"], job_request["target_version"], 5]],
        _rows(
            queue_engine,
            "SELECT id::text, payload, target_version, priority FROM jobs "
            "WHERE idempotency_key = %s",
            job_request["idempotency_key"],
        ),
    )


@pytest.mark.parametrize(
    ("field", "different_value"),
    [
        ("job_type", "validate_table"),
        ("payload", {"table": "customers"}),
        ("target_version", {"snapshot_id": 714, "sequence_number": 3}),
        ("priority", 10),
    ],
)
def test_enqueue_rejects_conflicting_request_fields(
    queue_engine: Engine,
    repository: Any,
    job_request: dict[str, Any],
    field: str,
    different_value: object,
) -> None:
    conflict_error = import_module("discovery.db.jobs").IdempotencyConflictError
    job = repository.enqueue(**job_request)
    before = _job_snapshot(queue_engine, job.id)

    with pytest.raises(conflict_error):
        repository.enqueue(**{**job_request, field: different_value})

    assert _job_snapshot(queue_engine, job.id) == before
    assert _rows(queue_engine, "SELECT count(*) FROM jobs") == [[1]]


def test_enqueue_in_outer_transaction_rolls_back(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any]
) -> None:
    with queue_engine.connect() as connection:
        transaction = connection.begin()

        job = repository.enqueue(**job_request, connection=connection)

        assert connection.in_transaction()
        assert connection.exec_driver_sql("SELECT id FROM jobs").scalar_one() == job.id
        assert _rows(queue_engine, "SELECT count(*) FROM jobs") == [[0]]
        transaction.rollback()

    assert _rows(queue_engine, "SELECT count(*) FROM jobs") == [[0]]


def test_enqueue_concurrent_duplicate_waits_then_returns_committed_job(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any], evidence: Any
) -> None:
    consumer_pid: list[int] = []
    consumer_started = Event()

    def enqueue_from_second_connection() -> UUID:
        with queue_engine.begin() as connection:
            consumer_pid.append(
                connection.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
            )
            consumer_started.set()
            return repository.enqueue(**job_request, connection=connection).id

    with ThreadPoolExecutor(max_workers=1) as consumers:
        with queue_engine.begin() as connection:
            original = repository.enqueue(**job_request, connection=connection)

            duplicate = consumers.submit(enqueue_from_second_connection)
            assert consumer_started.wait(TIMEOUT)
            deadline = monotonic() + 4
            while monotonic() < deadline:
                if _rows(
                    queue_engine,
                    "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s",
                    consumer_pid[0],
                ) == [["Lock"]]:
                    break
                sleep(0.01)
            else:
                pytest.fail("Concurrent enqueue did not wait for the uncommitted key")

        duplicate_id = duplicate.result(timeout=TIMEOUT)

    evidence.check(
        "Concurrent enqueue returns the committed UUID",
        str(original.id),
        str(duplicate_id),
    )
    assert _rows(queue_engine, "SELECT id FROM jobs") == [[original.id]]


def test_claim_orders_jobs_by_priority_creation_time_and_uuid(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any], evidence: Any
) -> None:
    first = repository.enqueue(**job_request)
    lower = repository.enqueue(
        **{**job_request, "idempotency_key": uuid4().hex, "priority": 1}
    )
    same_time = repository.enqueue(**{**job_request, "idempotency_key": uuid4().hex})
    later = repository.enqueue(**{**job_request, "idempotency_key": uuid4().hex})
    with queue_engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE jobs SET created_at = TIMESTAMPTZ '2026-01-01 10:00:00+00' "
            "WHERE id IN (%s, %s)",
            (first.id, same_time.id),
        )
        connection.exec_driver_sql(
            "UPDATE jobs SET created_at = TIMESTAMPTZ '2026-01-01 11:00:00+00' WHERE id = %s",
            (later.id,),
        )
        connection.exec_driver_sql(
            "UPDATE jobs SET created_at = TIMESTAMPTZ '2026-01-01 09:00:00+00' WHERE id = %s",
            (lower.id,),
        )

    leases = [
        repository.claim(owner="reader", lease_duration=LEASE_DURATION)
        for _ in range(4)
    ]

    assert all(lease is not None for lease in leases)
    evidence.check(
        "Claims follow priority, creation time, and UUID",
        [
            str(job_id)
            for job_id in [*sorted((first.id, same_time.id)), later.id, lower.id]
        ],
        [str(lease.job.id) for lease in leases],
    )
    assert repository.claim(owner="reader", lease_duration=LEASE_DURATION) is None


def test_claim_returns_none_for_empty_queue(repository: Any) -> None:
    assert repository.claim(owner="reader", lease_duration=LEASE_DURATION) is None


@pytest.mark.parametrize("job_count", [1, 2])
def test_parallel_claims_create_one_active_attempt_per_job(
    queue_engine: Engine,
    repository: Any,
    job_request: dict[str, Any],
    evidence: Any,
    job_count: int,
) -> None:
    jobs = [
        repository.enqueue(**{**job_request, "idempotency_key": uuid4().hex})
        for _ in range(job_count)
    ]
    ready = Barrier(parties=2, timeout=TIMEOUT)
    owners = ["consumer-a", "consumer-b"]

    def claim(owner: str) -> Any:
        ready.wait()
        return repository.claim(owner=owner, lease_duration=LEASE_DURATION)

    with ThreadPoolExecutor(max_workers=2) as consumers:
        pending = [consumers.submit(claim, owner) for owner in owners]
        leases = [future.result(timeout=TIMEOUT) for future in pending]

    trace = [
        [str(lease.job.id), owner, lease.attempt_no]
        for owner, lease in zip(owners, leases, strict=True)
        if lease is not None
    ]
    evidence.record(
        consumer_trace=dict(
            zip(
                owners,
                [str(lease.job.id) if lease is not None else None for lease in leases],
                strict=True,
            )
        )
    )
    assert {attempt[0] for attempt in trace} == {str(job.id) for job in jobs}
    assert len(trace) == job_count
    evidence.check(
        "Active attempts match the two consumer responses",
        sorted(trace),
        _rows(
            queue_engine,
            "SELECT job_id::text, owner, attempt_no FROM job_attempts "
            "WHERE status = 'running' ORDER BY job_id",
        ),
    )
    assert all(attempt[2] == 1 for attempt in trace)


def test_claim_skips_locked_first_job(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any]
) -> None:
    first = repository.enqueue(**job_request)
    second = repository.enqueue(
        **{**job_request, "idempotency_key": uuid4().hex, "priority": 0}
    )

    with queue_engine.begin() as connection:
        connection.exec_driver_sql(
            "SELECT id FROM jobs WHERE id = %s FOR UPDATE", (first.id,)
        )

        lease = repository.claim(owner="consumer", lease_duration=LEASE_DURATION)

    assert lease is not None
    assert lease.job.id == second.id
    assert _rows(queue_engine, "SELECT status FROM jobs WHERE id = %s", first.id) == [
        ["queued"]
    ]


@pytest.mark.parametrize(
    ("completion", "status", "result", "error"),
    [
        ({"result": {"row_count": 42}}, "succeeded", {"row_count": 42}, None),
        ({"error": "table unavailable"}, "failed", None, "table unavailable"),
    ],
)
def test_complete_records_terminal_job_and_attempt(
    queue_engine: Engine,
    repository: Any,
    job_request: dict[str, Any],
    evidence: Any,
    completion: dict[str, Any],
    status: str,
    result: dict[str, int] | None,
    error: str | None,
) -> None:
    job = repository.enqueue(**job_request)
    lease = repository.claim(owner="reader", lease_duration=LEASE_DURATION)
    assert lease is not None

    completed = repository.complete(lease, **completion)

    assert completed.id == job.id
    assert completed.status == status
    evidence.check(
        "Terminal job has one attempt and no lease",
        [[status, 1, None, None]],
        _rows(
            queue_engine,
            "SELECT status, attempt_count, lease_owner, lease_expires_at "
            "FROM jobs WHERE id = %s",
            job.id,
        ),
    )
    evidence.check(
        "Attempt stores its completion outcome",
        [[1, "reader", status, result, error, True]],
        _rows(
            queue_engine,
            "SELECT attempt_no, owner, status, result, error, "
            "finished_at IS NOT NULL AND finished_at >= started_at "
            "FROM job_attempts WHERE job_id = %s",
            job.id,
        ),
    )
    assert repository.claim(owner="new-reader", lease_duration=LEASE_DURATION) is None


def test_complete_rejects_foreign_and_already_completed_lease(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any]
) -> None:
    lease_lost = import_module("discovery.db.jobs").LeaseLostError
    job = repository.enqueue(**job_request)
    lease = repository.claim(owner="reader", lease_duration=LEASE_DURATION)
    assert lease is not None
    foreign_lease = type(lease)(
        job=lease.job,
        owner="intruder",
        attempt_no=lease.attempt_no,
        expires_at=lease.expires_at,
    )
    before = (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    )

    with pytest.raises(lease_lost):
        repository.complete(foreign_lease, result={"invalid": True})

    assert (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    ) == before
    repository.complete(lease, result={"valid": True})
    finished = (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    )

    with pytest.raises(lease_lost):
        repository.complete(lease, error="late report")

    assert (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    ) == finished


def test_expired_attempt_is_reissued_to_same_owner_and_rejects_late_result(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any], evidence: Any
) -> None:
    lease_lost = import_module("discovery.db.jobs").LeaseLostError
    job = repository.enqueue(**job_request)
    owner = "reader"
    old_lease = repository.claim(owner=owner, lease_duration=LEASE_DURATION)
    assert old_lease is not None
    with queue_engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' "
            "WHERE id = %s",
            (job.id,),
        )
    before = (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    )

    with pytest.raises(lease_lost):
        repository.complete(old_lease, result={"invalid": "expired"})

    assert (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    ) == before
    new_lease = repository.claim(owner=owner, lease_duration=LEASE_DURATION)
    assert new_lease is not None
    assert (new_lease.job.id, new_lease.owner, new_lease.attempt_no) == (
        job.id,
        owner,
        2,
    )
    assert old_lease.attempt_no == 1
    reissued = (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    )

    with pytest.raises(lease_lost):
        repository.complete(old_lease, result={"invalid": "stale attempt number"})

    assert (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    ) == reissued
    repository.complete(new_lease, result={"valid": True})
    evidence.check(
        "History keeps the expired attempt and completed replacement",
        [
            [1, owner, "expired", None, True],
            [2, owner, "succeeded", {"valid": True}, True],
        ],
        _rows(
            queue_engine,
            "SELECT attempt_no, owner, status, result, "
            "finished_at IS NOT NULL AND finished_at >= started_at "
            "FROM job_attempts WHERE job_id = %s ORDER BY attempt_no",
            job.id,
        ),
    )
    assert _rows(queue_engine, "SELECT status, attempt_count FROM jobs") == [
        ["succeeded", 2]
    ]


def test_complete_rolls_back_both_rows_on_database_error(
    queue_engine: Engine, repository: Any, job_request: dict[str, Any]
) -> None:
    job = repository.enqueue(**job_request)
    lease = repository.claim(owner="reader", lease_duration=LEASE_DURATION)
    assert lease is not None
    with queue_engine.begin() as connection:
        connection.exec_driver_sql(
            "ALTER TABLE jobs ADD CONSTRAINT m16_reject_terminal "
            "CHECK (status != 'succeeded')"
        )
    before = (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    )

    with pytest.raises(IntegrityError, match="m16_reject_terminal"):
        repository.complete(lease, result={"row_count": 42})

    assert (
        _job_snapshot(queue_engine, job.id),
        _attempt_snapshot(queue_engine, job.id),
    ) == before


def test_job_survives_producer_exit_and_is_claimed_by_new_process(
    queue_engine: Engine, evidence: Any
) -> None:
    key = uuid4().hex
    producer = """
import sys
from discovery.db import JobRepository, create_discovery_engine
repository = JobRepository(create_discovery_engine())
job = repository.enqueue(job_type="profile_table", idempotency_key=sys.argv[1], payload={})
print(job.id)
"""
    consumer = """
import sys
from datetime import timedelta
from discovery.db import JobRepository, create_discovery_engine
repository = JobRepository(create_discovery_engine())
restored = repository.enqueue(
    job_type="profile_table", idempotency_key=sys.argv[1], payload={}
)
lease = repository.claim(owner="new-process", lease_duration=timedelta(minutes=1))
assert lease is not None
assert lease.job.id == restored.id
print(lease.job.id)
"""

    written = _run_process(producer, key)
    job_id = UUID(written)
    assert _rows(queue_engine, "SELECT id, status FROM jobs") == [[job_id, "queued"]]
    claimed = _run_process(consumer, key)

    evidence.check("New process claims the committed job UUID", written, claimed)
    evidence.check(
        "Persisted job has one attempt owned by the new process",
        [[written, "new-process", 1, "running"]],
        _rows(
            queue_engine,
            "SELECT job_id::text, owner, attempt_no, status FROM job_attempts",
        ),
    )


def _run_process(script: str, key: str) -> str:
    process = subprocess.run(
        [sys.executable, "-c", script, key],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if process.returncode != 0:
        pytest.fail(
            f"Queue subprocess failed with exit code {process.returncode}",
            pytrace=False,
        )
    return process.stdout.strip()
