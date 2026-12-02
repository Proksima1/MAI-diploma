"""Verify M17 queue fencing, Iceberg dispatch, and worker shutdown on the live stack."""

import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField
from sqlalchemy import inspect
from sqlalchemy.engine import Engine
from trino.dbapi import connect

from discovery.db import JobRepository, create_discovery_engine
from discovery.db.jobs import Job, JobLease, JsonValue, LeaseLostError
from discovery.iceberg import IcebergMetadataAdapter

ROOT = Path(__file__).resolve().parents[2]
TTL = timedelta(seconds=30)
LIMIT = 3
JOB_TYPE = "read_table_version"
CATALOG_ID = "lakehouse"
TIMEOUT = 15


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1", "M17 requires the live stack"
    schema = f"m17_{uuid4().hex}"
    admin = create_discovery_engine()
    try:
        assert int(_rows(admin, "SHOW server_version_num")[0][0]) // 10000 == 17
        with admin.begin() as connection:
            connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
        try:
            url = admin.url.update_query_dict(
                {
                    "options": f"-c search_path={schema} -c statement_timeout=6000",
                    "connect_timeout": "3",
                }
            )
            monkeypatch.setenv(
                "DISCOVERY_DATABASE_URL", url.render_as_string(hide_password=False)
            )
            engine = create_discovery_engine()
            try:
                yield engine
            finally:
                engine.dispose()
        finally:
            with admin.begin() as connection:
                connection.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    finally:
        admin.dispose()


def _upgrade(revision: str) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", revision],
        cwd=ROOT,
        capture_output=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, f"Alembic upgrade {revision} failed"


@pytest.fixture
def queue_engine(isolated_engine: Engine) -> Engine:
    _upgrade("head")
    return isolated_engine


def _rows(engine: Engine, sql: str, *parameters: object) -> list[tuple[Any, ...]]:
    with engine.connect() as connection:
        return [tuple(row) for row in connection.exec_driver_sql(sql, parameters)]


def _snapshot(engine: Engine, job: Job) -> tuple[Any, Any]:
    return (
        _rows(engine, "SELECT to_jsonb(jobs) FROM jobs WHERE id = %s", job.id),
        _rows(
            engine,
            "SELECT to_jsonb(job_attempts) FROM job_attempts "
            "WHERE job_id = %s ORDER BY attempt_no",
            job.id,
        ),
    )


def _wait_for[T](condition: Callable[[], T], label: str) -> T:
    deadline = monotonic() + TIMEOUT
    while monotonic() < deadline:
        value = condition()
        if value:
            return value
        sleep(0.025)
    pytest.fail(f"Timed out waiting for {label}")


def _enqueue(
    repo: JobRepository,
    identifier: tuple[str, str] = ("demo", "orders"),
    *,
    job_type: str = JOB_TYPE,
    payload: dict[str, JsonValue] | None = None,
    priority: int = 0,
) -> Job:
    return repo.enqueue(
        job_type=job_type,
        idempotency_key=uuid4().hex,
        payload=(
            {"catalog_id": CATALOG_ID, "identifier": list(identifier)}
            if payload is None
            else payload
        ),
        priority=priority,
    )


def _claim(
    repo: JobRepository, owner: str = "reader", duration: timedelta = TTL
) -> JobLease:
    lease = repo.claim(owner=owner, lease_duration=duration, max_attempts=LIMIT)
    assert lease is not None
    return lease


def _expire(engine: Engine, job: Job) -> None:
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE jobs SET lease_expires_at = clock_timestamp() WHERE id = %s",
            (job.id,),
        )


def test_upgrade_preserves_jobs_and_attempt_history(isolated_engine: Engine, evidence):
    engine = isolated_engine
    queued_id, finished_id = uuid4(), uuid4()
    _upgrade("0002_jobs")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO jobs (id, job_type, idempotency_key, payload, status, "
            "attempt_count) VALUES (%s, 'test', 'queued', '{}', 'queued', 0), "
            "(%s, 'test', 'finished', '{}', 'succeeded', 1)",
            (queued_id, finished_id),
        )
        connection.exec_driver_sql(
            "INSERT INTO job_attempts (job_id, attempt_no, owner, started_at, "
            "finished_at, status, result) VALUES (%s, 1, 'old', clock_timestamp(), "
            """clock_timestamp(), 'succeeded', '{"value":42}')""",
            (finished_id,),
        )
    old_job_rows = _rows(engine, "SELECT to_jsonb(jobs) FROM jobs ORDER BY id")
    old_attempt_rows = _rows(engine, "SELECT to_jsonb(job_attempts) FROM job_attempts")

    _upgrade("head")

    for table, field in (("jobs", "available_at"), ("job_attempts", "heartbeat_at")):
        columns = {
            column["name"]: column for column in inspect(engine).get_columns(table)
        }
        assert columns[field]["nullable"]
    evidence.check(
        "Upgrade preserves jobs",
        old_job_rows,
        _rows(engine, "SELECT to_jsonb(jobs) - 'available_at' FROM jobs ORDER BY id"),
    )
    evidence.check(
        "Upgrade preserves attempt history",
        old_attempt_rows,
        _rows(
            engine, "SELECT to_jsonb(job_attempts) - 'heartbeat_at' FROM job_attempts"
        ),
    )
    evidence.check(
        "Existing jobs have no backoff",
        [(None,), (None,)],
        _rows(engine, "SELECT available_at FROM jobs"),
    )
    evidence.check(
        "Existing attempts have no heartbeat",
        [(None,)],
        _rows(engine, "SELECT heartbeat_at FROM job_attempts"),
    )
    evidence.record(
        upgraded_revision=_rows(engine, "SELECT version_num FROM alembic_version")
    )
    assert _claim(JobRepository(engine)).job.id == queued_id


def test_heartbeat_extends_lease_and_prevents_reclaim(queue_engine: Engine, evidence):
    repo = JobRepository(queue_engine)
    job = _enqueue(repo)
    lease = repo.claim(owner="reader", lease_duration=timedelta(seconds=1))
    assert lease is not None
    repo.heartbeat(lease, lease_duration=TTL)
    renewed = _rows(
        queue_engine,
        "SELECT lease_expires_at, heartbeat_at, attempt_count, lease_owner "
        "FROM jobs JOIN job_attempts ON id = job_id WHERE id = %s",
        job.id,
    )
    [(expiry, heartbeat_at, count, owner)] = renewed

    evidence.check(
        "Heartbeat extends the original lease", True, expiry > lease.expires_at
    )
    assert expiry - heartbeat_at >= TTL - timedelta(milliseconds=50)
    assert (count, owner) == (1, lease.owner)
    _wait_for(
        lambda: _rows(queue_engine, "SELECT clock_timestamp() >= %s", lease.expires_at)[
            0
        ][0],
        "original lease expiration",
    )
    evidence.check(
        "Renewed lease prevents a claim after original expiration",
        None,
        repo.claim(owner="contender", lease_duration=TTL, max_attempts=LIMIT),
    )
    evidence.record(
        extended_expiry=expiry.isoformat(), heartbeat_at=heartbeat_at.isoformat()
    )


@pytest.mark.parametrize("operation", ["heartbeat", "retry", "complete"])
def test_fenced_operations_leave_current_attempt_and_winner_unchanged(
    queue_engine: Engine, operation: str, evidence
):
    repo = JobRepository(queue_engine)
    job = _enqueue(repo)
    lease = _claim(repo)

    def rejected(candidate: JobLease, reason: str) -> None:
        before = _snapshot(queue_engine, job)
        with pytest.raises(LeaseLostError):
            _operate(repo, operation, candidate)
        evidence.check(
            f"Rejected {operation} preserves job and history for {reason}",
            before,
            _snapshot(queue_engine, job),
        )

    rejected(replace(lease, owner="other-owner"), "foreign owner")
    _expire(queue_engine, job)
    rejected(lease, "expired lease")
    current = _claim(repo, owner=lease.owner)
    assert current.attempt_no == 2
    rejected(lease, "old attempt with the same owner")
    winner: dict[str, JsonValue] = {"attempt": 2, "value": "winner"}
    repo.complete(current, result=winner)
    rejected(lease, "completed replacement attempt")
    evidence.check(
        "Winner result survives stale operations",
        [("expired", None), ("succeeded", winner)],
        _rows(
            queue_engine,
            "SELECT status, result FROM job_attempts WHERE job_id = %s ORDER BY attempt_no",
            job.id,
        ),
    )


def _operate(repo: JobRepository, operation: str, lease: JobLease) -> None:
    if operation == "heartbeat":
        repo.heartbeat(lease, lease_duration=TTL)
    elif operation == "retry":
        repo.retry(lease, error="temporary", delay=TTL, max_attempts=LIMIT)
    else:
        repo.complete(lease, result={"late": True})


@pytest.mark.parametrize("operation", ["heartbeat", "retry", "complete"])
def test_waiting_for_job_lock_rechecks_expiry(
    queue_engine: Engine, operation: str, evidence
):
    repo = JobRepository(queue_engine)
    job = _enqueue(repo)
    lease = repo.claim(owner="reader", lease_duration=timedelta(seconds=2))
    assert lease is not None
    before = _snapshot(queue_engine, job)

    with ThreadPoolExecutor(max_workers=1) as pool, queue_engine.begin() as lock:
        locking_pid = lock.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
        lock.exec_driver_sql("SELECT id FROM jobs WHERE id = %s FOR UPDATE", (job.id,))
        pending = pool.submit(_operate, repo, operation, lease)
        _wait_for(
            lambda: (
                pending.done()
                or _rows(
                    queue_engine,
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                    "WHERE %s = ANY(pg_blocking_pids(pid)))",
                    locking_pid,
                )[0][0]
            ),
            "operation blocking on the job row",
        )
        if pending.done():
            pending.result()
            pytest.fail("Operation completed before the row lock was released")
        assert lock.exec_driver_sql(
            "SELECT clock_timestamp() < %s", (lease.expires_at,)
        ).scalar_one()
        lock.exec_driver_sql(
            "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM %s - clock_timestamp())))",
            (lease.expires_at,),
        )

    with pytest.raises(LeaseLostError):
        pending.result(timeout=TIMEOUT)
    evidence.check(
        "Rechecking expiry after waiting preserves job and history",
        before,
        _snapshot(queue_engine, job),
    )


def _await_database_time(engine: Engine, moment: datetime, label: str) -> None:
    _wait_for(
        lambda: _rows(engine, "SELECT clock_timestamp() >= %s", moment)[0][0],
        label,
    )


def test_retry_delays_claim_and_fails_after_three_attempts(
    queue_engine: Engine, evidence
):
    repo = JobRepository(queue_engine)
    job = _enqueue(repo)
    readiness = []
    for attempt in range(1, LIMIT + 1):
        lease = _claim(repo)
        assert (lease.job.id, lease.attempt_no) == (job.id, attempt)
        delay = timedelta(seconds=attempt)
        repo.retry(lease, error="catalog unavailable", delay=delay, max_attempts=LIMIT)
        if attempt < LIMIT:
            [(status, available, finished, owner, expiry)] = _rows(
                queue_engine,
                "SELECT jobs.status, available_at, finished_at, lease_owner, lease_expires_at "
                "FROM jobs JOIN job_attempts ON id = job_id "
                "WHERE id = %s AND attempt_no = %s",
                job.id,
                attempt,
            )
            assert (status, owner, expiry) == ("queued", None, None)
            assert available >= finished + delay - timedelta(milliseconds=50)
            readiness.append(available.isoformat())
            evidence.check(
                f"Attempt {attempt} cannot be reclaimed during backoff",
                None,
                repo.claim(owner="early", lease_duration=TTL, max_attempts=LIMIT),
            )
            _await_database_time(queue_engine, available, "retry readiness")

    state = _rows(
        queue_engine,
        "SELECT status, attempt_count, lease_owner, lease_expires_at FROM jobs",
    )
    evidence.check(
        "Exhausted job has three attempts and no lease",
        [("failed", 3, None, None)],
        state,
    )
    history = _rows(
        queue_engine,
        "SELECT attempt_no, status, error FROM job_attempts ORDER BY attempt_no",
    )
    evidence.check(
        "Retry records each failed attempt",
        [(index, "failed", "catalog unavailable") for index in range(1, 4)],
        history,
    )
    assert repo.claim(owner="extra", lease_duration=TTL, max_attempts=LIMIT) is None
    evidence.record(available_at=readiness, job_state=state, attempt_history=history)


def test_claim_expires_final_attempt_and_continues_to_next_job(
    queue_engine: Engine, evidence
):
    repo = JobRepository(queue_engine)
    doomed = _enqueue(repo, priority=10)
    following = _enqueue(repo)

    for attempt in range(1, LIMIT + 1):
        lease = _claim(repo)
        assert (lease.job.id, lease.attempt_no) == (doomed.id, attempt)
        _expire(queue_engine, doomed)
    next_lease = _claim(repo)

    assert next_lease.job.id == following.id
    state = _rows(
        queue_engine,
        "SELECT status, attempt_count, lease_owner, lease_expires_at FROM jobs WHERE id = %s",
        doomed.id,
    )
    evidence.check(
        "Exhausted job has three attempts and no lease",
        [("failed", 3, None, None)],
        state,
    )
    history = _rows(
        queue_engine,
        "SELECT attempt_no, status, finished_at IS NOT NULL FROM job_attempts WHERE job_id = %s ORDER BY attempt_no",
        doomed.id,
    )
    evidence.check(
        "Final lease expires without a fourth attempt",
        [(index, "expired", True) for index in range(1, 4)],
        history,
    )
    evidence.record(job_state=state, attempt_history=history)


@pytest.fixture
def catalog_url() -> str:
    return os.getenv("LAKEKEEPER_URL", "http://localhost:8181").rstrip("/")


@pytest.fixture
def live_tables(
    catalog_url: str, host_rest_catalog
) -> Iterator[tuple[tuple[str, str], tuple[str, str]]]:
    namespace = f"m17_{uuid4().hex[:12]}"
    with (
        closing(
            connect(
                host=os.getenv("TRINO_HOST", "localhost"),
                port=int(os.getenv("TRINO_PORT", "8080")),
                user="fixture_writer",
                catalog=CATALOG_ID,
            )
        ) as connection,
        closing(connection.cursor()) as cursor,
    ):
        schema = f"{CATALOG_ID}.{namespace}"
        cursor.execute(f"CREATE SCHEMA {schema}").fetchall()
        try:
            cursor.execute(f"CREATE TABLE {schema}.filled (id bigint)").fetchall()
            cursor.execute(f"INSERT INTO {schema}.filled VALUES (42)").fetchall()
            writer = host_rest_catalog(
                "m17-writer",
                uri=f"{catalog_url}/catalog",
                warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
                **{
                    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                    "s3.endpoint": os.getenv("S3_ENDPOINT", "http://localhost:8333"),
                    "s3.region": os.getenv("S3_REGION", "us-east-1"),
                    "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
                    "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
                },
            )
            writer.create_table(
                (namespace, "empty"),
                schema=Schema(NestedField(1, "id", LongType(), required=False)),
                properties={"format-version": "2"},
            )
            yield (namespace, "filled"), (namespace, "empty")
        finally:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.empty").fetchall()
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.filled").fetchall()
            cursor.execute(f"DROP SCHEMA {schema} RESTRICT").fetchall()


def _read_version(url: str, identifier: tuple[str, str]) -> dict[str, Any]:
    adapter = IcebergMetadataAdapter.connect_rest(
        CATALOG_ID,
        uri=f"{url}/catalog",
        warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
        s3_endpoint=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        s3_region=os.getenv("S3_REGION", "us-east-1"),
        s3_access_key=os.environ["S3_READER_ACCESS_KEY"],
        s3_secret_key=os.environ["S3_READER_SECRET_KEY"],
    )
    table = adapter.load_table(identifier)
    return {
        "table_identity": {
            "catalog_id": CATALOG_ID,
            "table_uuid": table["table_uuid"],
        },
        "table_version": {
            "metadata_location": table["metadata_location"],
            "schema_id": table["schema_id"],
            "partition_spec_id": table["partition_spec_id"],
            "ref": "main",
            "snapshot_id": table["current_snapshot_id"],
        },
    }


@contextmanager
def _catalog_proxy(
    upstream: str, *, gate: Event | None = None, unavailable: bool = False
) -> Iterator[tuple[str, Event]]:
    entered = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if "/tables/" in self.path:
                entered.set()
                if unavailable or (gate is not None and not gate.wait(TIMEOUT)):
                    self._respond(
                        503,
                        b'{"error":{"message":"Temporary failure","type":"ServiceUnavailableException","code":503}}',
                    )
                    return
            response = httpx.get(f"{upstream}{self.path}", timeout=5)
            content = response.content
            if response.is_success and urlsplit(self.path).path == "/catalog/v1/config":
                config = response.json()
                # Lakekeeper advertises its own URI, which would bypass this proxy.
                config["overrides"]["uri"] = f"{proxy_url}/catalog"
                content = json.dumps(config).encode()
            self._respond(response.status_code, content)

        def _respond(self, status: int, content: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            try:
                self.wfile.write(content)
            except (BrokenPipeError, ConnectionResetError):
                return

        def log_message(self, format: str, *args: Any) -> None:
            return

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        proxy_url = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield proxy_url, entered
        finally:
            if gate is not None:
                gate.set()
            server.shutdown()
            thread.join(timeout=5)


@contextmanager
def _worker(
    engine: Engine,
    artifact_root: Path,
    *,
    catalog_url: str,
    grace: float = 2,
    poll: float = 0.05,
) -> Iterator[tuple[subprocess.Popen[str], str]]:
    name = f"m17_worker_{uuid4().hex}"
    url = engine.url.update_query_dict({"application_name": name})
    env = {
        **os.environ,
        "DISCOVERY_DATABASE_URL": url.render_as_string(hide_password=False),
        "LAKEKEEPER_URL": catalog_url,
    }
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "discovery",
            "worker",
            "--poll-interval",
            str(poll),
            "--lease-duration",
            "1.5",
            "--heartbeat-interval",
            "0.15",
            "--shutdown-grace-period",
            str(grace),
        ],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        yield process, name
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            output, _ = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            output, _ = process.communicate(timeout=5)
        for key, value in env.items():
            if value and any(
                word in key.lower()
                for word in (
                    "secret",
                    "password",
                    "token",
                    "database_url",
                    "access_key",
                )
            ):
                output = output.replace(value, "[redacted]")
        logs = artifact_root / "M17" / "worker-logs"
        logs.mkdir(parents=True, exist_ok=True)
        (logs / f"{name}.log").write_text(output, encoding="utf-8")


def _worker_observation(engine: Engine, job: Job) -> tuple[Any, Any]:
    state = _rows(
        engine,
        "SELECT status, attempt_count, lease_owner, lease_expires_at "
        "FROM jobs WHERE id = %s",
        job.id,
    )
    attempts = _rows(
        engine,
        "SELECT attempt_no, owner, status, result, error, finished_at IS NOT NULL "
        "FROM job_attempts WHERE job_id = %s ORDER BY attempt_no",
        job.id,
    )
    return state, attempts


def _await_terminal(
    engine: Engine, job: Job, process: subprocess.Popen[str]
) -> tuple[Any, Any]:
    def complete():
        observation = _worker_observation(engine, job)
        if observation[0][0][0] in ("succeeded", "failed"):
            return observation
        assert process.poll() is None, "Worker exited before completing the job"

    return _wait_for(complete, "terminal job state")


def _assert_success(
    observation: tuple[Any, Any], expected: dict[str, Any], evidence, count: int = 1
):
    [(status, attempts, owner, expiry)], history = observation
    evidence.check(
        "Succeeded job has no lease",
        ("succeeded", count, None, None),
        (status, attempts, owner, expiry),
    )
    [(attempt_no, worker, outcome, result, error, finished)] = history[-1:]
    assert worker
    evidence.check(
        "Attempt JSON matches independent Iceberg read",
        (count, "succeeded", expected, None, True),
        (attempt_no, outcome, result, error, finished),
    )


def test_cli_dispatches_current_version_and_rejects_bad_jobs(
    queue_engine: Engine,
    live_tables,
    catalog_url: str,
    acceptance_artifacts: Path,
    evidence,
):
    repo = JobRepository(queue_engine)
    expected = [_read_version(catalog_url, table) for table in live_tables]
    assert isinstance(expected[0]["table_version"]["snapshot_id"], int)
    assert expected[1]["table_version"]["snapshot_id"] is None
    valid = [_enqueue(repo, table) for table in live_tables]
    invalid = [
        _enqueue(repo, live_tables[0], job_type="unknown"),
        _enqueue(repo, payload={"catalog_id": CATALOG_ID, "identifier": "demo.orders"}),
        _enqueue(
            repo, payload={"catalog_id": "wrong", "identifier": list(live_tables[0])}
        ),
        _enqueue(repo, (live_tables[0][0], "absent")),
    ]

    with _worker(queue_engine, acceptance_artifacts, catalog_url=catalog_url) as (
        worker,
        _,
    ):
        observations = [
            _await_terminal(queue_engine, job, worker) for job in valid + invalid
        ]

    for observation, version in zip(observations[: len(valid)], expected, strict=True):
        _assert_success(observation, version, evidence)
    for reason, (state, history) in zip(
        ("unknown job type", "malformed identifier", "wrong catalog", "missing table"),
        observations[len(valid) :],
        strict=True,
    ):
        evidence.check(
            f"Terminal failure for {reason}", [("failed", 1, None, None)], state
        )
        [(attempt_no, owner, status, result, error, finished)] = history
        assert owner and error
        assert (attempt_no, status, result, finished) == (1, "failed", None, True)
    evidence.record(
        sql_observations=observations,
        result_json=expected,
        fixture_identities=[
            version["table_identity"] | {"identifier": list(table)}
            for table, version in zip(live_tables, expected, strict=True)
        ],
        snapshot_ids=[
            snapshot_id
            for version in expected
            if (snapshot_id := version["table_version"]["snapshot_id"]) is not None
        ],
    )


def test_cli_retries_temporary_catalog_error(
    queue_engine: Engine, catalog_url: str, acceptance_artifacts: Path, evidence
):
    job = _enqueue(JobRepository(queue_engine))
    with (
        _catalog_proxy(catalog_url, unavailable=True) as (proxy, entered),
        _worker(queue_engine, acceptance_artifacts, catalog_url=proxy) as (worker, _),
    ):
        state, history = _await_terminal(queue_engine, job, worker)

    evidence.check("Catalog failure was delivered by the proxy", True, entered.is_set())
    evidence.check(
        "Exhausted job has three attempts and no lease",
        [("failed", 3, None, None)],
        state,
    )
    assert len(history) == 3
    for index, (attempt, owner, status, result, error, finished) in enumerate(
        history, 1
    ):
        assert owner and error
        assert (attempt, status, result, finished) == (index, "failed", None, True)
    evidence.record(job_state=state, attempt_history=history)


def _assert_worker_stops(
    process: subprocess.Popen[str], timeout: float, evidence
) -> None:
    evidence.check(
        f"Worker exits cleanly within {timeout:g} seconds",
        0,
        process.wait(timeout=timeout),
    )


def test_sigterm_interrupts_idle_poll(
    queue_engine: Engine, catalog_url: str, acceptance_artifacts: Path, evidence
):
    with _worker(
        queue_engine, acceptance_artifacts, catalog_url=catalog_url, poll=30
    ) as (worker, name):

        def idle():
            assert worker.poll() is None, "Worker exited before polling PostgreSQL"
            return _rows(
                queue_engine,
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = %s AND state = 'idle')",
                name,
            )[0][0]

        _wait_for(idle, "the initial idle poll")
        worker.terminate()
        _assert_worker_stops(worker, timeout=3, evidence=evidence)


@pytest.mark.parametrize(
    "release_during_grace", [True, False], ids=["finish", "recover"]
)
def test_sigterm_handles_active_attempt(
    queue_engine: Engine,
    live_tables,
    catalog_url: str,
    acceptance_artifacts: Path,
    release_during_grace: bool,
    evidence,
):
    table = live_tables[0]
    expected = _read_version(catalog_url, table)
    repo = JobRepository(queue_engine)
    job = _enqueue(repo, table)
    gate = Event()

    with (
        _catalog_proxy(catalog_url, gate=gate) as (proxy, entered),
        _worker(queue_engine, acceptance_artifacts, catalog_url=proxy, grace=1) as (
            worker,
            _,
        ),
    ):

        def started():
            assert worker.poll() is None, (
                "Worker exited before loading the Iceberg table"
            )
            return entered.is_set()

        _wait_for(started, "worker entering the Iceberg table load")
        initial = _rows(
            queue_engine,
            "SELECT lease_expires_at FROM jobs WHERE id = %s AND status = 'running'",
            job.id,
        )[0][0]
        renewed = _wait_for(
            lambda: _rows(
                queue_engine,
                "SELECT lease_expires_at > %s AND heartbeat_at IS NOT NULL "
                "FROM jobs JOIN job_attempts ON id = job_id WHERE id = %s",
                initial,
                job.id,
            )[0][0],
            "heartbeat during blocked catalog request",
        )
        evidence.check(
            "Heartbeat renews lease during blocked catalog request", True, renewed
        )
        later = _enqueue(repo, table)
        worker.terminate()
        if release_during_grace:
            # A heartbeat after SIGTERM gives the process time to observe the signal
            # and proves renewal continues during graceful shutdown.
            stopped_at = _rows(queue_engine, "SELECT clock_timestamp()")[0][0]
            renewed_during_grace = _wait_for(
                lambda: _rows(
                    queue_engine,
                    "SELECT heartbeat_at > %s FROM job_attempts WHERE job_id = %s",
                    stopped_at,
                    job.id,
                )[0][0],
                "heartbeat during shutdown grace period",
            )
            evidence.check(
                "Heartbeat continues during shutdown grace period",
                True,
                renewed_during_grace,
            )
            gate.set()
        _assert_worker_stops(worker, timeout=3, evidence=evidence)
        first_observation = _worker_observation(queue_engine, job)

    evidence.check(
        "SIGTERM prevents new claims",
        ([("queued", 0, None, None)], []),
        _worker_observation(queue_engine, later),
    )
    if release_during_grace:
        _assert_success(first_observation, expected, evidence)
        evidence.record(result_json=expected, attempt_history=first_observation[1])
        return

    [(status, attempt_count, owner, expires_at)], history = first_observation
    assert (status, attempt_count) == ("running", 1)
    assert owner and expires_at is not None
    evidence.check(
        "Grace expiry leaves the attempt recoverable",
        [(1, owner, "running", None, None, False)],
        history,
    )
    _await_database_time(queue_engine, expires_at, "abandoned worker lease expiration")
    with _worker(queue_engine, acceptance_artifacts, catalog_url=catalog_url) as (
        replacement,
        _,
    ):
        recovered = _await_terminal(queue_engine, job, replacement)
    _assert_success(recovered, expected, evidence, count=2)
    evidence.check(
        "Replacement records the abandoned attempt as expired",
        (1, owner, "expired", None, None, True),
        recovered[1][0],
    )
    evidence.check(
        "Replacement uses a distinct owner", True, recovered[1][1][1] != owner
    )
    evidence.record(result_json=expected, attempt_history=recovered[1])
