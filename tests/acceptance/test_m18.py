"""Exercise budget admission and policy administration in PostgreSQL 17."""

import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier
from typing import Any, cast
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from discovery import db
from discovery.api import create_app

ROOT = Path(__file__).resolve().parents[2]
PREVIOUS_REVISION = "0003_worker_leases"
BUDGET_TABLES = {"budget_policies", "budget_windows", "budget_reservations"}
BUDGETS = "/v1/budgets"
ADMIN = {"Authorization": "Bearer m18-admin"}
READER = {"Authorization": "Bearer m18-reader"}
DIMENSIONS = (
    "physical_input_bytes",
    "cpu_ms",
    "wall_ms",
    "query_count",
    "concurrency",
    "metadata_bytes",
    "metadata_requests",
)
LIMITS = dict.fromkeys(DIMENSIONS, 100)
ESTIMATE = dict.fromkeys(DIMENSIONS, 0) | {"concurrency": 1}
TIMEOUT = 8


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    admin_engine = db.create_discovery_engine()
    schema = f"m18_{uuid4().hex}"
    try:
        with admin_engine.begin() as connection:
            version = int(
                connection.exec_driver_sql("SHOW server_version_num").scalar_one()
            )
            assert version // 10000 == 17
            connection.exec_driver_sql(f"CREATE SCHEMA {schema}")
        try:
            url = admin_engine.url.update_query_dict(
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
            with admin_engine.begin() as connection:
                connection.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
    finally:
        admin_engine.dispose()


def _migrate(direction: str, revision: str) -> None:
    migration = subprocess.run(
        [sys.executable, "-m", "alembic", direction, revision],
        cwd=ROOT,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if migration.returncode:
        pytest.fail(f"Alembic {direction} {revision} failed", pytrace=False)


@pytest.fixture
def budget_engine(isolated_engine: Engine) -> Engine:
    _migrate("upgrade", "head")
    return isolated_engine


@pytest.fixture
def client(
    budget_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> Iterator[TestClient]:
    monkeypatch.setenv("DISCOVERY_API_ADMIN_TOKEN", "m18-admin")
    monkeypatch.setenv("DISCOVERY_API_READER_TOKEN", "m18-reader")
    with TestClient(create_app()) as api_client:
        yield api_client


def _repository(engine: Engine, **kwargs: Any) -> Any:
    repository = getattr(db, "BudgetRepository", None)
    if repository is None:
        pytest.fail("discovery.db does not export BudgetRepository", pytrace=False)
    return repository(engine, **kwargs)


def _rows(engine: Engine, query: str, *parameters: object) -> list[tuple[Any, ...]]:
    with engine.connect() as connection:
        return [tuple(row) for row in connection.exec_driver_sql(query, parameters)]


def _policy(domain: str | None, **limits: int) -> dict[str, Any]:
    return {"warehouse": "lake", "domain": domain, "limits": LIMITS | limits}


def _put(client: TestClient, policy_id: str, domain: str | None, **limits: int) -> None:
    response = client.put(
        f"{BUDGETS}/{policy_id}", json=_policy(domain, **limits), headers=ADMIN
    )
    assert response.is_success, response.status_code


def _state(client: TestClient) -> dict[str, Any]:
    response = client.get(BUDGETS, headers=ADMIN)
    assert response.status_code == 200
    return {row["id"]: row for row in response.json()["items"]}


def _reserve(
    repository: Any,
    key: str,
    *,
    domain: str = "sales",
    source: str = "trino",
    estimate: dict[str, int | None] | None = None,
    **costs: int | None,
) -> Any:
    return repository.reserve(
        key, "lake", domain, source, ESTIMATE | (estimate or {}) | costs
    )


def test_budget_migration_preserves_jobs_on_upgrade_and_downgrade(
    isolated_engine: Engine, evidence: Any
) -> None:
    _migrate("upgrade", PREVIOUS_REVISION)
    job_id = uuid4()
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO jobs (id, job_type, idempotency_key, payload, priority, "
            "created_at, status, attempt_count) "
            "VALUES (%s, 'test', 'm18', '{}'::jsonb, 0, clock_timestamp(), 'queued', 0)",
            (job_id,),
        )
    existing = _rows(isolated_engine, "SELECT to_jsonb(jobs) FROM jobs")

    _migrate("upgrade", "head")
    evidence.check(
        "Budget tables installed",
        BUDGET_TABLES,
        BUDGET_TABLES & set(inspect(isolated_engine).get_table_names()),
    )
    assert _rows(isolated_engine, "SELECT to_jsonb(jobs) FROM jobs") == existing
    _migrate("downgrade", PREVIOUS_REVISION)
    assert BUDGET_TABLES.isdisjoint(inspect(isolated_engine).get_table_names())
    assert _rows(isolated_engine, "SELECT to_jsonb(jobs) FROM jobs") == existing


def test_budgets_api_uses_migrated_schema_and_admin_role(
    budget_engine: Engine, client: TestClient, evidence: Any
) -> None:
    evidence.check(
        "API connections use the isolated migration schema",
        _rows(budget_engine, "SELECT current_schema()"),
        _rows(cast(FastAPI, client.app).state.engine, "SELECT current_schema()"),
    )
    for headers, status in [({}, 401), (READER, 403), (ADMIN, 200)]:
        assert client.get(BUDGETS, headers=headers).status_code == status
    for headers, status in [({}, 401), (READER, 403)]:
        assert (
            client.put(
                f"{BUDGETS}/warehouse", json=_policy(None), headers=headers
            ).status_code
            == status
        )

    _put(client, "warehouse", None)
    _put(client, "sales", "sales")
    paths = client.get("/openapi.json").json()["paths"]
    assert "get" in paths[BUDGETS]
    assert "put" in paths[f"{BUDGETS}/{{id}}"]
    evidence.check(
        "HTTP writes both policy scopes into the migrated schema",
        [("sales", "lake", "sales"), ("warehouse", "lake", None)],
        _rows(
            budget_engine,
            "SELECT id, warehouse, domain FROM budget_policies ORDER BY id",
        ),
    )
    full_listing = client.get(BUDGETS, headers=ADMIN).json()["items"]
    paged_listing = [
        client.get(
            BUDGETS, params={"limit": 1, "offset": offset}, headers=ADMIN
        ).json()["items"]
        for offset in range(3)
    ]
    assert paged_listing == [[full_listing[0]], [full_listing[1]], []]
    assert _state(client)["warehouse"]["limits"] == LIMITS


@pytest.mark.parametrize(
    "invalid", ["negative", "boolean", "fraction", "missing", "null"]
)
def test_put_rejects_invalid_limit_vectors(client: TestClient, invalid: str) -> None:
    payload = _policy(None)
    if invalid == "missing":
        del payload["limits"]["cpu_ms"]
    else:
        payload["limits"]["cpu_ms"] = {
            "negative": -1,
            "boolean": True,
            "fraction": 0.5,
            "null": None,
        }[invalid]

    response = client.put(f"{BUDGETS}/warehouse", json=payload, headers=ADMIN)

    assert response.status_code == 422
    assert _state(client) == {}


def test_policy_scope_is_unique_and_immutable(
    budget_engine: Engine, client: TestClient
) -> None:
    _put(client, "warehouse", None)
    _put(client, "sales", "sales")
    for policy_id, domain in [
        ("duplicate", None),
        ("duplicate", "sales"),
        ("sales", "marketing"),
    ]:
        response = client.put(
            f"{BUDGETS}/{policy_id}", json=_policy(domain), headers=ADMIN
        )
        assert response.status_code == 409

    with pytest.raises(IntegrityError), budget_engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE budget_policies SET domain = NULL WHERE id = 'sales'"
        )
    assert _state(client)["sales"]["domain"] == "sales"


@pytest.mark.parametrize(
    ("same_domain", "warehouse_limit", "domain_limit"),
    [(True, 100, 100), (False, 100, 200), (True, 200, 100)],
    ids=["both-limit", "shared-warehouse-limits", "domain-limits"],
)
def test_parallel_reservations_never_overbook_either_scope(
    budget_engine: Engine,
    client: TestClient,
    evidence: Any,
    same_domain: bool,
    warehouse_limit: int,
    domain_limit: int,
) -> None:
    repository = _repository(budget_engine)
    _put(client, "warehouse", None, cpu_ms=warehouse_limit)
    _put(client, "sales", "sales", cpu_ms=domain_limit)
    if not same_domain:
        _put(client, "marketing", "marketing", cpu_ms=domain_limit)
    domains = ["sales", "sales" if same_domain else "marketing"]
    ready = Barrier(2, timeout=TIMEOUT)

    def reserve(key: str, domain: str) -> Any:
        ready.wait()
        return _reserve(repository, key, domain=domain, cpu_ms=60)

    keys = ["first", "second"]
    with ThreadPoolExecutor(max_workers=2) as workers:
        pending = [
            workers.submit(reserve, key, domain)
            for key, domain in zip(keys, domains, strict=True)
        ]
        admissions = [future.result(timeout=TIMEOUT) for future in pending]

    assert sorted(admission.status for admission in admissions) == [
        "deferred",
        "reserved",
    ]
    assert (
        next(
            admission for admission in admissions if admission.status == "deferred"
        ).reason
        == "insufficient_budget"
    )
    winner_index = next(
        i for i, admission in enumerate(admissions) if admission.status == "reserved"
    )
    winner = admissions[winner_index]
    evidence.check(
        "One persisted admission connects both windows",
        [
            (
                keys[winner_index],
                "trino",
                winner.warehouse_window_id,
                winner.domain_window_id,
            )
        ],
        _rows(
            budget_engine,
            "SELECT action_key, source, warehouse_window_id, domain_window_id FROM budget_reservations",
        ),
    )
    state = _state(client)
    for policy_id, item in state.items():
        spent = 60 if policy_id in {"warehouse", domains[winner_index]} else 0
        assert item["used"]["cpu_ms"] == 0
        assert item["reserved"]["cpu_ms"] == spent
        assert item["remaining"]["cpu_ms"] == item["limits"]["cpu_ms"] - spent
        assert item["active_slots"] == bool(spent)


@pytest.mark.parametrize("dimension", DIMENSIONS)
def test_reserve_checks_each_dimension_and_accepts_exact_remainder(
    budget_engine: Engine, client: TestClient, dimension: str
) -> None:
    repository = _repository(budget_engine)
    _put(client, "warehouse", None, **{dimension: 10})
    _put(client, "sales", "sales", **{dimension: 10})
    assert _reserve(repository, "first", estimate={dimension: 6}).status == "reserved"

    rejected = _reserve(repository, "second", estimate={dimension: 5})
    exact = _reserve(repository, "second", estimate={dimension: 4})

    assert (rejected.status, rejected.reason, exact.status) == (
        "deferred",
        "insufficient_budget",
        "reserved",
    )
    assert _rows(budget_engine, "SELECT count(*) FROM budget_reservations") == [(2,)]
    for item in _state(client).values():
        assert item["remaining"][dimension] == 0


def test_admission_fails_closed_and_only_new_reservation_runs_io(
    budget_engine: Engine, client: TestClient, evidence: Any
) -> None:
    repository = _repository(budget_engine)
    _put(client, "warehouse", None, cpu_ms=10)
    missing = _reserve(repository, "missing")
    _put(client, "sales", "sales", cpu_ms=10)
    calls: list[Any] = []

    def execute(key: str, cpu_ms: int | None) -> Any:
        return repository.execute(
            key,
            "lake",
            "sales",
            "direct",
            ESTIMATE | {"cpu_ms": cpu_ms},
            callback=calls.append,
        )

    unknown = execute("unknown", None)
    assert _rows(budget_engine, "SELECT count(*) FROM budget_reservations") == [(0,)]
    assert calls == []
    initial = execute("key", 10)
    replay = execute("key", 10)
    over_limit = execute("blocked", 1)
    with pytest.raises(ValueError):
        execute("key", 9)
    with pytest.raises(ValueError):
        _reserve(repository, "no-slot", concurrency=0)

    evidence.check(
        "Denied admissions have explicit reasons",
        ["missing_policy", "unknown_cost", "insufficient_budget"],
        [missing.reason, unknown.reason, over_limit.reason],
    )
    assert (initial.status, replay.status, replay.is_new) == (
        "reserved",
        "reserved",
        False,
    )
    assert initial.reservation_id == replay.reservation_id
    assert initial.estimate == ESTIMATE | {"cpu_ms": 10}
    assert initial.source == "direct"
    assert initial.is_new
    assert calls == [initial]
    assert _rows(
        budget_engine, "SELECT action_key, source FROM budget_reservations"
    ) == [("key", "direct")]
    with budget_engine.begin() as connection:
        connection.exec_driver_sql(
            "ALTER TABLE budget_reservations ADD CONSTRAINT m18_block_new CHECK (action_key = 'key')"
        )
    with pytest.raises(SQLAlchemyError):
        execute("storage-error", 0)
    assert calls == [initial]


def test_hourly_budget_resets_at_boundary_but_keeps_live_slots(
    budget_engine: Engine, client: TestClient, evidence: Any
) -> None:
    boundary = datetime(2026, 12, 12, 10, tzinfo=UTC)
    now = boundary - timedelta(microseconds=1)

    def clock(connection: Connection) -> datetime:
        return connection.exec_driver_sql("SELECT %s::timestamptz", (now,)).scalar_one()

    repository = _repository(budget_engine, clock=clock)
    _put(client, "warehouse", None, cpu_ms=10, concurrency=2)
    _put(client, "sales", "sales", cpu_ms=10, concurrency=2)
    previous = _reserve(repository, "previous", cpu_ms=10, concurrency=2)
    assert previous.status == "reserved"
    assert _reserve(repository, "next", cpu_ms=10).status == "deferred"

    now = boundary
    blocked_by_slots = _reserve(repository, "next", cpu_ms=10)
    _put(client, "warehouse", None, cpu_ms=10, concurrency=3)
    _put(client, "sales", "sales", cpu_ms=10, concurrency=3)
    current = _reserve(repository, "next", cpu_ms=10)

    assert (blocked_by_slots.status, blocked_by_slots.reason) == (
        "deferred",
        "insufficient_budget",
    )
    assert current.status == "reserved"
    assert previous.warehouse_window_id != current.warehouse_window_id
    assert previous.domain_window_id != current.domain_window_id
    evidence.check(
        "Both reservations retain their original windows",
        4,
        _rows(budget_engine, "SELECT count(*) FROM budget_windows")[0][0],
    )
    assert _rows(budget_engine, "SELECT count(*) FROM budget_reservations") == [(2,)]
    assert {item["active_slots"] for item in _state(client).values()} == {3}


def test_policy_put_races_with_reserve_and_persists_lower_limit(
    budget_engine: Engine, client: TestClient
) -> None:
    repository = _repository(budget_engine)
    _put(client, "warehouse", None, cpu_ms=100)
    _put(client, "sales", "sales", cpu_ms=100)
    assert _reserve(repository, "prior", cpu_ms=40).status == "reserved"
    ready = Barrier(2, timeout=TIMEOUT)

    def tighten() -> None:
        ready.wait()
        _put(client, "sales", "sales", cpu_ms=30)

    def reserve() -> Any:
        ready.wait()
        return _reserve(repository, "concurrent", cpu_ms=60)

    with ThreadPoolExecutor(max_workers=2) as workers:
        update = workers.submit(tighten)
        pending = workers.submit(reserve)
        update.result(timeout=TIMEOUT)
        admission = pending.result(timeout=TIMEOUT)

    assert admission.status in {"reserved", "deferred"}
    expected_reserved = 100 if admission.status == "reserved" else 40
    state = _state(client)
    assert state["sales"]["limits"]["cpu_ms"] == 30
    assert state["sales"]["remaining"]["cpu_ms"] == 0
    assert {item["reserved"]["cpu_ms"] for item in state.values()} == {
        expected_reserved
    }
    fresh_engine = db.create_discovery_engine()
    try:
        fresh_admission = _reserve(_repository(fresh_engine), "too-late", cpu_ms=1)
        assert (fresh_admission.status, fresh_admission.reason) == (
            "deferred",
            "insufficient_budget",
        )
    finally:
        fresh_engine.dispose()
