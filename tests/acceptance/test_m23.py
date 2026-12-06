"""Verify relation identity, history, and job publication in PostgreSQL 17."""

import importlib
import json
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Barrier
from types import ModuleType
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import inspect
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError, IntegrityError

from discovery.contracts import (
    Freshness,
    RelationType,
    ReviewState,
    Scope,
    TableIdentity,
    TableVersion,
    VerificationState,
)
from discovery.db import create_discovery_engine
from discovery.db.jobs import JobLease, JobRepository, LeaseLostError

ROOT = Path(__file__).resolve().parents[2]
PREVIOUS_REVISION = "0007_domain_registry"
REVISION = "0008_relation_persistence"
RELATION_TABLES = (
    "hypotheses",
    "hypothesis_revisions",
    "hypothesis_dependencies",
    "validation_runs",
    "evidence",
)
TABLE_UUID = UUID("4c2dae74-cde8-415e-bdc1-408fbcf7fd85")
LEFT = TableIdentity(catalog_id="lake", table_uuid=TABLE_UUID)
RIGHT = TableIdentity(catalog_id="partner", table_uuid=TABLE_UUID)
FIELD_ID = 5
PIN_ONE = TableVersion(
    metadata_location="s3://warehouse/metadata/v1.json",
    schema_id=0,
    partition_spec_id=0,
    ref="main",
    snapshot_id=100,
)
PIN_TWO = TableVersion(
    metadata_location="s3://warehouse/metadata/v2.json",
    schema_id=1,
    partition_spec_id=0,
    ref="main",
    snapshot_id=None,
)
TABLE_COUNTS = "SELECT " + ", ".join(
    f"(SELECT count(*) FROM {table})" for table in RELATION_TABLES
)


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    admin_engine = create_discovery_engine()
    schema = f"m23_{uuid4().hex}"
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
            engine = create_discovery_engine()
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
    result = subprocess.run(
        [sys.executable, "-m", "alembic", direction, revision],
        cwd=ROOT,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if result.returncode:
        pytest.fail(f"Alembic {direction} {revision} failed", pytrace=False)


def _rows(
    engine: Engine, sql: str, params: tuple[Any, ...] = ()
) -> list[tuple[Any, ...]]:
    with engine.connect() as connection:
        return [tuple(row) for row in connection.exec_driver_sql(sql, params)]


def _seed_previous(engine: Engine) -> None:
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO catalogs (catalog_id, name) "
            "VALUES ('lake', 'Lake'), ('partner', 'Partner')"
        )
        connection.exec_driver_sql(
            "INSERT INTO assets (catalog_id, table_uuid, fqn) "
            "VALUES ('lake', %s, 'sales.orders'), ('partner', %s, 'sales.orders')",
            (TABLE_UUID, TABLE_UUID),
        )
        connection.exec_driver_sql(
            "INSERT INTO column_profiles "
            "(table_identity, table_version, field_id, column_identity, metrics) "
            "VALUES (%s::jsonb, %s::jsonb, %s, %s::jsonb, '{\"rows\": 20}')",
            (
                LEFT.model_dump_json(),
                PIN_ONE.model_dump_json(),
                FIELD_ID,
                json.dumps({"table_uuid": str(TABLE_UUID), "field_id": FIELD_ID}),
            ),
        )
        _publish_domain(connection, 1, "sales")


def _publish_domain(connection: Connection, revision: int, domain: str) -> None:
    connection.exec_driver_sql(
        "INSERT INTO domain_config_revisions (revision) VALUES (%s)", (revision,)
    )
    connection.exec_driver_sql(
        "INSERT INTO domains (revision, domain_id, position) VALUES (%s, %s, 0)",
        (revision, domain),
    )
    connection.exec_driver_sql(
        "INSERT INTO namespace_domain_mappings "
        "(revision, catalog_id, namespace, domain_id, position) "
        "VALUES (%s, 'lake', ARRAY['sales'], %s, 0)",
        (revision, domain),
    )
    connection.exec_driver_sql(
        "UPDATE domain_config_current SET revision = %s", (revision,)
    )


@pytest.fixture
def engine(isolated_engine: Engine) -> Engine:
    _migrate("upgrade", "head")
    assert set(RELATION_TABLES).issubset(inspect(isolated_engine).get_table_names())
    _seed_previous(isolated_engine)
    return isolated_engine


@pytest.fixture
def relations(engine: Engine) -> ModuleType:
    return importlib.import_module("discovery.db.relations")


def _endpoints(relations: ModuleType) -> tuple[Any, Any]:
    return (
        relations.RelationEndpoint(table_identity=LEFT, field_id=FIELD_ID),
        relations.RelationEndpoint(table_identity=RIGHT, field_id=FIELD_ID),
    )


def _inputs(
    relations: ModuleType,
    *,
    later: bool = False,
    lease: JobLease | None = None,
    domain_revision: int | None = None,
) -> dict[str, Any]:
    aggregate_payload = {"matched_rows": 19, "limitations": ["metadata only"]}
    return {
        "operation_id": uuid4(),
        "revision_input": relations.RevisionInput(
            domain_config_revision=domain_revision
            if domain_revision is not None
            else 1,
            verification_state=VerificationState.PROPOSED,
            freshness=Freshness.STALE if later else Freshness.FRESH,
            review_state=ReviewState.APPROVED if later else ReviewState.UNREVIEWED,
            scope=Scope.METADATA,
            verification_level=1 if later else 0,
            score=0.8 if later else None,
            model_version="model-1" if later else None,
            feature_schema_version="features-1" if later else None,
        ),
        "left_dependency": relations.DependencyInput(
            table_version=PIN_TWO if later else PIN_ONE,
            domain_id="support" if later else "sales",
            profile_field_id=None if later else FIELD_ID,
        ),
        "right_dependency": relations.DependencyInput(
            table_version=PIN_TWO,
            domain_id=None,
            profile_field_id=None,
        ),
        "run": relations.ValidationRunInput(
            id=uuid4(),
            method="metadata",
            parameters={"scope": "metadata"},
            measurements={"rows": 20},
            limitations=["metadata only"],
            query_id=None,
            actual_cost={"bytes": 0},
            job_id=lease.job.id if lease else None,
            attempt_no=lease.attempt_no if lease else None,
        ),
        "evidence": [
            relations.EvidenceInput(
                id=uuid4(), kind="aggregate", payload=aggregate_payload
            ),
            relations.EvidenceInput(
                id=uuid4(), kind="aggregate", payload={"matched_rows": 18}
            ),
        ],
    }


def test_relation_migration_roundtrip_retains_profiles_and_domains(
    isolated_engine: Engine, evidence: Any
) -> None:
    _migrate("upgrade", PREVIOUS_REVISION)
    _seed_previous(isolated_engine)
    original = set(inspect(isolated_engine).get_table_names())

    for direction, revision in [
        ("upgrade", REVISION),
        ("downgrade", PREVIOUS_REVISION),
        ("upgrade", REVISION),
    ]:
        _migrate(direction, revision)
        inspector = inspect(isolated_engine)
        tables = (
            original if direction == "downgrade" else original.union(RELATION_TABLES)
        )
        evidence.check(
            "Migrated tables", sorted(tables), sorted(inspector.get_table_names())
        )
        evidence.check(
            "M21 profile survives migration",
            [
                (
                    LEFT.model_dump(mode="json"),
                    PIN_ONE.model_dump(mode="json"),
                    FIELD_ID,
                    {"rows": 20},
                )
            ],
            _rows(
                isolated_engine,
                "SELECT table_identity, table_version, field_id, metrics FROM column_profiles",
            ),
        )
        evidence.check(
            "M22 mapping survives migration",
            [(1, "lake", ["sales"], "sales")],
            _rows(
                isolated_engine,
                "SELECT revision, catalog_id, namespace, domain_id FROM namespace_domain_mappings",
            ),
        )
        if direction == "upgrade":
            for table, key, fk_count in [
                ("hypotheses", ["id"], 2),
                ("hypothesis_revisions", ["hypothesis_id", "revision"], 2),
                ("hypothesis_dependencies", ["hypothesis_id", "revision", "side"], 3),
                ("validation_runs", ["id"], 2),
                ("evidence", ["id"], 1),
            ]:
                evidence.check(
                    f"{table} primary key",
                    key,
                    inspector.get_pk_constraint(table)["constrained_columns"],
                )
                evidence.check(
                    f"{table} foreign keys",
                    fk_count,
                    len(inspector.get_foreign_keys(table)),
                )


def test_relation_identity_is_catalog_scoped_and_join_is_symmetric(
    engine: Engine, relations: ModuleType, evidence: Any
) -> None:
    repo = relations.RelationRepository(engine)
    left, right = _endpoints(relations)
    ready = Barrier(2, timeout=8)

    def ensure(a: Any, b: Any) -> UUID:
        with engine.begin() as connection:
            ready.wait()
            return repo.ensure_hypothesis(
                RelationType.JOIN_CANDIDATE, a, b, connection=connection
            )

    with ThreadPoolExecutor(max_workers=2) as workers:
        direct = workers.submit(ensure, left, right)
        reverse = workers.submit(ensure, right, left)
        join_id = direct.result(timeout=8)
        evidence.check(
            "Concurrent reverse join resolves to the same UUID",
            str(join_id),
            str(reverse.result(timeout=8)),
        )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE assets SET fqn = 'renamed.orders' WHERE catalog_id = 'lake'"
        )
    evidence.check(
        "Renamed asset preserves UUID",
        str(join_id),
        str(repo.ensure_hypothesis(RelationType.JOIN_CANDIDATE, left, right)),
    )
    for kind in [RelationType.INCLUSION_DEPENDENCY, RelationType.FOREIGN_KEY_CANDIDATE]:
        ids = {
            repo.ensure_hypothesis(kind, left, right),
            repo.ensure_hypothesis(kind, right, left),
        }
        evidence.check(f"{kind} identity retains direction", 2, len(ids))
    evidence.check(
        "Canonical join endpoints distinguish catalog despite equal table and field IDs",
        [("lake", TABLE_UUID, FIELD_ID, "partner", TABLE_UUID, FIELD_ID)],
        _rows(
            engine,
            "SELECT left_catalog_id, left_table_uuid, left_field_id, right_catalog_id, right_table_uuid, right_field_id FROM hypotheses WHERE id = %s",
            (join_id,),
        ),
    )
    for label, kind, first, field, second in [
        ("reverse join", RelationType.JOIN_CANDIDATE, "partner", FIELD_ID, "lake"),
        ("same endpoint", RelationType.INCLUSION_DEPENDENCY, "lake", FIELD_ID, "lake"),
        ("invalid field ID", RelationType.INCLUSION_DEPENDENCY, "lake", 0, "partner"),
        (
            "unknown asset",
            RelationType.INCLUSION_DEPENDENCY,
            "missing",
            FIELD_ID,
            "partner",
        ),
    ]:
        with pytest.raises(IntegrityError), engine.begin() as connection:
            connection.exec_driver_sql(
                "INSERT INTO hypotheses "
                "(id, relation_type, left_catalog_id, left_table_uuid, left_field_id, "
                "right_catalog_id, right_table_uuid, right_field_id, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())",
                (uuid4(), kind, first, TABLE_UUID, field, second, TABLE_UUID, FIELD_ID),
            )
        evidence.check(
            f"{label} persists nothing", [(5, 0, 0, 0, 0)], _rows(engine, TABLE_COUNTS)
        )


def test_revision_pins_profile_and_domain_history(
    engine: Engine, relations: ModuleType, evidence: Any
) -> None:
    repo = relations.RelationRepository(engine)
    left, right = _endpoints(relations)
    hypothesis_id = repo.ensure_hypothesis(RelationType.JOIN_CANDIDATE, right, left)
    evidence.check(
        "Ensure creates no revision",
        0,
        repo.get_hypothesis(hypothesis_id).current_revision,
    )
    original = _inputs(relations)

    evidence.check(
        "First revision",
        1,
        repo.append_revision(hypothesis_id, expected_revision=0, **original),
    )
    with engine.begin() as connection:
        _publish_domain(connection, 2, "support")
    updated = _inputs(relations, later=True, domain_revision=2)
    evidence.check(
        "Second revision",
        2,
        repo.append_revision(hypothesis_id, expected_revision=1, **updated),
    )

    current = repo.get_hypothesis(hypothesis_id)
    evidence.check(
        "Repository exposes the canonical pair and current revision",
        (hypothesis_id, left, right, 2),
        (current.id, current.left, current.right, current.current_revision),
    )
    evidence.check(
        "Repository exposes revision numbers in order",
        [1, 2],
        [item.revision for item in repo.list_revisions(hypothesis_id)],
    )
    evidence.check(
        "Independently stored states, scope, and score metadata",
        [
            (1, 1, "proposed", "fresh", "unreviewed", "metadata", 0, None, None, None),
            (
                2,
                2,
                "proposed",
                "stale",
                "approved",
                "metadata",
                1,
                0.8,
                "model-1",
                "features-1",
            ),
        ],
        _rows(
            engine,
            "SELECT revision, domain_config_revision, verification_state, freshness, review_state, scope, verification_level, score, model_version, feature_schema_version FROM hypothesis_revisions ORDER BY revision",
        ),
    )
    left_identity, right_identity = (
        LEFT.model_dump(mode="json"),
        RIGHT.model_dump(mode="json"),
    )
    pin_one, pin_two = PIN_ONE.model_dump(mode="json"), PIN_TWO.model_dump(mode="json")
    evidence.check(
        "Dependency history retains exact pins, profile key, domain revision and side",
        [
            (1, "left", left_identity, pin_one, FIELD_ID, FIELD_ID, 1, "sales"),
            (1, "right", right_identity, pin_two, FIELD_ID, None, 1, None),
            (2, "left", left_identity, pin_two, FIELD_ID, None, 2, "support"),
            (2, "right", right_identity, pin_two, FIELD_ID, None, 2, None),
        ],
        _rows(
            engine,
            "SELECT revision, side, table_identity, table_version, field_id, profile_field_id, domain_config_revision, domain_id FROM hypothesis_dependencies ORDER BY revision, side",
        ),
    )
    expected_evidence = [
        (entry.id, entry.payload)
        for data in (original, updated)
        for entry in sorted(data["evidence"], key=lambda item: item.id)
    ]
    evidence.record(
        hypothesis_id=str(hypothesis_id),
        evidence_ids=[str(entry_id) for entry_id, _ in expected_evidence],
    )
    evidence.check(
        "Repository orders evidence by revision and UUID",
        expected_evidence,
        [(item.id, item.payload) for item in repo.list_evidence(hypothesis_id)],
    )
    evidence.check(
        "Persisted runs retain method, aggregate measurements, cost and limitations",
        [
            (
                i,
                data["run"].id,
                "metadata",
                {"scope": "metadata"},
                {"rows": 20},
                ["metadata only"],
                None,
                {"bytes": 0},
            )
            for i, data in enumerate((original, updated), 1)
        ],
        _rows(
            engine,
            "SELECT revision, id, method, parameters, measurements, limitations, query_id, actual_cost FROM validation_runs ORDER BY revision",
        ),
    )
    for label, dependency in [
        (
            "missing pinned profile",
            {
                "table_version": PIN_TWO,
                "profile_field_id": FIELD_ID,
                "domain_id": "sales",
            },
        ),
        (
            "foreign field profile",
            {
                "table_version": PIN_ONE,
                "profile_field_id": FIELD_ID + 1,
                "domain_id": "sales",
            },
        ),
        (
            "domain belongs to another revision",
            {
                "table_version": PIN_ONE,
                "profile_field_id": FIELD_ID,
                "domain_id": "support",
            },
        ),
    ]:
        invalid = _inputs(relations)
        invalid["left_dependency"] = relations.DependencyInput(**dependency)
        with pytest.raises((IntegrityError, ValueError)):
            repo.append_revision(hypothesis_id, expected_revision=2, **invalid)
        evidence.check(label, [(1, 2, 4, 2, 4)], _rows(engine, TABLE_COUNTS))
    for table, column in [
        ("hypothesis_revisions", "freshness"),
        ("hypothesis_dependencies", "table_version"),
        ("validation_runs", "measurements"),
        ("evidence", "payload"),
    ]:
        for sql in (
            f"UPDATE {table} SET {column} = {column}",
            f"DELETE FROM {table}",
            f"TRUNCATE {table} CASCADE",
        ):
            with pytest.raises(DBAPIError), engine.begin() as connection:
                connection.exec_driver_sql(sql)
            evidence.check(
                f"Rejected {sql}", [(1, 2, 4, 2, 4)], _rows(engine, TABLE_COUNTS)
            )


def test_compare_and_swap_preserves_winner_and_idempotency(
    engine: Engine, relations: ModuleType, evidence: Any
) -> None:
    repo = relations.RelationRepository(engine)
    hypothesis_id = repo.ensure_hypothesis(
        RelationType.FOREIGN_KEY_CANDIDATE, *_endpoints(relations)
    )
    first = _inputs(relations)
    evidence.check(
        "Initial revision",
        1,
        repo.append_revision(hypothesis_id, expected_revision=0, **first),
    )
    ready = Barrier(2, timeout=8)
    candidates = [_inputs(relations), _inputs(relations)]
    candidates[0]["evidence"].pop()

    def append(inputs: dict[str, Any]) -> int | str:
        try:
            with engine.begin() as connection:
                ready.wait()
                return repo.append_revision(
                    hypothesis_id, expected_revision=1, connection=connection, **inputs
                )
        except relations.RelationRevisionConflictError:
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as workers:
        calls = [workers.submit(append, inputs) for inputs in candidates]
        outcomes = [call.result(timeout=8) for call in calls]
    evidence.record(outcomes=outcomes)
    evidence.check(
        "One new revision and one CAS conflict", {2, "conflict"}, set(outcomes)
    )
    winner = candidates[outcomes.index(2)]
    evidence.check(
        "Identical retry returns historical revision",
        1,
        repo.append_revision(hypothesis_id, expected_revision=0, **first),
    )

    different = first | {"run": winner["run"]}
    with pytest.raises(relations.RelationOperationConflictError):
        repo.append_revision(hypothesis_id, expected_revision=0, **different)
    evidence.check(
        "Only the first operation and winner persist",
        [(1, first["operation_id"]), (2, winner["operation_id"])],
        _rows(
            engine,
            "SELECT revision, operation_id FROM hypothesis_revisions ORDER BY revision",
        ),
    )
    expected = [
        (revision, item.id, item.payload)
        for revision, entry in enumerate((first, winner), 1)
        for item in sorted(entry["evidence"], key=lambda item: item.id)
    ]
    evidence.check(
        "CAS preserves committed historical and current payloads",
        expected,
        _rows(
            engine,
            "SELECT r.revision, e.id, e.payload FROM validation_runs r JOIN evidence e ON e.run_id = r.id ORDER BY r.revision, e.id",
        ),
    )
    evidence.check(
        "CAS and retries add no duplicate cells",
        [(1, 2, 4, 2, len(expected))],
        _rows(engine, TABLE_COUNTS),
    )


@pytest.mark.parametrize(
    "outcome", ["success", "callback_error", "expired_during_publish", "reclaimed"]
)
def test_job_completion_and_relation_publication_are_atomic(
    engine: Engine, relations: ModuleType, evidence: Any, outcome: str
) -> None:
    jobs = JobRepository(engine)
    repo = relations.RelationRepository(engine)
    job = jobs.enqueue(job_type="discovery", idempotency_key="m23", payload={})
    lease = jobs.claim(owner="worker", lease_duration=timedelta(minutes=1))
    assert lease is not None
    left, right = _endpoints(relations)
    data = _inputs(relations, lease=lease)
    published: list[UUID] = []

    def publish(connection: Connection) -> None:
        hypothesis_id = repo.ensure_hypothesis(
            RelationType.JOIN_CANDIDATE, left, right, connection=connection
        )
        repo.append_revision(
            hypothesis_id, expected_revision=0, connection=connection, **data
        )
        published.append(hypothesis_id)
        if outcome == "callback_error":
            raise RuntimeError("callback failed after staging relation rows")
        if outcome == "expired_during_publish":
            connection.exec_driver_sql(
                "UPDATE jobs SET lease_expires_at = statement_timestamp() WHERE id = %s",
                (job.id,),
            )

    if outcome == "reclaimed":
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "UPDATE jobs SET lease_expires_at = statement_timestamp() WHERE id = %s",
                (job.id,),
            )
        replacement = jobs.claim(
            owner="replacement", lease_duration=timedelta(minutes=1)
        )
        assert replacement is not None
        evidence.check("Lease reclaimed by a new attempt", 2, replacement.attempt_no)

    if outcome == "success":
        completed = jobs.complete(lease, result={"count": 1}, publish=publish)
        evidence.check("Job completion status", "succeeded", completed.status)
        hypothesis_id = published[0]
        evidence.check(
            "Published current revision",
            1,
            repo.get_hypothesis(hypothesis_id).current_revision,
        )
        evidence.check(
            "Published revision history",
            [1],
            [item.revision for item in repo.list_revisions(hypothesis_id)],
        )
        evidence.check(
            "Published evidence IDs",
            sorted(item.id for item in data["evidence"]),
            [item.id for item in repo.list_evidence(hypothesis_id)],
        )
        evidence.check(
            "All rows committed together",
            [(1, 1, 2, 1, 2)],
            _rows(engine, TABLE_COUNTS),
        )
        evidence.check(
            "Run is linked to the committed job attempt",
            [(hypothesis_id, 1, job.id, 1, "succeeded", {"count": 1})],
            _rows(
                engine,
                "SELECT r.hypothesis_id, r.revision, r.job_id, r.attempt_no, a.status, a.result FROM validation_runs r JOIN job_attempts a ON (a.job_id, a.attempt_no) = (r.job_id, r.attempt_no)",
            ),
        )
    else:
        if outcome == "callback_error":
            with pytest.raises(
                RuntimeError, match="callback failed after staging relation rows"
            ):
                jobs.complete(lease, publish=publish)
        else:
            with pytest.raises(LeaseLostError):
                jobs.complete(lease, publish=publish)
        evidence.check(
            "Callback staged rows only with a valid initial lease",
            int(outcome != "reclaimed"),
            len(published),
        )
        evidence.check(
            "Failure commits no relation rows",
            [(0, 0, 0, 0, 0)],
            _rows(engine, TABLE_COUNTS),
        )
        expected_lease = (2, "replacement") if outcome == "reclaimed" else (1, "worker")
        evidence.check(
            "Job retains active attempt after rollback",
            [("running", *expected_lease)],
            _rows(
                engine,
                "SELECT status, attempt_count, lease_owner FROM jobs WHERE id = %s",
                (job.id,),
            ),
        )
