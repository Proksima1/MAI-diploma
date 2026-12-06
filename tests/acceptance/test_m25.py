"""Verify live L1 scoring, persisted evidence and atomic worker publication."""

import json
import signal
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from block3_fixtures import DiscoveryTables, publish_domains
from block3_fixtures import discovery_profiles as _discovery_profiles
from block3_fixtures import discovery_tables as _discovery_tables
from sqlalchemy import Table, func, select
from sqlalchemy.engine import Connection, Engine, Row
from test_m19 import engine as _engine
from test_m19 import isolated_engine as _isolated_engine
from test_m21 import ProfilingRun, _expire
from test_m21 import run as _run

from discovery.db import JobRepository
from discovery.db.domains import DomainRegistryRepository
from discovery.db.jobs import Job, JobLease, LeaseLostError
from discovery.db.relations import RelationRepository
from discovery.db.schema import (
    budget_ledger,
    hypotheses,
    hypothesis_dependencies,
    hypothesis_revisions,
    job_attempts,
    l0_operations,
    validation_runs,
)
from discovery.db.schema import evidence as relation_evidence
from discovery.l0 import JsonObject, TablePin, compute_l0, prepare_tables
from discovery.worker import WorkerSettings, _run_attempt, run_worker

discovery_tables = _discovery_tables
discovery_profiles = _discovery_profiles
engine = _engine
isolated_engine = _isolated_engine
run = _run
MODEL = "l1-v1"
SCHEMA = "l1-features-v1"
DURATION = timedelta(minutes=1)
PUBLICATION_TABLES = (
    hypotheses,
    hypothesis_revisions,
    hypothesis_dependencies,
    validation_runs,
    relation_evidence,
    l0_operations,
)


def _pin_json(pin: TablePin) -> JsonObject:
    return {
        "identity": pin.identity.model_dump(mode="json"),
        "version": pin.version.model_dump(mode="json"),
    }


def _prepare(
    engine: Engine, tables: DiscoveryTables
) -> tuple[dict[str, TablePin], int]:
    prepare_tables(engine, tables.adapter, list(tables.identifiers.values()))
    revision = publish_domains(
        DomainRegistryRepository(engine), tables.namespaces, revision=0
    )
    return {
        role: TablePin(pin.identity, pin.version) for role, pin in tables.pins.items()
    }, revision


def _enqueue(
    jobs: JobRepository, source: TablePin, targets: list[TablePin], revision: int
) -> Job:
    return jobs.enqueue(
        job_type="generate_l1",
        idempotency_key=uuid4().hex,
        payload={
            "source": _pin_json(source),
            "allowed": [_pin_json(pin) for pin in targets],
            "domain_revision": revision,
            "top_k": 2,
            "config_version": "l0-v1",
        },
    )


def _attempt(engine: Engine, job: Job, number: int = 1) -> Row[Any]:
    with engine.connect() as connection:
        return connection.execute(
            select(job_attempts).filter_by(job_id=job.id, attempt_no=number)
        ).one()


def _counts(connection: Connection, tables: tuple[Table, ...]) -> tuple[int, ...]:
    return tuple(
        int(connection.execute(select(func.count()).select_from(table)).scalar_one())
        for table in tables
    )


def _unexpected_io(*_args: Any, **_kwargs: Any) -> Any:
    pytest.fail("L0/L1 must use PostgreSQL metadata and profiles only")


def _block_io(monkeypatch: pytest.MonkeyPatch) -> None:
    for path in (
        "discovery.iceberg.IcebergMetadataAdapter.load_table",
        "discovery.direct_read.AccountedS3Reader.get",
        "discovery.direct_read.AccountedS3Reader.head",
        "pyiceberg.table.Table.scan",
        "trino.dbapi.Cursor.execute",
    ):
        monkeypatch.setattr(path, _unexpected_io)


def _drain_worker(jobs: JobRepository, monkeypatch: pytest.MonkeyPatch) -> None:
    claim = jobs.claim

    def stop_when_empty(**kwargs: Any) -> JobLease | None:
        lease = claim(**kwargs)
        if lease is None:
            stop = signal.getsignal(signal.SIGTERM)
            assert callable(stop)
            stop(signal.SIGTERM, None)
        return lease

    with monkeypatch.context() as patch:
        patch.setattr(jobs, "claim", stop_when_empty)
        run_worker(jobs, WorkerSettings(), connect=_unexpected_io)


def _published(
    connection: Connection,
    repository: RelationRepository,
    candidate: dict[str, Any],
    job: Job,
    pins: dict[str, TablePin],
    revision: int,
    evidence: Any,
) -> dict[str, Any]:
    hypothesis_id = UUID(candidate["hypothesis_id"])
    hypothesis = repository.get_hypothesis(hypothesis_id)
    assert hypothesis is not None
    target = next(
        role
        for role, pin in pins.items()
        if pin.identity.model_dump(mode="json") == candidate["target_identity"]
    )
    l0, l1 = repository.list_revisions(hypothesis_id)[-2:]
    assert l0.run is not None and l1.run is not None
    stored = {item.revision: item for item in repository.list_evidence(hypothesis_id)}
    metadata = stored[l1.revision]
    expected_endpoints = {
        pins["customers"].identity: ("customers", candidate["source_field_id"]),
        pins[target].identity: (target, candidate["target_field_id"]),
    }
    endpoints = (hypothesis.left, hypothesis.right)
    evidence.check(
        "Relation remains a proposed metadata join candidate",
        ("join_candidate", 1, "proposed", "metadata", "fresh", "unreviewed"),
        (
            hypothesis.relation_type,
            l1.verification_level,
            l1.verification_state,
            l1.scope,
            l1.freshness,
            l1.review_state,
        ),
    )
    evidence.check(
        "Both levels and their operation IDs are visible after commit",
        (
            0,
            None,
            job.id,
            candidate["l0_revision"],
            candidate["revision"],
            l0.revision + 1,
            uuid5(job.id, "l1"),
            "structural_l0",
        ),
        (
            l0.verification_level,
            l0.score,
            l0.operation_id,
            l0.revision,
            l1.revision,
            l1.revision,
            l1.operation_id,
            l0.run.method,
        ),
    )
    evidence.check(
        "Canonical pair retains both endpoints",
        sorted(expected_endpoints, key=lambda pin: (pin.catalog_id, pin.table_uuid)),
        [endpoint.table_identity for endpoint in endpoints],
    )
    for endpoint, dependency in zip(
        endpoints, (l1.left_dependency, l1.right_dependency), strict=True
    ):
        role, field = expected_endpoints[endpoint.table_identity]
        evidence.check(
            f"{role} dependency records the version, domain and stable profile field",
            (pins[role].version, role, field, field),
            (
                dependency.table_version,
                dependency.domain_id,
                dependency.profile_field_id,
                endpoint.field_id,
            ),
        )
    evidence.check(
        "L1 run and evidence carry the score, versions, job ownership and limitations",
        (
            revision,
            MODEL,
            SCHEMA,
            candidate["score"],
            job.id,
            1,
            {},
            "metadata_l1",
            "metadata_l1",
            l1.run.id,
            candidate["limitations"],
            True,
        ),
        (
            l1.domain_config_revision,
            l1.model_version,
            l1.feature_schema_version,
            l1.score,
            l1.run.job_id,
            l1.run.attempt_no,
            l1.run.actual_cost,
            l1.run.method,
            metadata.kind,
            metadata.run_id,
            l1.run.limitations,
            bool(candidate["limitations"]),
        ),
    )
    expected_payload = {
        key: candidate[key]
        for key in ("score", "features", "contributions", "limitations")
    } | {"model_version": MODEL, "feature_schema_version": SCHEMA}
    evidence.check(
        "Stored evidence reproduces the safe candidate projection",
        expected_payload,
        {key: metadata.payload.get(key) for key in expected_payload},
    )
    evidence.check(
        "Original structural evidence remains available",
        "structural",
        stored[l0.revision].kind,
    )
    evidence.check(
        "A separate connection sees the committed current revision",
        l1.revision,
        connection.execute(
            select(func.max(hypothesis_revisions.c.revision)).where(
                hypothesis_revisions.c.hypothesis_id == hypothesis_id
            )
        ).scalar_one(),
    )
    return metadata.payload


def test_worker_scores_and_repeats_live_m21_profiles(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    discovery_profiles: ProfilingRun,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins, revision = _prepare(engine, discovery_tables)
    source = pins["customers"]
    targets = [pins["orders"], pins["customer_events"]]
    jobs = JobRepository(engine)
    repository = RelationRepository(engine)
    previous_calls = list(discovery_profiles.calls)
    _block_io(monkeypatch)
    with engine.connect() as observer:
        before = _counts(observer, (budget_ledger,))
        shortlist = [
            item.result()
            for item in compute_l0(
                engine,
                source=source,
                allowed=targets,
                domain_revision=revision,
                top_k=2,
                config_version="l0-v1",
            ).candidates
        ]
        first = _enqueue(jobs, source, targets, revision)

        _drain_worker(jobs, monkeypatch)

        attempt = _attempt(engine, first)
        evidence.record(worker_result=attempt.result, expected_shortlist=shortlist)
        evidence.check(
            "Worker succeeds on a generate_l1 job",
            ("succeeded", None),
            (attempt.status, attempt.error),
        )
        result = attempt.result
        evidence.check(
            "Report versions",
            (MODEL, SCHEMA, revision),
            (
                result["model_version"],
                result["l1_feature_schema_version"],
                result["domain_revision"],
            ),
        )
        candidates = result["candidates"]
        evidence.check(
            "L1 preserves the exact L0 shortlist order and identities",
            shortlist,
            [
                {key: row[key] for key in expected}
                for row, expected in zip(candidates, shortlist, strict=True)
            ],
        )
        expected_scores = {
            "orders": ("compatible", 0.90, 0.15),
            "customer_events": ("disjoint", 0.60, -0.15),
        }
        original = {}
        for role, expected in expected_scores.items():
            (candidate,) = [
                row
                for row in candidates
                if row["target_identity"] == _pin_json(pins[role])["identity"]
            ]
            features = candidate["features"]
            evidence.check(
                f"{role} range and null contributions are explainable",
                (*expected, 0.0, 0.0, False, False, False),
                (
                    features["range_state"],
                    candidate["score"],
                    candidate["contributions"]["range"],
                    features["source_null_fraction"],
                    features["target_null_fraction"],
                    features["range_missing"],
                    features["source_null_missing"],
                    features["target_null_missing"],
                ),
            )
            original[candidate["hypothesis_id"]] = _published(
                observer, repository, candidate, first, pins, revision, evidence
            )
        second = _enqueue(jobs, source, list(reversed(targets)), revision)
        _drain_worker(jobs, monkeypatch)
        repeated = _attempt(engine, second)
        evidence.check("Independent repeat succeeds", "succeeded", repeated.status)
        replay = {
            candidate["hypothesis_id"]: _published(
                observer, repository, candidate, second, pins, revision, evidence
            )
            for candidate in repeated.result["candidates"]
        }
        evidence.record(
            first_evidence=original,
            repeat_evidence=replay,
            repeated_result=repeated.result,
        )
        evidence.check(
            "Independent job reproduces L1 evidence exactly", original, replay
        )
        serialized = json.dumps([result, original, repeated.result, replay])
        evidence.check(
            "Result and evidence omit private metric names and bound values",
            [],
            [
                value
                for value in (
                    "lower_bounds",
                    "upper_bounds",
                    "7001",
                    "7003",
                    "7101",
                    "7103",
                )
                if f'"{value}"' in serialized or f": {value}" in serialized
            ],
        )
        evidence.check(
            "L0/L1 add no I/O charges", before, _counts(observer, (budget_ledger,))
        )
        evidence.check(
            "The M21 I/O transport sees no extra requests",
            previous_calls,
            discovery_profiles.calls,
        )


def test_worker_uses_unknown_when_the_exact_pin_has_no_profile(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    discovery_profiles: ProfilingRun,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins, revision = _prepare(engine, discovery_tables)
    table = discovery_tables.tables["orders"]
    with table.transaction() as transaction:
        transaction.set_properties(comment="Metadata-only change for the new pin")
    (updated,) = prepare_tables(
        engine, discovery_tables.adapter, [discovery_tables.identifiers["orders"]]
    )
    original = pins["orders"]
    evidence.check(
        "The same snapshot has a new metadata version",
        (original.identity, original.version.snapshot_id, True),
        (
            updated.identity,
            updated.version.snapshot_id,
            updated.version.metadata_location != original.version.metadata_location,
        ),
    )
    jobs = JobRepository(engine)
    job = _enqueue(jobs, pins["customers"], [updated], revision)
    previous_calls = list(discovery_profiles.calls)
    _block_io(monkeypatch)
    with engine.connect() as observer:
        before = _counts(observer, (budget_ledger,))

        _drain_worker(jobs, monkeypatch)

        attempt = _attempt(engine, job)
        evidence.record(worker_result=attempt.result)
        evidence.check("Unprofiled target is allowed", "succeeded", attempt.status)
        (candidate,) = attempt.result["candidates"]
        features = candidate["features"]
        evidence.check(
            "Only the precisely pinned source contributes null evidence",
            (
                "unknown",
                "missing_profile",
                "missing_profile",
                True,
                False,
                True,
                0.0,
                None,
                0.0,
                0.05,
                0.0,
                0.70,
            ),
            (
                features["range_state"],
                features["target_range_reason"],
                features["target_null_reason"],
                features["range_missing"],
                features["source_null_missing"],
                features["target_null_missing"],
                features["source_null_fraction"],
                features["target_null_fraction"],
                candidate["contributions"]["range"],
                candidate["contributions"]["source_null"],
                candidate["contributions"]["target_null"],
                candidate["score"],
            ),
        )
        repository = RelationRepository(engine)
        hypothesis = repository.get_hypothesis(UUID(candidate["hypothesis_id"]))
        assert hypothesis is not None and hypothesis.current is not None
        dependencies = {
            hypothesis.left.table_identity: hypothesis.current.left_dependency,
            hypothesis.right.table_identity: hypothesis.current.right_dependency,
        }
        target = dependencies[updated.identity]
        evidence.check(
            "Unprofiled dependency retains the exact target version",
            (updated.version, "orders", None),
            (target.table_version, target.domain_id, target.profile_field_id),
        )
        evidence.check(
            "No extra transport calls or ledger entries for the missing profile",
            (previous_calls, before),
            (discovery_profiles.calls, _counts(observer, (budget_ledger,))),
        )


def test_worker_rolls_back_both_levels_on_lease_loss_and_retries(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins, revision = _prepare(engine, discovery_tables)
    jobs = JobRepository(engine)
    job = _enqueue(
        jobs, pins["customers"], [pins["orders"], pins["customer_events"]], revision
    )
    lease = jobs.claim(owner="m25-first", lease_duration=DURATION)
    assert lease is not None
    original = RelationRepository.append_revision
    checked_failure = []

    def lose_lease(
        repository: RelationRepository, hypothesis_id: UUID, **kwargs: Any
    ) -> int:
        if kwargs["revision_input"].verification_level == 1:
            connection = kwargs["connection"]
            evidence.check(
                "L0 really wrote both revisions before L1 attempts publication",
                (2,),
                _counts(connection, (hypothesis_revisions,)),
            )
            with engine.connect() as observer:
                evidence.check(
                    "A second connection cannot see the uncommitted L0 rows",
                    (0,) * len(PUBLICATION_TABLES),
                    _counts(observer, PUBLICATION_TABLES),
                )
            checked_failure.append(True)
            raise LeaseLostError("injected L1 lease loss")
        return original(repository, hypothesis_id, **kwargs)

    _block_io(monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(RelationRepository, "append_revision", lose_lease)

        _run_attempt(jobs, lease, WorkerSettings(), lambda: None, _unexpected_io)

    with engine.connect() as observer:
        rolled_back = _counts(observer, PUBLICATION_TABLES)
    first = _attempt(engine, job)
    evidence.check("Lost lease reached L1 publication once", [True], checked_failure)
    evidence.check(
        "Both stages are rolled back", (0,) * len(PUBLICATION_TABLES), rolled_back
    )
    evidence.check("The first attempt has no result", None, first.result)
    _expire(engine, lease)

    _drain_worker(jobs, monkeypatch)

    first = _attempt(engine, job)
    second = _attempt(engine, job, 2)
    with engine.connect() as observer:
        committed = _counts(observer, PUBLICATION_TABLES)
    evidence.record(
        job_id=str(job.id),
        retry_result=second.result,
        failed_attempt_status=first.status,
        publication_counts=committed,
    )
    evidence.check(
        "The expired attempt has no successful result",
        (False, None),
        (first.status == "succeeded", first.result),
    )
    evidence.check(
        "The same logical job publishes exactly two L0/L1 pairs on retry",
        ("succeeded", 2, (2, 4, 8, 4, 4, 1)),
        (second.status, len(second.result["candidates"]), committed),
    )
    for candidate in second.result["candidates"]:
        l0, l1 = RelationRepository(engine).list_revisions(
            UUID(candidate["hypothesis_id"])
        )
        assert l0.run is not None and l1.run is not None
        evidence.check(
            "Both levels belong to the successful attempt",
            (1, 2, job.id, 2, job.id, 2),
            (
                l0.revision,
                l1.revision,
                l0.run.job_id,
                l0.run.attempt_no,
                l1.run.job_id,
                l1.run.attempt_no,
            ),
        )
