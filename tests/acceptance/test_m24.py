"""Verify structural candidate blocking, pinned inputs and L0 publication."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from importlib import import_module
from typing import Any
from uuid import UUID, uuid4

import pytest
from block3_fixtures import DiscoveryTables, publish_domains
from block3_fixtures import discovery_profiles as _discovery_profiles
from block3_fixtures import discovery_tables as _discovery_tables
from sqlalchemy import func, select
from sqlalchemy.engine import Engine
from test_m19 import engine as _engine
from test_m19 import isolated_engine as _isolated_engine
from test_m21 import ProfilingRun
from test_m21 import run as _run

from discovery.contracts import TableIdentity, TableVersion
from discovery.db import JobRepository
from discovery.db.domains import DomainRegistryRepository
from discovery.db.relations import RelationEndpoint, RelationRepository
from discovery.db.schema import (
    assets,
    budget_ledger,
    catalogs,
    hypotheses,
    hypothesis_revisions,
    job_attempts,
)
from discovery.domain_registry import NamespaceKey

discovery_tables = _discovery_tables
discovery_profiles = _discovery_profiles
engine = _engine
isolated_engine = _isolated_engine
run = _run
CONFIG_VERSION = "l0-v1"


def _l0() -> Any:
    return import_module("discovery.l0")


def _prepare(
    engine: Engine, fixtures: DiscoveryTables, evidence: Any
) -> dict[str, Any]:
    l0 = _l0()
    prepared = l0.prepare_tables(
        engine, fixtures.adapter, list(fixtures.identifiers.values())
    )
    expected = [
        l0.TablePin(pin.identity, pin.version) for pin in fixtures.pins.values()
    ]
    evidence.check(
        "Preparation registers exactly the M08 pins", set(expected), set(prepared)
    )
    return {
        role: l0.TablePin(pin.identity, pin.version)
        for role, pin in fixtures.pins.items()
    }


def _input(
    source: Any, allowed: list[Any], revision: int, *, top_k: int = 2
) -> dict[str, Any]:
    return {
        "source": source,
        "allowed": allowed,
        "domain_revision": revision,
        "top_k": top_k,
        "config_version": CONFIG_VERSION,
    }


def _json_pin(pin: Any) -> dict[str, Any]:
    return {
        "identity": pin.identity.model_dump(mode="json"),
        "version": pin.version.model_dump(mode="json"),
    }


def _count(engine: Engine, table: Any) -> int:
    with engine.connect() as connection:
        return int(
            connection.execute(select(func.count()).select_from(table)).scalar_one()
        )


def _check_revision(
    repository: RelationRepository,
    candidate: dict[str, Any],
    pin_by_uuid: dict[UUID, Any],
    revision: int,
    evidence: Any,
    *,
    profiled: bool,
) -> tuple[frozenset[RelationEndpoint], Any]:
    hypothesis_id = UUID(candidate["hypothesis_id"])
    hypothesis = repository.get_hypothesis(hypothesis_id)
    assert hypothesis is not None
    current = hypothesis.current
    assert current is not None and current.run is not None
    evidence.check(
        "Published structural hypothesis has no numeric score",
        ("join_candidate", 0, "proposed", None, revision),
        (
            hypothesis.relation_type,
            current.verification_level,
            current.verification_state,
            current.score,
            current.domain_config_revision,
        ),
    )
    endpoints = (hypothesis.left, hypothesis.right)
    keys = [
        (end.table_identity.catalog_id, end.table_identity.table_uuid, end.field_id)
        for end in endpoints
    ]
    evidence.check("Canonical endpoint order", sorted(keys), keys)
    for endpoint, dependency in zip(
        endpoints, (current.left_dependency, current.right_dependency), strict=True
    ):
        expected = pin_by_uuid[endpoint.table_identity.table_uuid]
        evidence.check(
            "Exact M08/M21 version and stable field ID",
            (expected.version, endpoint.field_id if profiled else None),
            (dependency.table_version, dependency.profile_field_id),
        )
    stored = repository.list_evidence(hypothesis_id)
    observation: dict[str, Any] = {
        f"hypothesis_{hypothesis_id}": {
            "endpoints": [
                {
                    "identity": end.table_identity.model_dump(mode="json"),
                    "field_id": end.field_id,
                }
                for end in endpoints
            ],
            "run": {
                "method": current.run.method,
                "parameters": current.run.parameters,
                "measurements": current.run.measurements,
                "limitations": current.run.limitations,
                "actual_cost": current.run.actual_cost,
            },
            "evidence": [item.payload for item in stored],
            "algorithm_version": current.model_version,
            "feature_schema_version": current.feature_schema_version,
        }
    }
    evidence.record(**observation)
    evidence.check(
        "Versions, L0 limitations and immutable evidence are present",
        (True, True, True, True),
        tuple(
            bool(item)
            for item in (
                current.model_version,
                current.feature_schema_version,
                current.run.limitations,
                stored,
            )
        ),
    )
    payload = stored[0].payload
    evidence.check(
        "Blocking and structural inclusion explain the candidate",
        (True, True, True),
        tuple(
            bool(payload.get(name))
            for name in ("block_signature", "features", "reasons")
        ),
    )
    return frozenset(endpoints), current


def _evaluate(
    fixtures: DiscoveryTables, found: set[frozenset[RelationEndpoint]], evidence: Any
) -> None:
    truth = json.loads(
        (fixtures.manifest_path.parent / "ground_truth.json").read_bytes()
    )

    def label_endpoint(entry: dict[str, str]) -> RelationEndpoint:
        role = entry["table"]
        return RelationEndpoint(
            fixtures.pins[role].identity, fixtures.field_id(role, entry["column"])
        )

    def pair_names(rows: list[dict[str, Any]]) -> list[list[str]]:
        return sorted(
            [
                f"{entry[side]['table']}.{entry[side]['column']}"
                for side in ("source", "target")
            ]
            for entry in rows
        )

    positives = [entry for entry in truth["relations"] if entry["expected"]]
    hits = [
        entry
        for entry in truth["relations"]
        if frozenset(label_endpoint(entry[side]) for side in ("source", "target"))
        in found
    ]
    positive_hits = [entry for entry in hits if entry["expected"]]
    recall = len(positive_hits) / len(positives)
    evidence.record(
        recall={
            "positive_count": len(positives),
            "found": pair_names(positive_hits),
            "missed": pair_names([entry for entry in positives if entry not in hits]),
            "negative_hits": pair_names(
                [entry for entry in hits if not entry["expected"]]
            ),
            "recall": recall,
        }
    )
    evidence.check(
        "Independent fixture recall",
        (1, 1, 1.0),
        (len(positive_hits), len(positives), recall),
    )


def test_live_l0_repeats_profiles_and_recalls_fixture_relation(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    discovery_profiles: ProfilingRun,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins = _prepare(engine, discovery_tables, evidence)
    revision = publish_domains(
        DomainRegistryRepository(engine), discovery_tables.namespaces, revision=0
    )
    repository = RelationRepository(engine)
    allowed = list(pins.values())
    pin_by_uuid = {pin.identity.table_uuid: pin for pin in allowed}
    before = _count(engine, budget_ledger)
    before_calls = list(discovery_profiles.calls)

    def unexpected_io(*_args: Any, **_kwargs: Any) -> None:
        pytest.fail("L0 must use the pinned PostgreSQL metadata and profiles only")

    monkeypatch.setattr(
        "discovery.iceberg.IcebergMetadataAdapter.load_table", unexpected_io
    )
    monkeypatch.setattr("discovery.direct_read.AccountedS3Reader.get", unexpected_io)
    monkeypatch.setattr("discovery.direct_read.AccountedS3Reader.head", unexpected_io)
    monkeypatch.setattr("pyiceberg.table.Table.scan", unexpected_io)
    monkeypatch.setattr("trino.dbapi.Cursor.execute", unexpected_io)
    found: set[frozenset[RelationEndpoint]] = set()
    operation_ids: set[UUID] = set()
    for role in ("orders", "customer_events"):
        payload = _input(pins[role], allowed, revision)
        operation_id = uuid4()

        result = _l0().generate_l0(engine, operation_id=operation_id, **payload)
        initial_revision_count = _count(engine, hypothesis_revisions)
        repeat = _l0().generate_l0(
            engine,
            operation_id=operation_id,
            **(payload | {"allowed": list(reversed(allowed))}),
        )

        evidence.record(
            **{
                f"run_{role}": {
                    "source": _json_pin(pins[role]),
                    "allowed": [_json_pin(pin) for pin in allowed],
                    "domain_revision": revision,
                    "top_k": 2,
                    "result": result,
                    "repeat": repeat,
                }
            }
        )
        evidence.check(
            f"Repeat with reordered input is deterministic for {role}", result, repeat
        )
        evidence.check(
            "Replay does not append another M23 revision",
            initial_revision_count,
            _count(engine, hypothesis_revisions),
        )
        evidence.check(
            f"Only two customer_id pairs survive blocking for {role}",
            2,
            result["blocking"]["comparisons"],
        )
        evidence.check(
            f"Two structurally plausible candidates for {role}",
            2,
            len(result["candidates"]),
        )
        for candidate in result["candidates"]:
            pair, current = _check_revision(
                repository, candidate, pin_by_uuid, revision, evidence, profiled=True
            )
            evidence.check(
                "Canonical pair retains the ID of its initial publication",
                True,
                current.operation_id in operation_ids | {operation_id},
            )
            found.add(pair)
        operation_ids.add(operation_id)

    evidence.record(
        l0_ledger_before=before, l0_ledger_after=_count(engine, budget_ledger)
    )
    evidence.check(
        "L0 generates no ledger charges", before, _count(engine, budget_ledger)
    )
    evidence.check(
        "No further S3 calls reached the M21 transport",
        before_calls,
        discovery_profiles.calls,
    )
    _evaluate(discovery_tables, found, evidence)


def _metadata_repository(engine: Engine) -> Any:
    return import_module("discovery.db.table_metadata").TableMetadataRepository(engine)


def _pin(catalog_id: str, *, table_uuid: int, schema_id: int = 0) -> Any:
    return _l0().TablePin(
        TableIdentity(catalog_id=catalog_id, table_uuid=UUID(int=table_uuid)),
        TableVersion(
            metadata_location=f"s3://warehouse/{table_uuid}/v{schema_id}.metadata.json",
            schema_id=schema_id,
            partition_spec_id=0,
            ref="main",
            snapshot_id=None,
        ),
    )


def _register(
    repository: Any, pin: Any, namespace: tuple[str, ...], fields: list[Any]
) -> None:
    repository.register(
        pin,
        namespace=namespace,
        table_name="table",
        description="Catalog description",
        fields=fields,
    )


def test_registered_metadata_is_atomic_under_failure_and_retry(
    engine: Engine,
    evidence: Any,
) -> None:
    from sqlalchemy import event

    repository = _metadata_repository(engine)
    old = _pin("nested", table_uuid=101)
    new = _pin("nested", table_uuid=101, schema_id=1)
    first_schema = [
        _l0().StructuralField(7, "customer_id", "int", "Legacy customer ID")
    ]
    next_schema = [_l0().StructuralField(7, "client_id", "long", "New customer ID")]
    ns = ("business.region", "sales")

    def fail_insert(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        insert = statement.lstrip().lower()
        if insert.startswith("insert into ") and not insert.startswith(
            ("insert into catalogs ", "insert into assets ")
        ):
            raise RuntimeError("forced metadata insert failure")

    event.listen(engine, "before_cursor_execute", fail_insert)
    try:
        with pytest.raises(RuntimeError, match="forced metadata insert failure"):
            _register(repository, old, ns, first_schema)
    finally:
        event.remove(engine, "before_cursor_execute", fail_insert)
    evidence.check(
        "Failed metadata insert leaves no catalog or asset",
        (0, 0),
        (_count(engine, catalogs), _count(engine, assets)),
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(_register, repository, old, ns, first_schema) for _ in range(2)
        ]
        for future in futures:
            future.result(timeout=10)
    _register(repository, old, ns, first_schema)
    with pytest.raises((ValueError, RuntimeError)):
        _register(repository, old, ns, next_schema)
    _register(repository, new, ns, next_schema)

    evidence.record(old_pin=_json_pin(old), new_pin=_json_pin(new))
    evidence.check(
        "One asset and catalog after retries and schema update",
        (1, 1),
        (_count(engine, catalogs), _count(engine, assets)),
    )
    for pin, fields in ((old, first_schema), (new, next_schema)):
        metadata = repository.get(pin)
        evidence.check(
            "Historical metadata retains exact namespace, description and schema",
            (ns, "table", "Catalog description", fields),
            (
                tuple(metadata.namespace),
                metadata.table_name,
                metadata.description,
                list(metadata.fields),
            ),
        )


def test_l0_blocks_uninformative_pairs_and_limits_each_source_field(
    engine: Engine,
    evidence: Any,
) -> None:
    l0 = _l0()
    repository = _metadata_repository(engine)
    source, first, second, forbidden, unmapped, same_domain = [
        _pin("nested", table_uuid=index) for index in range(1, 7)
    ]
    tables = {
        "source": source,
        "first": first,
        "second": second,
        "forbidden": forbidden,
        "unmapped": unmapped,
        "same": same_domain,
    }
    namespaces = {
        role: NamespaceKey(catalog_id="nested", namespace=("business", role))
        for role in tables
    }
    field = l0.StructuralField
    target_fields = [
        field(1, "clientId", "long"),
        field(2, "employee_code", "string"),
        field(3, "customer_id", "boolean"),
        field(4, "customer_id_label", "string"),
        *[field(i, f"z{i}_id", "long") for i in range(10, 110)],
    ]
    source_fields = [
        field(1, "CustomerID", "int"),
        field(2, "employee_code", "string"),
        field(3, "flag", "boolean"),
        *[field(i, f"q{i}_id", "long") for i in range(10, 110)],
    ]
    for role, pin in tables.items():
        fields = source_fields if role == "source" else target_fields
        _register(repository, pin, namespaces[role].namespace, fields)
    domains = DomainRegistryRepository(engine)
    revision = publish_domains(
        domains,
        namespaces,
        revision=0,
        out_of_scope=frozenset({"forbidden"}),
        unmapped=frozenset({"unmapped"}),
        domain_by_role={role: "source" if role == "same" else role for role in tables},
    )
    newer_revision = publish_domains(domains, namespaces, revision=revision)
    payload = _input(
        source,
        [second, unmapped, first, source, same_domain, forbidden],
        revision,
        top_k=1,
    )

    result = l0.generate_l0(engine, operation_id=uuid4(), **payload)

    evidence.record(
        domain_revision=revision,
        latest_domain_revision=newer_revision,
        top_k=1,
        result=result,
    )
    evidence.check(
        "Only pairs inside the informative blocks are compared",
        4,
        result["blocking"]["comparisons"],
    )
    evidence.check(
        "Top-K selects one target per source field and breaks ties by canonical target",
        [
            (1, 1, first.identity.model_dump(mode="json")),
            (2, 2, first.identity.model_dump(mode="json")),
        ],
        [
            (row["source_field_id"], row["target_field_id"], row["target_identity"])
            for row in result["candidates"]
        ],
    )
    reasons = result["blocking"]["exclusions"]
    evidence.check(
        "Aggregated reasons explain the filtered search space",
        True,
        all(
            reasons.get(reason, 0) > 0
            for reason in (
                "out_of_scope",
                "unknown_domain",
                "same_domain",
                "same_table",
                "boolean",
                "incompatible_type",
                "no_shared_key",
            )
        ),
    )
    evidence.check(
        "Each evaluated but truncated pair has its top-K reason",
        ["top_k", "top_k"],
        [row["reason"] for row in result["pair_exclusions"]],
    )
    for candidate in result["candidates"]:
        _, current = _check_revision(
            RelationRepository(engine),
            candidate,
            {pin.identity.table_uuid: pin for pin in (source, first)},
            revision,
            evidence,
            profiled=False,
        )
        features = (
            RelationRepository(engine)
            .list_evidence(current.hypothesis_id)[0]
            .payload["features"]
        )
        assert isinstance(features, dict)
        evidence.check(
            "No pinned profiles yields unknown cardinality on both sides",
            ("unknown", "unknown"),
            (features.get("source_cardinality"), features.get("target_cardinality")),
        )

    with pytest.raises((LookupError, ValueError)):
        l0.generate_l0(
            engine, operation_id=uuid4(), **(payload | {"source": forbidden})
        )
    with pytest.raises(LookupError):
        l0.generate_l0(
            engine,
            operation_id=uuid4(),
            **(payload | {"source": _pin("nested", table_uuid=1, schema_id=99)}),
        )
    with pytest.raises(LookupError):
        l0.generate_l0(
            engine, operation_id=uuid4(), **(payload | {"domain_revision": 999})
        )
    with pytest.raises(ValueError):
        l0.generate_l0(engine, operation_id=uuid4(), **(payload | {"top_k": 0}))


def test_worker_l0_publishes_all_or_none_with_its_current_lease(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_m21 import _expire

    from discovery.db.jobs import LeaseLostError

    l0 = _l0()
    pins = _prepare(engine, discovery_tables, evidence)
    revision = publish_domains(
        DomainRegistryRepository(engine), discovery_tables.namespaces, revision=0
    )
    repository = JobRepository(engine)
    job = repository.enqueue(
        job_type="generate_l0",
        idempotency_key=uuid4().hex,
        payload={
            "source": _json_pin(pins["orders"]),
            "allowed": [_json_pin(pin) for pin in pins.values()],
            "domain_revision": revision,
            "top_k": 2,
            "config_version": CONFIG_VERSION,
        },
    )
    lease = repository.claim(owner="m24", lease_duration=timedelta(minutes=1))
    assert lease is not None
    original = RelationRepository.append_revision
    attempts = 0

    def append_revision(self: RelationRepository, *args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            raise RuntimeError("forced second candidate failure")
        return original(self, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(RelationRepository, "append_revision", append_revision)
        with pytest.raises(RuntimeError, match="forced second candidate failure"):
            l0.handle_l0(engine, lease)
    evidence.check(
        "Failure after publishing the first candidate rolls back all hypotheses",
        0,
        _count(engine, hypotheses),
    )

    _expire(engine, lease)
    with pytest.raises(LeaseLostError):
        l0.handle_l0(engine, lease)
    evidence.check(
        "Expired lease cannot publish any hypothesis", 0, _count(engine, hypotheses)
    )
    retried = repository.claim(owner="m24-retry", lease_duration=timedelta(minutes=1))
    assert retried is not None

    l0.handle_l0(engine, retried)

    with engine.connect() as connection:
        attempt = connection.execute(
            select(job_attempts.c.status, job_attempts.c.result).where(
                job_attempts.c.job_id == job.id,
                job_attempts.c.attempt_no == retried.attempt_no,
            )
        ).one()
    evidence.check(
        "The active lease completes with both hypotheses",
        ("succeeded", 2, 2),
        (attempt.status, len(attempt.result["candidates"]), _count(engine, hypotheses)),
    )
    evidence.record(
        worker_result=attempt.result,
        job_id=str(job.id),
        lease_attempt=retried.attempt_no,
    )
    for candidate in attempt.result["candidates"]:
        stored = RelationRepository(engine).get_hypothesis(
            UUID(candidate["hypothesis_id"])
        )
        assert stored is not None and stored.current is not None
        evidence.check(
            "Job ID identifies the stable publication operation",
            job.id,
            stored.current.operation_id,
        )


def test_l0_tokenization_separates_camel_case_and_normalizes_terms(
    evidence: Any,
) -> None:
    tokenize = _l0().tokenize

    tokens = [list(tokenize(name)) for name in ("Client-ID", "CustomerID", "client_id")]

    evidence.check(
        "Camel case, separators and known synonyms produce the same terms",
        [["customer", "id"]] * 3,
        tokens,
    )


def test_l0_type_compatibility_is_conservative(evidence: Any) -> None:
    compatible = _l0().compatible_types
    cases = [
        ("int", "long", True),
        ("float", "double", True),
        ("string", "string", True),
        ("int", "double", False),
        ("boolean", "boolean", False),
        ("list<long>", "list<long>", False),
        ("decimal(10, 2)", "decimal(10, 2)", True),
        ("decimal(10, 2)", "decimal(10, 4)", False),
    ]

    results = [
        (compatible(left, right), compatible(right, left)) for left, right, _ in cases
    ]

    evidence.check(
        "Type compatibility is symmetric within explicit scalar families",
        [(expected, expected) for _, _, expected in cases],
        results,
    )


def test_m08_schema_change_preserves_metadata_and_does_not_inherit_profile(
    engine: Engine,
    discovery_tables: DiscoveryTables,
    discovery_profiles: ProfilingRun,
    evidence: Any,
) -> None:
    l0 = _l0()
    pins = _prepare(engine, discovery_tables, evidence)
    tables = _metadata_repository(engine)
    old = pins["orders"]
    writer = discovery_tables.tables["orders"]
    with writer.transaction() as transaction:
        transaction.set_properties(comment="Sales orders with customer references")
        with transaction.update_schema() as schema:
            schema.update_column("customer_id", doc="Identifier of the customer")

    (new,) = l0.prepare_tables(
        engine, discovery_tables.adapter, [discovery_tables.identifiers["orders"]]
    )
    revision = publish_domains(
        DomainRegistryRepository(engine), discovery_tables.namespaces, revision=0
    )
    result = l0.generate_l0(
        engine,
        operation_id=uuid4(),
        **_input(new, [pins["customers"]], revision),
    )

    evidence.record(
        original_pin=_json_pin(old), updated_pin=_json_pin(new), result=result
    )
    evidence.check(
        "Metadata-only update changes location and schema while retaining the snapshot",
        (True, True, True),
        (
            new.version.metadata_location != old.version.metadata_location,
            new.version.schema_id != old.version.schema_id,
            new.version.snapshot_id == old.version.snapshot_id,
        ),
    )
    old_metadata, new_metadata = tables.get(old), tables.get(new)
    old_field = next(
        field for field in old_metadata.fields if field.name == "customer_id"
    )
    new_field = next(
        field for field in new_metadata.fields if field.name == "customer_id"
    )
    evidence.check(
        "The historical registration preserves both table and field documentation",
        (
            None,
            None,
            "Sales orders with customer references",
            "Identifier of the customer",
            old_field.field_id,
        ),
        (
            old_metadata.description,
            old_field.doc,
            new_metadata.description,
            new_field.doc,
            new_field.field_id,
        ),
    )
    (candidate,) = result["candidates"]
    stored = RelationRepository(engine).get_hypothesis(UUID(candidate["hypothesis_id"]))
    assert stored is not None and stored.current is not None
    dependencies = {
        stored.left.table_identity: stored.current.left_dependency,
        stored.right.table_identity: stored.current.right_dependency,
    }
    evidence.check(
        "Unprofiled new pin does not reuse an old profile for the same field",
        (new.version, None),
        (
            dependencies[new.identity].table_version,
            dependencies[new.identity].profile_field_id,
        ),
    )
    evidence.check(
        "The target retains its exact M21 field profile",
        discovery_tables.field_id("customers", "customer_id"),
        dependencies[pins["customers"].identity].profile_field_id,
    )
