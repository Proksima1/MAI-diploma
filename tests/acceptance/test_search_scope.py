"""Verify domain-scoped shortlists, persisted settings and versioned replays."""

from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from block3_fixtures import publish_domains
from sqlalchemy.engine import Engine
from test_m19 import engine as _engine
from test_m19 import isolated_engine as _isolated_engine
from test_m25 import _attempt, _block_io, _counts, _drain_worker, _pin_json
from test_m26 import (
    CATALOG,
    READER,
    _api,
    _asset,
    _authenticated,
    _job_id,
    _new_pin,
    _next_pin,
    _post,
    _read,
)

from discovery.db import JobRepository
from discovery.db.domains import DomainRegistryRepository
from discovery.db.relations import RelationOperationConflictError, RelationRepository
from discovery.db.schema import hypothesis_revisions, jobs, l0_operations
from discovery.db.table_metadata import TableMetadataRepository
from discovery.domain_registry import NamespaceKey
from discovery.l0 import compute_l0, generate_l0
from discovery.structural_metadata import StructuralField, TablePin

engine = _engine
isolated_engine = _isolated_engine
INTRA = "intra_domain"
INTER = "inter_domain"
SETTINGS = ("search_scope", "top_k", "top_k_inter", "top_k_intra")
INVALID_SETTINGS = [{"search_scope": value} for value in ("both", "", None)] + [
    {key: value}
    for key in ("top_k_inter", "top_k_intra")
    for value in (0, 101, True, 1.5, "2")
]


@pytest.fixture
def scope_tables(
    engine: Engine,
) -> tuple[dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int]:
    domains = {
        "source": "sales",
        "intra1": "sales",
        "intra2": "sales",
        "intra3": "sales",
        "inter1": "inventory",
        "inter2": "logistics",
        "inter3": "inventory",
        "forbidden": "sales",
        "unmapped": "sales",
    }
    pins = {
        name: _new_pin(identity=UUID(int=ordinal))
        for ordinal, name in enumerate(domains, start=1)
    }
    namespaces = {
        name: NamespaceKey(catalog_id=CATALOG, namespace=(name,)) for name in pins
    }
    repository = TableMetadataRepository(engine)
    for name, pin in pins.items():
        repository.register(
            pin,
            namespace=namespaces[name].namespace,
            table_name="records",
            description=None,
            fields=[
                StructuralField(1, "customer_id", "long"),
                StructuralField(2, "employee_code", "string"),
            ],
        )
    revision = publish_domains(
        DomainRegistryRepository(engine),
        namespaces,
        revision=0,
        out_of_scope=frozenset({"forbidden"}),
        unmapped=frozenset({"unmapped"}),
        domain_by_role=domains,
    )
    return pins, namespaces, domains, revision


@pytest.mark.parametrize(
    ("options", "scope", "inter_limit", "intra_limit", "selected"),
    [
        ({}, "all", 2, 2, ("intra1", "intra2", "inter1", "inter2")),
        ({"search_scope": INTRA}, INTRA, 2, 2, ("intra1", "intra2")),
        ({"search_scope": INTER}, INTER, 2, 2, ("inter1", "inter2")),
        (
            {"top_k_inter": 1, "top_k_intra": 3},
            "all",
            1,
            3,
            ("intra1", "intra2", "intra3", "inter1"),
        ),
        ({"top_k": 1, "top_k_inter": 2}, "all", 2, 1, ("intra1", "inter1", "inter2")),
    ],
)
def test_shortlist_limits_each_source_column_and_domain_group(
    engine: Engine,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
    options: dict[str, Any],
    scope: str,
    inter_limit: int,
    intra_limit: int,
    selected: tuple[str, ...],
) -> None:
    pins, namespaces, domains, revision = scope_tables
    publish_domains(DomainRegistryRepository(engine), namespaces, revision=revision)
    allowed = list(reversed(pins.values()))
    arguments: dict[str, Any] = {
        "source": pins["source"],
        "domain_revision": revision,
        "top_k": 2,
    }
    operation = uuid4()

    result: Any = generate_l0(
        engine, operation_id=operation, **(arguments | options), allowed=allowed
    )
    search = compute_l0(
        engine, **(arguments | options), allowed=[*reversed(allowed), pins["inter1"]]
    )

    assert result["config_version"] == "l0-v2"
    assert tuple(result[key] for key in SETTINGS) == (
        scope,
        options.get("top_k", 2),
        inter_limit,
        intra_limit,
    )
    roles = {str(pin.identity.table_uuid): role for role, pin in pins.items()}

    def pair(row: dict[str, Any]) -> tuple[int, str, int, str]:
        return (
            row["source_field_id"],
            roles[row["target_identity"]["table_uuid"]],
            row["target_field_id"],
            row["domain_relation"],
        )

    def relation(role: str) -> str:
        return INTRA if domains[role] == domains["source"] else INTER

    assert [pair(row) for row in result["candidates"]] == [
        (field, role, field, relation(role)) for field in (1, 2) for role in selected
    ]
    assert [pair(match.result()) for match in search.candidates] == [
        pair(row) for row in result["candidates"]
    ]
    truncated = [
        (field, role, field, relation(role))
        for field in (1, 2)
        for role in ("intra1", "intra2", "intra3", "inter1", "inter2", "inter3")
        if scope in ("all", relation(role)) and role not in selected
    ]
    assert [pair(row) for row in result["pair_exclusions"]] == truncated
    assert {row["reason"] for row in result["pair_exclusions"]} == {"top_k"}
    assert {pair(row): row["decision"] for row in result["considered_pairs"]} == {
        **dict.fromkeys(truncated, "top_k"),
        **dict.fromkeys((pair(row) for row in result["candidates"]), "included"),
    }
    exclusions = result["blocking"]["exclusions"]
    assert {
        key: exclusions[key] for key in ("same_table", "unknown_domain", "out_of_scope")
    } == {"same_table": 1, "unknown_domain": 1, "out_of_scope": 1}


def test_target_versions_in_different_domains_share_one_candidate_slot(
    engine: Engine,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
) -> None:
    pins, namespaces, _, revision = scope_tables
    repository = TableMetadataRepository(engine)
    original_pin = pins["intra1"]
    original_metadata = repository.get(original_pin)
    assert original_metadata is not None
    relocated_pin = _next_pin(original_pin, snapshot_id=101)
    repository.register(
        relocated_pin,
        namespace=namespaces["inter1"].namespace,
        table_name=original_metadata.table_name,
        description=original_metadata.description,
        fields=original_metadata.fields,
    )
    allowed = [original_pin, relocated_pin, pins["intra2"], pins["inter1"]]
    arguments: dict[str, Any] = {
        "source": pins["source"],
        "domain_revision": revision,
        "top_k": 1,
        "search_scope": "all",
    }

    forward: Any = generate_l0(
        engine, operation_id=uuid4(), allowed=allowed, **arguments
    )
    backward: Any = generate_l0(
        engine, operation_id=uuid4(), allowed=list(reversed(allowed)), **arguments
    )

    comparison_keys = (
        "hypothesis_id",
        "source_field_id",
        "target_identity",
        "target_version",
        "target_field_id",
        "domain_relation",
    )
    assert [
        tuple(row[key] for key in comparison_keys) for row in forward["candidates"]
    ] == [tuple(row[key] for key in comparison_keys) for row in backward["candidates"]]
    assert len(forward["candidates"]) == 4
    shared_identity = _pin_json(original_pin)["identity"]
    fallback = {INTRA: pins["intra2"], INTER: pins["inter1"]}
    for field in (1, 2):
        matching = [
            row for row in forward["candidates"] if row["source_field_id"] == field
        ]
        assert {row["target_field_id"] for row in matching} == {field}
        assert {row["domain_relation"] for row in matching} == {INTRA, INTER}
        (shared,) = [
            row for row in matching if row["target_identity"] == shared_identity
        ]
        (other,) = [
            row for row in matching if row["target_identity"] != shared_identity
        ]
        assert (
            other["target_identity"]
            == _pin_json(fallback[other["domain_relation"]])["identity"]
        )
        winning_pin = (
            original_pin if shared["domain_relation"] == INTRA else relocated_pin
        )
        assert shared["target_version"] == _pin_json(winning_pin)["version"]
    with engine.connect() as observer:
        assert _counts(observer, (hypothesis_revisions,)) == (8,)


def test_python_rejects_invalid_scope_and_limits(
    engine: Engine,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
) -> None:
    pins, _, _, revision = scope_tables
    arguments: dict[str, Any] = {
        "source": pins["source"],
        "allowed": [],
        "domain_revision": revision,
        "top_k": 2,
    }

    for invalid in [*INVALID_SETTINGS, {"top_k": True}, {"top_k": 0}]:
        with pytest.raises(ValueError):
            compute_l0(engine, **(arguments | invalid))
    accepted = compute_l0(
        engine, **(arguments | {"top_k": 101, "top_k_intra": 1, "top_k_inter": 100})
    )
    assert tuple(accepted.inputs[key] for key in SETTINGS) == ("all", 101, 100, 1)


def test_l0_operation_replays_effective_settings_without_new_revisions(
    engine: Engine,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
) -> None:
    pins, _, _, revision = scope_tables
    operation = uuid4()
    arguments: dict[str, Any] = {
        "source": pins["source"],
        "allowed": [pins["intra1"], pins["inter1"]],
        "domain_revision": revision,
        "top_k": 2,
        "operation_id": operation,
    }
    tracked = (l0_operations, hypothesis_revisions)

    original = generate_l0(engine, **arguments)
    with engine.connect() as observer:
        before = _counts(observer, tracked)
    assert (
        generate_l0(
            engine,
            **(arguments | {"search_scope": "all", "top_k_inter": 2, "top_k_intra": 2}),
        )
        == original
    )
    for changed in (
        {"search_scope": INTER},
        {"top_k": 1},
        {"top_k_inter": 1},
        {"top_k_intra": 1},
    ):
        with pytest.raises(RelationOperationConflictError):
            generate_l0(engine, **(arguments | changed))
    with engine.connect() as observer:
        assert _counts(observer, tracked) == before


def test_http_validates_settings_and_compares_effective_job_replays(
    engine: Engine,
    tmp_path: Path,
    evidence: Any,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
) -> None:
    pins, _, _, _ = scope_tables
    source = _asset(pins["source"])
    with _api(tmp_path) as client:
        for invalid in INVALID_SETTINGS:
            assert _post(client, source, "invalid", **invalid).status_code == 422, (
                invalid
            )
        original = _job_id(evidence, _post(client, source, "default"))
        assert (
            _job_id(
                evidence,
                _post(
                    client,
                    source,
                    "default",
                    search_scope="all",
                    top_k_inter=2,
                    top_k_intra=2,
                ),
            )
            == original
        )
        for changes in (
            {"search_scope": INTRA},
            {"top_k": 1},
            {"top_k_inter": 1},
            {"top_k_intra": 1},
        ):
            _read(evidence, _post(client, source, "default", **changes), 409)
        _read(evidence, _post(client, _asset(pins["intra1"]), "default"), 409)
        bounded = _job_id(
            evidence,
            _post(
                client,
                source,
                "bounded",
                search_scope=INTRA,
                top_k_inter=1,
                top_k_intra=100,
            ),
        )
    store = JobRepository(engine)
    with engine.connect() as observer:
        assert _counts(observer, (jobs, hypothesis_revisions)) == (2, 0)
    for job_id, settings in (
        (original, ("all", 2, 2, 2)),
        (bounded, (INTRA, 2, 1, 100)),
    ):
        job = store.get(job_id)
        assert job is not None
        assert job.payload["config_version"] == "l0-v2"
        assert tuple(job.payload[key] for key in SETTINGS) == settings
        if job_id == bounded:
            allowed: Any = job.payload["allowed"]
            assert {row["identity"]["table_uuid"] for row in allowed} == {
                str(pins[role].identity.table_uuid)
                for role in ("intra1", "intra2", "intra3")
            }


def test_workers_publish_scope_and_historical_evidence_across_versions(
    engine: Engine,
    tmp_path: Path,
    evidence: Any,
    monkeypatch: pytest.MonkeyPatch,
    scope_tables: tuple[
        dict[str, TablePin], dict[str, NamespaceKey], dict[str, str], int
    ],
) -> None:
    pins, namespaces, domains, revision = scope_tables
    source = _asset(pins["source"])
    store = JobRepository(engine)
    base_payload: dict[str, Any] = {
        "source": _pin_json(pins["source"]),
        "allowed": [_pin_json(pins[role]) for role in ("intra1", "inter1")],
        "domain_revision": revision,
        "top_k": 2,
    }
    api_key = "historical"
    legacy_job = store.enqueue(
        job_type="generate_l1",
        idempotency_key="discovery-api:v1:admin:"
        + sha256(api_key.encode()).hexdigest(),
        payload={**base_payload, "config_version": "l0-v1"},
    )
    l0_job = store.enqueue(
        job_type="generate_l0",
        idempotency_key=uuid4().hex,
        payload={
            **base_payload,
            "config_version": "l0-v2",
            "search_scope": INTRA,
            "top_k_intra": 1,
        },
    )
    reader = _authenticated(READER)
    with _api(
        tmp_path,
        reader_domains=["sales", "inventory"],
        reader_tables=[source, _asset(pins["intra1"]), _asset(pins["inter1"])],
    ) as client:
        assert (
            _job_id(evidence, _post(client, source, api_key, top_k=2)) == legacy_job.id
        )
        _read(evidence, _post(client, source, api_key, search_scope="all"), 409)
        _read(evidence, _post(client, source, api_key, top_k_inter=2), 409)
        api_job_id = _job_id(
            evidence, _post(client, source, "current", token=READER, top_k_intra=1)
        )
        api_job = store.get(api_job_id)
        assert api_job is not None
        _block_io(monkeypatch)
        _drain_worker(store, monkeypatch)

        legacy, direct, current = [
            _attempt(engine, job) for job in (legacy_job, l0_job, api_job)
        ]
        assert [attempt.status for attempt in (legacy, direct, current)] == [
            "succeeded"
        ] * 3
        assert legacy.result["config_version"] == "l0-v1"
        assert set(legacy.result).isdisjoint(
            {"search_scope", "top_k_inter", "top_k_intra"}
        )
        assert legacy.result["blocking"]["exclusions"]["same_domain"] == 1
        assert [row["target_identity"] for row in legacy.result["candidates"]] == [
            _pin_json(pins["inter1"])["identity"]
        ] * 2
        assert [row["domain_relation"] for row in direct.result["candidates"]] == [
            INTRA
        ] * 2
        assert [row["target_identity"] for row in direct.result["candidates"]] == [
            _pin_json(pins["intra1"])["identity"]
        ] * 2
        assert tuple(direct.result[key] for key in SETTINGS) == (INTRA, 2, 2, 1)
        assert tuple(current.result[key] for key in SETTINGS) == ("all", 2, 2, 1)
        assert {
            (
                row["target_identity"]["table_uuid"],
                row["source_field_id"],
                row["domain_relation"],
            )
            for row in current.result["candidates"]
        } == {
            (str(pins[role].identity.table_uuid), field, relation)
            for role, relation in (("intra1", INTRA), ("inter1", INTER))
            for field in (1, 2)
        }
        current_pairs = {
            row["hypothesis_id"]: row for row in current.result["candidates"]
        }
        for legacy_candidate in legacy.result["candidates"]:
            same_pair = current_pairs[legacy_candidate["hypothesis_id"]]
            for key in ("score", "features", "contributions"):
                assert same_pair[key] == legacy_candidate[key]

        publish_domains(
            DomainRegistryRepository(engine),
            namespaces,
            revision=revision,
            domain_by_role={**domains, "inter1": "sales"},
        )
        repository = RelationRepository(engine)
        for candidate in current.result["candidates"]:
            hypothesis = UUID(candidate["hypothesis_id"])
            history = _read(
                evidence,
                client.get(f"/v1/relations/{hypothesis}/evidence", headers=reader),
            )["items"]
            records = repository.list_evidence(hypothesis)
            revisions = repository.list_revisions(hypothesis)
            for public, record, stored in zip(history, records, revisions, strict=True):
                assert public["scope"] == "metadata"
                assert stored.run is not None
                if public["config_version"] == "l0-v1":
                    assert all(
                        public.get(key) is None
                        for key in (
                            "search_scope",
                            "top_k",
                            "top_k_inter",
                            "top_k_intra",
                            "domain_relation",
                        )
                    )
                    continue
                assert public["config_version"] == "l0-v2"
                assert public["domain_config_revision"] == revision
                assert (
                    public["domain_relation"]
                    == record.payload["domain_relation"]
                    == candidate["domain_relation"]
                )
                expected_settings = (
                    INTRA if stored.run.job_id == l0_job.id else "all",
                    2,
                    2,
                    1,
                )
                assert (
                    tuple(stored.run.parameters[key] for key in SETTINGS)
                    == expected_settings
                )
                assert tuple(public[key] for key in SETTINGS) == expected_settings
        with engine.connect() as observer:
            assert _counts(observer, (jobs, l0_operations)) == (3, 3)
