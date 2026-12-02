"""Verify the domain registry and its revision history in PostgreSQL 17."""

import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any, cast
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import Response
from sqlalchemy import inspect
from sqlalchemy.engine import Engine

from discovery.api import create_app
from discovery.db import create_discovery_engine

ROOT = Path(__file__).resolve().parents[2]
PREVIOUS_REVISION = "0006_metadata_profiles"
TABLES = {
    "domain_config_revisions",
    "domains",
    "namespace_domain_mappings",
    "domain_discovery_scope",
}
DOMAINS = "/v1/domains"
CLASSIFY = f"{DOMAINS}/classify"
ADMIN = {"Authorization": "Bearer m22-admin"}
READER = {"Authorization": "Bearer m22-reader"}
EMPTY: dict[str, Any] = {"domains": [], "mappings": [], "scope": []}
TIMEOUT = 8


def _namespace(catalog: str, *parts: str) -> dict[str, Any]:
    return {"catalog_id": catalog, "namespace": list(parts)}


NESTED = _namespace("lake", "business", "sales")
OTHER_SALES = _namespace("lake", "retail")
SAME_NAME = _namespace("partner", "business", "sales")
UNMAPPED = _namespace("lake", "business.sales")
CONFIG: dict[str, Any] = {
    "domains": ["sales", "support"],
    "mappings": [
        NESTED | {"domain_id": "sales"},
        OTHER_SALES | {"domain_id": "sales"},
        SAME_NAME | {"domain_id": "support"},
    ],
    "scope": [NESTED, OTHER_SALES, UNMAPPED],
}


@pytest.fixture
def isolated_engine(monkeypatch: pytest.MonkeyPatch) -> Iterator[Engine]:
    admin_engine = create_discovery_engine()
    schema = f"m22_{uuid4().hex}"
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


@pytest.fixture
def domain_engine(isolated_engine: Engine) -> Engine:
    _migrate("upgrade", "head")
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO catalogs (catalog_id, name) "
            "VALUES ('lake', 'Lake'), ('partner', 'Partner')"
        )
    return isolated_engine


@pytest.fixture
def client(
    domain_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> Iterator[TestClient]:
    monkeypatch.setenv("DISCOVERY_API_ADMIN_TOKEN", "m22-admin")
    monkeypatch.setenv("DISCOVERY_API_READER_TOKEN", "m22-reader")
    with TestClient(create_app(), raise_server_exceptions=False) as api_client:
        yield api_client


def _rows(engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with engine.connect() as connection:
        return [tuple(row) for row in connection.exec_driver_sql(sql)]


def _ordered(body: dict[str, Any]) -> dict[str, Any]:
    return body | {
        "domains": sorted(body["domains"]),
        "mappings": sorted(
            body["mappings"], key=lambda item: (item["catalog_id"], item["namespace"])
        ),
        "scope": sorted(
            body["scope"], key=lambda item: (item["catalog_id"], item["namespace"])
        ),
    }


def _snapshot(response: Response) -> dict[str, Any]:
    assert response.is_success, response.status_code
    return _ordered(response.json())


def _publish(client: TestClient, config: dict[str, Any], revision: int) -> Response:
    return client.put(
        DOMAINS, json=config | {"expected_revision": revision}, headers=ADMIN
    )


def _classify(
    client: TestClient,
    left: dict[str, Any],
    right: dict[str, Any],
    revision: int | None = None,
    headers: dict[str, str] = READER,
) -> Response:
    body = {"left": left, "right": right}
    if revision is not None:
        return client.post(
            CLASSIFY, json=body | {"revision": revision}, headers=headers
        )
    return client.post(CLASSIFY, json=body, headers=headers)


def _classification(
    revision: int,
    left_domain: str | None,
    right_domain: str | None,
    classification: str,
    in_scope: bool,
) -> dict[str, Any]:
    return {
        "revision": revision,
        "left_domain_id": left_domain,
        "right_domain_id": right_domain,
        "classification": classification,
        "in_scope": in_scope,
    }


def test_domain_migration_preserves_catalog_and_asset_on_roundtrip(
    isolated_engine: Engine, evidence: Any
) -> None:
    _migrate("upgrade", PREVIOUS_REVISION)
    table_uuid = uuid4()
    with isolated_engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO catalogs (catalog_id, name) VALUES ('lake', 'Lake')"
        )
        connection.exec_driver_sql(
            "INSERT INTO assets (catalog_id, table_uuid, fqn) "
            "VALUES ('lake', %s, 'business.sales.orders')",
            (table_uuid,),
        )
    asset_query = (
        "SELECT a.catalog_id, a.table_uuid::text, a.fqn, c.name FROM assets a "
        "JOIN catalogs c USING (catalog_id)"
    )
    prior_tables = sorted(inspect(isolated_engine).get_table_names())

    for direction, revision in [
        ("upgrade", "head"),
        ("downgrade", PREVIOUS_REVISION),
        ("upgrade", "head"),
    ]:
        _migrate(direction, revision)
        tables = set(inspect(isolated_engine).get_table_names())
        evidence.check(
            f"{direction} preserves the original catalog and asset",
            [("lake", str(table_uuid), "business.sales.orders", "Lake")],
            _rows(isolated_engine, asset_query),
        )
        if direction == "downgrade":
            evidence.check(
                "Downgrade restores the original tables", prior_tables, sorted(tables)
            )
        else:
            evidence.check(
                "Registry tables installed", sorted(TABLES), sorted(TABLES & tables)
            )
            evidence.check(
                "Original tables retained",
                prior_tables,
                sorted(set(prior_tables) & tables),
            )
            evidence.check(
                "Migration seeds revision zero",
                [(0,)],
                _rows(isolated_engine, "SELECT revision FROM domain_config_revisions"),
            )


def test_publish_domain_snapshot_is_visible_in_api_and_postgresql(
    domain_engine: Engine, client: TestClient, evidence: Any
) -> None:
    app_engine = cast(FastAPI, client.app).state.engine
    evidence.check(
        "API uses the migrated schema",
        _rows(domain_engine, "SELECT current_schema()"),
        _rows(app_engine, "SELECT current_schema()"),
    )
    evidence.check(
        "Initial empty snapshot",
        EMPTY | {"revision": 0},
        _snapshot(client.get(DOMAINS, headers=READER)),
    )

    expected = _ordered(CONFIG | {"revision": 1})
    evidence.check(
        "Published snapshot", expected, _snapshot(_publish(client, CONFIG, 0))
    )
    for role, headers in [("admin", ADMIN), ("reader", READER)]:
        evidence.check(
            f"Current snapshot for {role}",
            expected,
            _snapshot(client.get(DOMAINS, headers=headers)),
        )

    evidence.check(
        "Persisted domain rows",
        [(1, "sales"), (1, "support")],
        _rows(
            domain_engine, "SELECT revision, domain_id FROM domains ORDER BY domain_id"
        ),
    )
    evidence.check(
        "Persisted namespace mappings",
        [
            (1, item["catalog_id"], item["namespace"], item["domain_id"])
            for item in expected["mappings"]
        ],
        _rows(
            domain_engine,
            "SELECT revision, catalog_id, namespace, domain_id "
            "FROM namespace_domain_mappings ORDER BY catalog_id, namespace",
        ),
    )
    evidence.check(
        "Persisted scope entries",
        [(1, item["catalog_id"], item["namespace"]) for item in expected["scope"]],
        _rows(
            domain_engine,
            "SELECT revision, catalog_id, namespace "
            "FROM domain_discovery_scope ORDER BY catalog_id, namespace",
        ),
    )
    paths = client.get("/openapi.json").json()["paths"]
    evidence.check(
        "Registry OpenAPI operations", ["get", "put"], sorted(paths[DOMAINS])
    )
    evidence.check(
        "Classification OpenAPI operation", ["post"], sorted(paths[CLASSIFY])
    )
    evidence.check("API docs are available", 200, client.get("/docs").status_code)


def test_classification_is_symmetric_and_uses_exact_namespace_keys(
    domain_engine: Engine, client: TestClient, evidence: Any
) -> None:
    fixtures = [
        (NESTED, "s3://warehouse/shared/orders/"),
        (SAME_NAME, "s3://warehouse/shared/cases/"),
    ]
    with domain_engine.begin() as connection:
        for key, location in fixtures:
            table_uuid = uuid4()
            catalog = key["catalog_id"]
            fqn = ".".join([*key["namespace"], "events"])
            connection.exec_driver_sql(
                "INSERT INTO assets (catalog_id, table_uuid, fqn) VALUES (%s, %s, %s)",
                (catalog, table_uuid, fqn),
            )
            connection.exec_driver_sql(
                "INSERT INTO file_metrics "
                "(table_identity, table_version, file_path, manifest_path, "
                "partition_spec_id, record_count, file_size_in_bytes, content, column_sizes, "
                "value_counts, null_value_counts, nan_value_counts, lower_bounds, upper_bounds) "
                "VALUES (jsonb_build_object('catalog_id', %s::text, 'table_uuid', %s::text), "
                "'{}', %s, %s, 0, 0, 0, 'data', '{}', '{}', '{}', '{}', '{}', '{}')",
                (
                    catalog,
                    table_uuid,
                    location + "data.parquet",
                    location + "manifest.avro",
                ),
            )

    evidence.record(
        fixture_identities=[key | {"location": location} for key, location in fixtures]
    )
    _snapshot(_publish(client, CONFIG, 0))

    for name, left, right, left_id, right_id, classification, in_scope in [
        (
            "Nested namespace",
            NESTED,
            OTHER_SALES,
            "sales",
            "sales",
            "intra_domain",
            True,
        ),
        (
            "Same name in another catalog",
            NESTED,
            SAME_NAME,
            "sales",
            "support",
            "inter_domain",
            False,
        ),
        ("Dot inside a component", NESTED, UNMAPPED, "sales", None, "unknown", True),
        (
            "Unmapped prefix",
            NESTED,
            _namespace("lake", "business"),
            "sales",
            None,
            "unknown",
            False,
        ),
    ]:
        for a, b, a_id, b_id in [
            (left, right, left_id, right_id),
            (right, left, right_id, left_id),
        ]:
            response = _classify(client, a, b)
            evidence.check(f"{name} status", 200, response.status_code)
            evidence.check(
                name,
                _classification(1, a_id, b_id, classification, in_scope),
                response.json(),
            )


def test_authentication_and_invalid_publications_preserve_current_snapshot(
    client: TestClient, evidence: Any
) -> None:
    for label, headers in [
        ("missing credentials", {}),
        ("invalid credentials", {"Authorization": "Bearer invalid"}),
    ]:
        evidence.check(
            label,
            [401, 401, 401],
            [
                client.get(DOMAINS, headers=headers).status_code,
                client.put(
                    DOMAINS, json=CONFIG | {"expected_revision": 0}, headers=headers
                ).status_code,
                _classify(client, NESTED, OTHER_SALES, headers=headers).status_code,
            ],
        )
    evidence.check(
        "Reader cannot publish",
        403,
        client.put(
            DOMAINS, json=CONFIG | {"expected_revision": 0}, headers=READER
        ).status_code,
    )
    expected = _snapshot(_publish(client, CONFIG, 0))
    unknown_catalog = _namespace("absent", "business")
    valid = CONFIG | {"expected_revision": 1}
    cases = {
        "duplicate domain": {"domains": ["sales", "sales", "support"]},
        "duplicate mapping key": {
            "mappings": CONFIG["mappings"] + [NESTED | {"domain_id": "support"}]
        },
        "duplicate scope key": {"scope": [NESTED, NESTED]},
        "unknown mapping domain": {"mappings": [NESTED | {"domain_id": "absent"}]},
        "unknown mapping catalog": {
            "mappings": [unknown_catalog | {"domain_id": "sales"}]
        },
        "unknown scope catalog": {"scope": [unknown_catalog]},
        "missing namespace parts": {"scope": [_namespace("lake")]},
        "empty catalog": {"scope": [_namespace("", "business")]},
        "blank namespace component": {"scope": [_namespace("lake", "business", "  ")]},
        "non-string namespace component": {
            "scope": [{"catalog_id": "lake", "namespace": [123]}]
        },
        "negative expected revision": {"expected_revision": -1},
        "fractional expected revision": {"expected_revision": 1.5},
    }

    for name, invalid in cases.items():
        evidence.check(
            name,
            422,
            client.put(DOMAINS, json=valid | invalid, headers=ADMIN).status_code,
        )
    evidence.check(
        "Missing expected revision",
        422,
        client.put(DOMAINS, json=CONFIG, headers=ADMIN).status_code,
    )
    evidence.check(
        "Stale expected revision", 409, _publish(client, EMPTY, 0).status_code
    )
    evidence.check(
        "Validation failures preserve the published snapshot",
        expected,
        _snapshot(client.get(DOMAINS, headers=ADMIN)),
    )


def test_publication_keeps_historical_classification_and_supports_rollback(
    client: TestClient, evidence: Any
) -> None:
    changed = CONFIG | {
        "mappings": [
            item | {"domain_id": "support"}
            if item["catalog_id"] == NESTED["catalog_id"]
            and item["namespace"] == NESTED["namespace"]
            else item
            for item in CONFIG["mappings"]
        ],
        "scope": [NESTED],
    }
    _snapshot(_publish(client, CONFIG, 0))

    for config, revision in [(changed, 2), (changed, 3), (CONFIG, 4)]:
        evidence.check(
            f"Publication creates revision {revision}",
            _ordered(config | {"revision": revision}),
            _snapshot(_publish(client, config, revision - 1)),
        )
        expected = (
            _classification(revision, "support", "sales", "inter_domain", False)
            if revision in {2, 3}
            else _classification(revision, "sales", "sales", "intra_domain", True)
        )
        evidence.check(
            f"Current classification after revision {revision}",
            expected,
            _classify(client, NESTED, OTHER_SALES, headers=ADMIN).json(),
        )

    for revision, config in enumerate([EMPTY, CONFIG, changed, changed, CONFIG]):
        evidence.check(
            f"Historical snapshot {revision}",
            _ordered(config | {"revision": revision}),
            _snapshot(
                client.get(DOMAINS, params={"revision": revision}, headers=READER)
            ),
        )
    for revision, left_domain, classification, in_scope in [
        (1, "sales", "intra_domain", True),
        (2, "support", "inter_domain", False),
    ]:
        evidence.check(
            f"Historical classification {revision}",
            _classification(revision, left_domain, "sales", classification, in_scope),
            _classify(client, NESTED, OTHER_SALES, revision).json(),
        )
    evidence.check(
        "Nonexistent revision",
        [404, 404],
        [
            client.get(DOMAINS, params={"revision": 999}, headers=READER).status_code,
            _classify(client, NESTED, OTHER_SALES, 999).status_code,
        ],
    )


def test_concurrent_publications_keep_the_winner_and_failed_write_rolls_back(
    domain_engine: Engine, client: TestClient, evidence: Any
) -> None:
    alternative = {
        "domains": ["partner"],
        "mappings": [SAME_NAME | {"domain_id": "partner"}],
        "scope": [SAME_NAME],
    }
    ready = Barrier(2, timeout=TIMEOUT)

    def publish(config: dict[str, Any]) -> Response:
        with TestClient(
            create_app(), raise_server_exceptions=False
        ) as independent_client:
            ready.wait()
            return _publish(independent_client, config, 0)

    configs = [CONFIG, alternative]
    with ThreadPoolExecutor(max_workers=2) as workers:
        calls = [workers.submit(publish, config) for config in configs]
        replies = [call.result(timeout=TIMEOUT) for call in calls]

    evidence.record(concurrent_statuses=[reply.status_code for reply in replies])
    evidence.check(
        "One success and one conflict",
        [False, True],
        sorted(reply.is_success for reply in replies),
    )
    loser, winner = sorted(replies, key=lambda reply: reply.is_success)
    evidence.check("Concurrent loser sees stale revision", 409, loser.status_code)
    expected = _ordered(configs[replies.index(winner)] | {"revision": 1})
    evidence.check(
        "Winner response contains full snapshot", expected, _snapshot(winner)
    )
    evidence.check(
        "Only the winner becomes current",
        expected,
        _snapshot(client.get(DOMAINS, headers=ADMIN)),
    )

    with domain_engine.begin() as connection:
        connection.exec_driver_sql(
            "ALTER TABLE domain_discovery_scope ADD CONSTRAINT m22_fail_write "
            "CHECK (catalog_id <> 'partner') NOT VALID"
        )
    failed = _publish(client, alternative, 1)

    evidence.record(database_failure_status=failed.status_code)
    evidence.check(
        "PostgreSQL write failure returns a server error", True, failed.is_server_error
    )
    evidence.check(
        "Write failure preserves history and current snapshot",
        [EMPTY | {"revision": 0}, expected, expected],
        [
            _snapshot(client.get(DOMAINS, params={"revision": 0}, headers=ADMIN)),
            _snapshot(client.get(DOMAINS, params={"revision": 1}, headers=ADMIN)),
            _snapshot(client.get(DOMAINS, headers=ADMIN)),
        ],
    )
    evidence.check(
        "Failed revision leaves no database row",
        [(0,), (1,)],
        _rows(
            domain_engine,
            "SELECT revision FROM domain_config_revisions ORDER BY revision",
        ),
    )
