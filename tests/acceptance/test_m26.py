"""Acceptance checks for asynchronous discovery, visibility and historical pins."""

import json
import os
import re
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from block3_fixtures import DiscoveryTables, publish_domains
from block3_fixtures import discovery_profiles as _discovery_profiles
from block3_fixtures import discovery_tables as _discovery_tables
from sqlalchemy import select, text
from sqlalchemy.engine import Engine
from test_m15 import ROOT, _wait_for_status
from test_m19 import _migrate
from test_m19 import engine as _engine
from test_m19 import isolated_engine as _isolated_engine
from test_m21 import ProfilingRun
from test_m21 import run as _run
from test_m25 import _enqueue, _prepare

from discovery.contracts import TableIdentity, TableVersion
from discovery.db import JobRepository
from discovery.db.domains import DomainRegistryRepository
from discovery.db.relations import RelationRepository
from discovery.db.repository import AssetRepository
from discovery.db.schema import budget_ledger, job_attempts, jobs, table_metadata
from discovery.db.table_metadata import TableMetadataRepository
from discovery.domain_registry import NamespaceKey
from discovery.l0 import prepare_tables
from discovery.structural_metadata import StructuralField, TablePin

discovery_tables = _discovery_tables
discovery_profiles = _discovery_profiles
engine = _engine
isolated_engine = _isolated_engine
run = _run
RUNS = "/v1/discovery-runs"
ASSETS = "/v1/assets"
ADMIN = f"m26-admin-{uuid4().hex}"
READER = f"m26-reader-{uuid4().hex}"
BROWSER_ASSETS = ("swagger-ui-bundle.js", "swagger-ui.css")
CATALOG = "test:catalog"
FIELD = StructuralField(1, "customer_id", "long")


def _authenticated(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@contextmanager
def _process(
    args: list[str], journal: Path, *, env: dict[str, str], fd: int | None = None
) -> Iterator[subprocess.Popen[bytes]]:
    with journal.open("wb") as stream:
        process = subprocess.Popen(
            [sys.executable, "-m", *args],
            cwd=ROOT,
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            pass_fds=(fd,) if fd is not None else (),
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


@contextmanager
def _api(
    tmp_path: Path,
    *,
    reader_domains: list[str] | None = None,
    reader_tables: list[str] | None = None,
) -> Iterator[httpx.Client]:
    env = {
        **os.environ,
        "DISCOVERY_API_ADMIN_TOKEN": ADMIN,
        "DISCOVERY_API_READER_TOKEN": READER,
    }
    for key, values in (
        ("DISCOVERY_API_READER_DOMAINS", reader_domains),
        ("DISCOVERY_API_READER_TABLES", reader_tables),
    ):
        env.pop(key, None)
        if values is not None:
            env[key] = json.dumps(values)
    journal = tmp_path / "uvicorn.log"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        fd = listener.fileno()
        args = ["uvicorn", "discovery.api:create_app", "--factory", "--fd", str(fd)]
        with (
            _process(args, journal, env=env, fd=fd) as process,
            httpx.Client(
                base_url=f"http://127.0.0.1:{listener.getsockname()[1]}",
                timeout=4,
                trust_env=False,
            ) as client,
        ):
            _wait_for_status(client, process, "/health/live", 200, journal, timeout=8)
            yield client


def _asset(pin: TablePin) -> str:
    return f"{pin.identity.catalog_id}:{pin.identity.table_uuid}"


def _version(version: TableVersion) -> dict[str, Any]:
    return version.model_dump(exclude={"metadata_location"}, mode="json")


def _read(evidence: Any, response: httpx.Response, status: int = 200) -> Any:
    label = f"{response.request.method} {response.request.url.path}"
    return _json(evidence, label, status, response.status_code, response.text)


def _json(evidence: Any, label: str, expected: int, actual: int, raw: str) -> Any:
    evidence.check(label, expected, actual)
    evidence.check(
        f"{label} keeps private values out of the response",
        True,
        not any(
            marker in raw
            for marker in (
                ADMIN,
                READER,
                "metadata_location",
                "s3://",
                "s3a://",
                "lower_bounds",
                "upper_bounds",
                "source_null_fraction",
                "target_null_fraction",
                "source_identity",
                "target_identity",
                '"payload"',
                '"result"',
            )
        ),
    )
    body = json.loads(raw)
    responses = evidence.observations.get("http_json", [])
    evidence.record(
        http_json=[*responses, {"request": label, "status": actual, "body": body}]
    )
    return body


def _post(
    client: httpx.Client,
    asset_id: str,
    key: str,
    *,
    token: str = ADMIN,
    **body: Any,
) -> httpx.Response:
    return client.post(
        RUNS,
        headers={**_authenticated(token), "Idempotency-Key": key},
        json={"asset_id": asset_id, **body},
    )


def _job_id(evidence: Any, response: httpx.Response) -> UUID:
    body = _read(evidence, response, 202)
    evidence.check("Run response fields", ["job_id"], sorted(body))
    job_id = UUID(body["job_id"])
    evidence.check(
        "Run Location header", f"/v1/jobs/{job_id}", response.headers.get("Location")
    )
    return job_id


def _swagger_enqueue(
    client: httpx.Client, asset_id: str, artifacts: Path, evidence: Any
) -> UUID:
    from playwright.sync_api import sync_playwright  # type: ignore[import-not-found]

    assets = artifacts / "M26"
    assets.mkdir(parents=True, exist_ok=True)
    screenshot = assets / "swagger-202.png"
    docs = client.get("/docs")
    evidence.check("Swagger document available", 200, docs.status_code)
    for artifact in BROWSER_ASSETS:
        match = re.search(
            rf"""(?:src|href)=["']([^"']*/{re.escape(artifact)})["']""", docs.text
        )
        evidence.check(
            f"Swagger serves local {artifact}",
            True,
            bool(match and match[1].startswith("/")),
        )
        assert match is not None
        evidence.check(
            f"Swagger loads {artifact}", 200, client.get(match[1]).status_code
        )

    with sync_playwright() as driver, driver.chromium.launch() as browser:
        page = browser.new_page(viewport={"width": 1440, "height": 1050})
        page.set_default_timeout(5000)
        page.goto(str(client.base_url.join("/docs")), wait_until="domcontentloaded")
        page.get_by_role("button", name="Authorize", exact=True).first.click()
        dialog = page.locator(".dialog-ux")
        dialog.locator("input").fill(ADMIN)
        dialog.locator(".auth-btn-wrapper button.authorize").click()
        dialog.get_by_role("button", name="Close", exact=True).click()
        operation = page.locator(".opblock-post").filter(has_text=RUNS)
        operation.locator(".opblock-summary-control").click()
        operation.get_by_role("button", name="Try it out").click()
        operation.locator('tr[data-param-name="Idempotency-Key" i] input').fill(
            "d2-swagger"
        )
        operation.locator("textarea").fill(
            json.dumps({"asset_id": asset_id, "top_k": 2})
        )
        with page.expect_response(
            lambda response: (
                response.url.endswith(RUNS) and response.request.method == "POST"
            )
        ) as exchange:
            operation.get_by_role("button", name="Execute").click()
        response = exchange.value
        body = _json(
            evidence,
            "Swagger POST discovery-runs",
            202,
            response.status,
            response.text(),
        )
        evidence.check("Swagger run response fields", ["job_id"], sorted(body))
        job_id = UUID(body["job_id"])
        evidence.check(
            "Swagger Location header",
            f"/v1/jobs/{job_id}",
            response.headers.get("location"),
        )
        page.add_style_tag(
            content="""
            .curl-command, .request-snippets, .request-url,
            .dialog-ux, .authorization__btn { display: none !important; }
        """
        )
        operation.locator(".live-responses-table").filter(
            has_text=str(job_id)
        ).wait_for()
        evidence.check(
            "Swagger screenshot omits bearer and curl",
            True,
            not any(
                item in operation.inner_text() for item in (ADMIN, "curl -", "Bearer ")
            ),
        )
        operation.screenshot(path=str(screenshot))
    evidence.record(swagger_screenshot=str(screenshot))
    return job_id


def _wait_for_worker(
    engine: Engine, job_id: UUID, tmp_path: Path, evidence: Any
) -> Any:
    lake_environment_prefixes = (
        "S3_",
        "AWS_",
        "LAKEKEEPER_",
        "TRINO_",
        "ICEBERG_",
        "PYICEBERG_",
        "DISCOVERY_S3_",
        "DISCOVERY_LAKEKEEPER_",
        "DISCOVERY_TRINO_",
    )
    worker_env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(lake_environment_prefixes)
    }
    unavailable_endpoint = "http://127.0.0.1:1"
    worker_env.update(
        S3_ENDPOINT=unavailable_endpoint,
        LAKEKEEPER_URL=unavailable_endpoint,
        TRINO_URL=unavailable_endpoint,
        AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull,
        AWS_EC2_METADATA_DISABLED="true",
    )
    evidence.check(
        "CLI worker has no S3 reader, writer or AWS credential keys",
        [],
        sorted(
            worker_env.keys()
            & {
                "S3_READER_ACCESS_KEY",
                "S3_READER_SECRET_KEY",
                "S3_ACCESS_KEY",
                "S3_SECRET_KEY",
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
            }
        ),
    )
    evidence.check(
        "CLI worker retains the isolated Discovery DB connection settings",
        True,
        bool(worker_env.get("DISCOVERY_DATABASE_URL")),
    )
    with _process(
        ["discovery", "worker", "--poll-interval", "0.1"],
        tmp_path / "worker.log",
        env=worker_env,
    ) as worker:
        deadline = time.monotonic() + 15
        status = None
        while time.monotonic() < deadline and worker.poll() is None:
            with engine.connect() as observer:
                status = observer.scalar(
                    select(jobs.c.status).where(jobs.c.id == job_id)
                )
                if status in {"succeeded", "failed"}:
                    break
            time.sleep(0.1)
        evidence.check("Separate CLI worker completes the job", "succeeded", status)
    with engine.connect() as observer:
        attempts = observer.execute(select(job_attempts).filter_by(job_id=job_id)).all()
    evidence.check(
        "One successful attempt published both levels",
        [(1, "succeeded")],
        [(attempt.attempt_no, attempt.status) for attempt in attempts],
    )
    return attempts[0]


def _pages(
    client: httpx.Client,
    path: str,
    evidence: Any,
    *,
    token: str,
    filters: dict[str, Any],
    expected: list[dict[str, Any]],
) -> None:
    params = {**filters, "limit": 1}
    cursors: set[str] = set()
    observed = []
    for index in range(max(1, len(expected))):
        page = _read(
            evidence, client.get(path, params=params, headers=_authenticated(token))
        )
        evidence.check(f"{path} page fields", ["items", "next_cursor"], sorted(page))
        evidence.check(
            f"{path} page {index + 1}", expected[index : index + 1], page["items"]
        )
        observed.extend(page["items"])
        cursor = page["next_cursor"]
        if index + 1 >= len(expected):
            evidence.check(f"{path} last cursor", None, cursor)
        else:
            evidence.check(
                f"{path} cursor advances",
                True,
                isinstance(cursor, str) and bool(cursor) and cursor not in cursors,
            )
            cursors.add(cursor)
            params["cursor"] = cursor
    evidence.check(f"{path} complete traversal", expected, observed)


def _ledger(engine: Engine) -> list[dict[str, Any]]:
    with engine.connect() as observer:
        rows = observer.execute(
            select(budget_ledger).order_by(budget_ledger.c.reservation_id)
        ).mappings()
        return [
            {
                key: str(value) if isinstance(value, (UUID, datetime)) else value
                for key, value in row.items()
            }
            for row in rows
        ]


def _check_job(
    client: httpx.Client,
    evidence: Any,
    job_id: UUID,
    asset_id: str,
    status: str,
    attempts: int,
    *,
    token: str = ADMIN,
) -> None:
    body = _read(
        evidence, client.get(f"/v1/jobs/{job_id}", headers=_authenticated(token))
    )
    created_at = datetime.fromisoformat(body["created_at"])
    evidence.check(
        "Job creation time is UTC",
        UTC.utcoffset(created_at),
        created_at.utcoffset(),
    )
    evidence.check(
        "Public job",
        {
            "id": str(job_id),
            "asset_id": asset_id,
            "status": status,
            "attempt_count": attempts,
        },
        {key: value for key, value in body.items() if key != "created_at"},
    )


def _check_relation(
    client: httpx.Client,
    repository: RelationRepository,
    engine: Engine,
    hypothesis_id: UUID,
    source: TablePin,
    evidence: Any,
) -> dict[str, Any]:
    stored = repository.get_hypothesis(hypothesis_id)
    assert stored is not None and stored.current is not None
    current = stored.current
    detail_path = f"/v1/relations/{hypothesis_id}"
    headers = _authenticated(ADMIN)
    detail = _read(evidence, client.get(detail_path, headers=headers))
    metadata = TableMetadataRepository(engine)
    sides = {}
    for name in ("left", "right"):
        endpoint = getattr(stored, name)
        dependency = getattr(current, f"{name}_dependency")
        pin = TablePin(endpoint.table_identity, dependency.table_version)
        registered = metadata.get(pin)
        assert registered is not None
        column = next(
            field.name
            for field in registered.fields
            if field.field_id == endpoint.field_id
        )
        sides[name] = {
            "asset_id": _asset(pin),
            "field_id": endpoint.field_id,
            "column_name": column,
            "domain": dependency.domain_id,
            "version": _version(pin.version),
        }
    evidence.check(
        "Public detail matches stored hypothesis and exact dependencies",
        {
            "id": str(hypothesis_id),
            "type": "join_candidate",
            "direction": "undirected",
            "revision": current.revision,
            "verification_state": "proposed",
            "verification_level": 1,
            "review_state": "unreviewed",
            "freshness": "fresh",
            "scope": "metadata",
            "score": current.score,
            "domain_config_revision": current.domain_config_revision,
            "model_version": current.model_version,
            "feature_schema_version": current.feature_schema_version,
            **sides,
        },
        detail,
    )
    path = f"{detail_path}/evidence"
    history = _read(evidence, client.get(path, headers=headers))["items"]
    stored_history = repository.list_evidence(hypothesis_id)
    revisions = repository.list_revisions(hypothesis_id)
    evidence.check(
        "L0 and L1 evidence revisions and kinds",
        [(1, "structural"), (2, "metadata_l1")],
        [(row["revision"], row["kind"]) for row in history],
    )
    source_side = "left" if detail["left"]["asset_id"] == _asset(source) else "right"
    for row, record, revision in zip(history, stored_history, revisions, strict=True):
        assert revision.run is not None
        expected = {
            "id": str(record.id),
            "revision": revision.revision,
            "kind": record.kind,
            "method": revision.run.method,
            "created_at": row["created_at"],
            "scope": "metadata",
            "verification_level": revision.verification_level,
            "score": revision.score,
            "domain_config_revision": revision.domain_config_revision,
            "config_version": "l0-v2",
            "search_scope": "all",
            "top_k": 2,
            "top_k_inter": 2,
            "top_k_intra": 2,
            "domain_relation": "inter_domain",
            "model_version": revision.model_version,
            "feature_schema_version": revision.feature_schema_version,
            "source_side": source_side,
            "reasons": record.payload.get("reasons", []),
            "limitations": revision.run.limitations,
            "features": row["features"],
            "contributions": record.payload.get("contributions", {}),
            **sides,
        }
        evidence.check(
            "Evidence matches stored run and historical dependencies", expected, row
        )
        evidence.check(
            "Evidence creation time matches DB",
            record.created_at,
            datetime.fromisoformat(row["created_at"]),
        )
        if record.kind == "metadata_l1":
            features = record.payload["features"]
            assert isinstance(features, dict)
            public_feature_names = (
                "normalized_name_match",
                "shared_name",
                "shared_description",
                "exact_type",
                "range_state",
                "range_missing",
                "source_null_missing",
                "target_null_missing",
                "source_range_reason",
                "target_range_reason",
                "source_null_reason",
                "target_null_reason",
            )
            evidence.check(
                "L1 features match the DB range state, comparison flags and missing reasons",
                {name: features[name] for name in public_feature_names},
                row["features"],
            )
    evidence.check(
        "Structural match reason is visible",
        True,
        "compatible_type" in history[0]["reasons"],
    )
    evidence.check(
        "Metadata-only limitations are visible", True, bool(history[1]["limitations"])
    )
    _pages(client, path, evidence, token=ADMIN, filters={}, expected=history)
    _pages(
        client,
        path,
        evidence,
        token=ADMIN,
        filters={"revision": 1},
        expected=history[:1],
    )
    return detail


def test_swagger_run_publishes_live_m21_hypotheses(
    tmp_path: Path,
    acceptance_artifacts: Path,
    engine: Engine,
    discovery_tables: DiscoveryTables,
    discovery_profiles: ProfilingRun,
    evidence: Any,
) -> None:
    pins, revision = _prepare(engine, discovery_tables)
    source = pins["customers"]
    source_id = _asset(source)
    admin = _authenticated(ADMIN)
    before = _ledger(engine)
    m21_calls = list(discovery_profiles.calls)
    with _api(tmp_path) as client:
        job_id = _swagger_enqueue(client, source_id, acceptance_artifacts, evidence)
        _check_job(client, evidence, job_id, source_id, "queued", 0)
        evidence.check(
            "HTTP enqueue does not create scan charges", before, _ledger(engine)
        )

        attempt = _wait_for_worker(engine, job_id, tmp_path, evidence)
        _check_job(client, evidence, job_id, source_id, "succeeded", 1)
        evidence.check(
            "Run pins the published domain revision",
            revision,
            attempt.result["domain_revision"],
        )
        expected_assets = sorted(
            [
                {
                    "id": _asset(pin),
                    "catalog_id": pin.identity.catalog_id,
                    "table_uuid": str(pin.identity.table_uuid),
                    "namespace": list(discovery_tables.identifiers[role][:-1]),
                    "table_name": discovery_tables.identifiers[role][-1],
                    "domain": role,
                    "version": _version(pin.version),
                }
                for role, pin in pins.items()
            ],
            key=lambda asset: (asset["catalog_id"], asset["table_uuid"]),
        )
        _pages(
            client, ASSETS, evidence, token=ADMIN, filters={}, expected=expected_assets
        )
        _pages(
            client,
            ASSETS,
            evidence,
            token=ADMIN,
            filters={"catalog_id": source.identity.catalog_id, "domain": "orders"},
            expected=[
                asset for asset in expected_assets if asset["domain"] == "orders"
            ],
        )
        candidates = attempt.result["candidates"]
        evidence.check("Worker publishes two candidate targets", 2, len(candidates))
        repository = RelationRepository(engine)
        details = [
            _check_relation(
                client,
                repository,
                engine,
                UUID(candidate["hypothesis_id"]),
                source,
                evidence,
            )
            for candidate in candidates
        ]
        relation_path = f"{ASSETS}/{source_id}/relations"
        ordered = sorted(details, key=lambda row: row["id"])
        _pages(
            client, relation_path, evidence, token=ADMIN, filters={}, expected=ordered
        )
        (orders_relation,) = [
            row
            for row in details
            if _asset(pins["orders"])
            in (
                row["left"]["asset_id"],
                row["right"]["asset_id"],
            )
        ]
        _pages(
            client,
            relation_path,
            evidence,
            token=ADMIN,
            filters={
                "domain": "orders",
                "type": "join_candidate",
                "freshness": "fresh",
                "min_score": orders_relation["score"],
            },
            expected=[orders_relation],
        )
        _pages(
            client,
            relation_path,
            evidence,
            token=ADMIN,
            filters={"domain": "orders", "min_score": 1},
            expected=[],
        )
        rotated = discovery_tables.tables["orders"]
        with rotated.transaction() as transaction:
            transaction.set_properties(comment="M26 registers another metadata pin")
        (new_pin,) = prepare_tables(
            engine, discovery_tables.adapter, [discovery_tables.identifiers["orders"]]
        )
        evidence.check(
            "Current pin changed its private location at the same snapshot",
            True,
            new_pin.version != pins["orders"].version
            and _version(new_pin.version) == _version(pins["orders"].version),
        )
        detail_path = f"/v1/relations/{orders_relation['id']}"
        stale = _read(evidence, client.get(detail_path, headers=admin))
        evidence.check(
            "Changed full pin marks latest relation as stale",
            {**orders_relation, "freshness": "stale"},
            stale,
        )
        _pages(
            client,
            relation_path,
            evidence,
            token=ADMIN,
            filters={"freshness": "stale", "domain": "orders"},
            expected=[stale],
        )
        _pages(
            client,
            relation_path,
            evidence,
            token=ADMIN,
            filters={"freshness": "fresh", "domain": "orders"},
            expected=[],
        )
        evidence.check(
            "Idempotent replay after a pin change",
            job_id,
            _job_id(evidence, _post(client, source_id, "d2-swagger")),
        )
        after = _ledger(engine)
        ledger_file = acceptance_artifacts / "M26" / "budget-ledger.json"
        ledger_file.write_text(json.dumps({"before": before, "after": after}, indent=2))
        evidence.record(
            ledger_before=before, ledger_after=after, ledger_file=str(ledger_file)
        )
        evidence.check("M21 populated the ledger before the launch", True, bool(before))
        evidence.check("L0/L1 adds no sampling or data-scan ledger rows", before, after)
        evidence.check(
            "M21 transport remains unchanged", m21_calls, discovery_profiles.calls
        )


def _new_pin(*, snapshot_id: int = 100, identity: UUID | None = None) -> TablePin:
    return TablePin(
        TableIdentity(catalog_id=CATALOG, table_uuid=identity or uuid4()),
        TableVersion(
            metadata_location=f"s3://m26-private/{uuid4().hex}.metadata.json",
            snapshot_id=snapshot_id,
            schema_id=0,
            partition_spec_id=0,
            ref="main",
        ),
    )


def _next_pin(pin: TablePin, *, snapshot_id: int) -> TablePin:
    return TablePin(
        pin.identity,
        pin.version.model_copy(
            update={
                "snapshot_id": snapshot_id,
                "metadata_location": f"s3://m26-private/{uuid4().hex}.metadata.json",
            }
        ),
    )


def _register(
    engine: Engine, pin: TablePin, namespace: str, *, name: str = "customers"
) -> None:
    TableMetadataRepository(engine).register(
        pin,
        namespace=(namespace,),
        table_name=name,
        description=None,
        fields=[FIELD],
    )


@pytest.fixture
def registered(
    engine: Engine,
) -> tuple[dict[str, TablePin], dict[str, NamespaceKey], int]:
    pins = {
        role: _new_pin(identity=UUID(int=number))
        for number, role in enumerate(
            ("visible", "table_denied", "domain_denied", "source"), start=1
        )
    }
    for role, pin in pins.items():
        _register(engine, pin, role)
    namespaces = {
        role: NamespaceKey(catalog_id=CATALOG, namespace=(role,)) for role in pins
    }
    revision = publish_domains(
        DomainRegistryRepository(engine),
        namespaces,
        revision=0,
        domain_by_role={
            role: "blocked"
            if role == "domain_denied"
            else role
            if role != "table_denied"
            else "visible"
            for role in pins
        },
    )
    return pins, namespaces, revision


def test_reader_run_permissions_replay_and_revocation(
    tmp_path: Path,
    engine: Engine,
    registered: tuple[dict[str, TablePin], dict[str, NamespaceKey], int],
    evidence: Any,
) -> None:
    pins, namespaces, revision = registered
    source, target = pins["source"], pins["visible"]
    source_id, target_id = _asset(source), _asset(target)
    reader = _authenticated(READER)
    admin = _authenticated(ADMIN)
    key = "reader-idempotency"
    permitted_tables = [source_id, target_id, _asset(pins["domain_denied"])]
    with _api(
        tmp_path, reader_domains=["source", "visible"], reader_tables=permitted_tables
    ) as client:
        assets = _read(evidence, client.get(ASSETS, headers=reader))["items"]
        evidence.check(
            "Reader needs both a domain grant and a table grant",
            sorted([source_id, target_id]),
            [row["id"] for row in assets],
        )
        _pages(client, ASSETS, evidence, token=READER, filters={}, expected=assets)
        _pages(
            client,
            ASSETS,
            evidence,
            token=READER,
            filters={"domain": "blocked"},
            expected=[],
        )
        for denied in ("table_denied", "domain_denied"):
            denied_id = _asset(pins[denied])
            _read(evidence, _post(client, denied_id, uuid4().hex, token=READER), 404)
            _read(
                evidence,
                client.get(f"{ASSETS}/{denied_id}/relations", headers=reader),
                404,
            )
        _read(
            evidence,
            client.get(f"{ASSETS}/{CATALOG}:{uuid4()}/relations", headers=reader),
            404,
        )

        barrier = Barrier(2)

        def post_concurrently(number: int) -> httpx.Response:
            barrier.wait(timeout=4)
            if number == 0:
                return _post(client, source_id, key, token=READER)
            return _post(client, source_id, key, token=READER, top_k=2)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = (
                _job_id(evidence, response)
                for response in pool.map(post_concurrently, range(2))
            )
        evidence.check(
            "Concurrent normalized command maps to a single job", first, second
        )
        with engine.connect() as observer:
            (job,) = observer.execute(select(jobs)).all()
        evidence.check(
            "Reader job stores exactly the allowed target and original pin",
            (
                [target.identity.model_dump(mode="json")],
                source.version.model_dump(mode="json"),
                revision,
            ),
            (
                [item["identity"] for item in job.payload["allowed"]],
                job.payload["source"]["version"],
                job.payload["domain_revision"],
            ),
        )
        _read(evidence, client.get(f"/v1/jobs/{first}", headers=admin), 404)
        _read(evidence, _post(client, target_id, key, token=READER), 409)
        _read(evidence, _post(client, source_id, key, token=READER, top_k=1), 409)

        attempt = _wait_for_worker(engine, first, tmp_path, evidence)
        _check_job(client, evidence, first, source_id, "succeeded", 1, token=READER)
        (candidate,) = attempt.result["candidates"]
        detail = f"/v1/relations/{candidate['hypothesis_id']}"
        original = _read(evidence, client.get(detail, headers=reader))
        published_evidence = _read(
            evidence, client.get(f"{detail}/evidence", headers=reader)
        )
        evidence.check(
            "Both evidence levels identify the canonical right side as source",
            ["right", "right"],
            [row["source_side"] for row in published_evidence["items"]],
        )

        new_source = _next_pin(source, snapshot_id=3)
        _register(engine, new_source, "source")
        domains = {
            "source": "source",
            "visible": "visible",
            "table_denied": "visible",
            "domain_denied": "blocked",
        }
        revision = publish_domains(
            DomainRegistryRepository(engine),
            namespaces,
            revision=revision,
            domain_by_role=domains,
        )
        evidence.check(
            "Replay after pin and M22 changes keeps the original job",
            first,
            _job_id(evidence, _post(client, source_id, key, token=READER)),
        )
        _check_job(client, evidence, first, source_id, "succeeded", 1, token=READER)
        stale = _read(evidence, client.get(detail, headers=reader))
        evidence.check(
            "Stale relation preserves historical sides",
            {**original, "freshness": "stale"},
            stale,
        )
        history = _read(evidence, client.get(f"{detail}/evidence", headers=reader))[
            "items"
        ]
        evidence.check(
            "Both historical versions survive a pin change",
            [(original["left"], original["right"])] * 2,
            [(row["left"], row["right"]) for row in history],
        )

        publish_domains(
            DomainRegistryRepository(engine),
            namespaces,
            revision=revision,
            domain_by_role=domains,
            out_of_scope=frozenset({"visible"}),
        )
        for path in (detail, f"{detail}/evidence", f"/v1/jobs/{first}"):
            _read(evidence, client.get(path, headers=reader), 404)
        _pages(
            client,
            f"{ASSETS}/{source_id}/relations",
            evidence,
            token=READER,
            filters={},
            expected=[],
        )
        _read(evidence, _post(client, source_id, key, token=READER), 404)
        _read(evidence, _post(client, source_id, key, token=READER, top_k=1), 404)
        admin_job = _job_id(evidence, _post(client, source_id, key))
        evidence.check("Admin can use the same external key", True, first != admin_job)
        cli_job = _enqueue(JobRepository(engine), new_source, [], revision)
        _read(evidence, client.get(f"/v1/jobs/{cli_job.id}", headers=admin), 404)


def test_api_rejects_bad_inputs_and_reader_without_grants(
    tmp_path: Path,
    registered: tuple[dict[str, TablePin], dict[str, NamespaceKey], int],
    evidence: Any,
) -> None:
    pins, _, _ = registered
    source = _asset(pins["source"])
    admin, reader = _authenticated(ADMIN), _authenticated(READER)
    for domains, tables in ((None, [source]), (["source"], None), ([], [source])):
        with _api(tmp_path, reader_domains=domains, reader_tables=tables) as client:
            _pages(client, ASSETS, evidence, token=READER, filters={}, expected=[])
            _read(evidence, _post(client, source, uuid4().hex, token=READER), 404)

    with _api(tmp_path, reader_domains=["source"], reader_tables=[source]) as client:
        for path in (
            ASSETS,
            f"{ASSETS}/{source}/relations",
            f"/v1/jobs/{uuid4()}",
            f"/v1/relations/{uuid4()}",
            f"/v1/relations/{uuid4()}/evidence",
        ):
            _read(evidence, client.get(path), 401)
        _read(evidence, client.post(RUNS, json={"asset_id": source}), 401)
        _read(evidence, client.get(ASSETS, headers=_authenticated("invalid")), 401)
        _read(
            evidence, client.post(RUNS, headers=admin, json={"asset_id": source}), 422
        )
        for key in ("", "x" * 129):
            _read(evidence, _post(client, source, key), 422)
        for body in (
            {"top_k": 0},
            {"top_k": 101},
            {"top_k": 1.5},
            {"top_k": "2"},
            {"top_k": True},
            {"extra": True},
            {"domain_revision": 1},
        ):
            _read(evidence, _post(client, source, uuid4().hex, **body), 422)
        _read(evidence, _post(client, "malformed-asset", uuid4().hex), 422)
        for query in ({"limit": 0}, {"limit": 101}, {"cursor": "not-a-cursor"}):
            _read(evidence, client.get(ASSETS, params=query, headers=admin), 422)
        for relation_query in (
            {"min_score": -0.01},
            {"min_score": 1.01},
            {"type": "unknown"},
            {"freshness": "unknown"},
            {"cursor": "not-a-cursor"},
        ):
            _read(
                evidence,
                client.get(
                    f"{ASSETS}/{source}/relations", params=relation_query, headers=admin
                ),
                422,
            )
        denied = _asset(pins["table_denied"])
        _read(
            evidence,
            client.post(
                RUNS,
                headers={**reader, "Idempotency-Key": uuid4().hex, "X-Role": "admin"},
                json={"asset_id": denied},
            ),
            404,
        )


def _head(engine: Engine, pin: TablePin) -> Any:
    with engine.connect() as connection:
        return connection.scalar(
            text(
                "SELECT table_version FROM table_metadata_heads "
                "WHERE catalog_id=:catalog AND table_uuid=:identity"
            ),
            {"catalog": pin.identity.catalog_id, "identity": pin.identity.table_uuid},
        )


def test_migration_backfills_unique_heads_and_explicitly_confirms_old_pins(
    tmp_path: Path,
    isolated_engine: Engine,
    evidence: Any,
) -> None:
    _migrate("upgrade", "0009")
    single, old = _new_pin(), _new_pin()
    latest = _next_pin(old, snapshot_id=3)
    assets = AssetRepository(isolated_engine)
    with isolated_engine.begin() as writer:
        assets.register_catalog(CATALOG, CATALOG, connection=writer)
        for pin, namespace, name in (
            (single, "single", "customers"),
            (old, "multiple", "first"),
            (latest, "multiple", "renamed"),
        ):
            assets.register_asset(
                pin.identity, f"{namespace}.{name}", connection=writer
            )
            writer.execute(
                table_metadata.insert().values(
                    catalog_id=CATALOG,
                    table_uuid=pin.identity.table_uuid,
                    table_version=pin.version.model_dump(mode="json"),
                    namespace=[namespace],
                    table_name=name,
                    fields=[asdict(FIELD)],
                )
            )
    namespaces = {
        role: NamespaceKey(catalog_id=CATALOG, namespace=(role,))
        for role in ("single", "multiple")
    }
    publish_domains(DomainRegistryRepository(isolated_engine), namespaces, revision=0)
    _migrate("upgrade", "0010")

    evidence.check(
        "Migration backfills versions only for unambiguous tables",
        (single.version.model_dump(mode="json"), None),
        (_head(isolated_engine, single), _head(isolated_engine, old)),
    )
    _register(isolated_engine, old, "multiple", name="first")
    evidence.check(
        "Unconfirmed duplicate cannot resolve ambiguous head",
        None,
        _head(isolated_engine, old),
    )
    with _api(tmp_path) as client:
        headers = _authenticated(ADMIN)
        initial = _read(evidence, client.get(ASSETS, headers=headers))["items"]
        evidence.check(
            "Unresolved versions are absent from assets",
            [_asset(single)],
            [row["id"] for row in initial],
        )
        confirmed = _next_pin(old, snapshot_id=2)
        _register(isolated_engine, confirmed, "multiple", name="latest")
        _register(isolated_engine, old, "multiple", name="first")
        evidence.check(
            "New registration sets head and duplicate preserves it",
            confirmed.version.model_dump(mode="json"),
            _head(isolated_engine, old),
        )
        current = _read(
            evidence, client.get(ASSETS, params={"domain": "multiple"}, headers=headers)
        )["items"]
        evidence.check(
            "Assets exposes the current table name and public version",
            [("latest", _version(confirmed.version))],
            [(row["table_name"], row["version"]) for row in current],
        )
        register = TableMetadataRepository(isolated_engine).register
        register(
            old,
            namespace=("multiple",),
            table_name="first",
            description=None,
            fields=[FIELD],
            confirm_current=True,
        )  # type: ignore[call-arg]
        evidence.check(
            "Explicit rollback recovers a known pin",
            old.version.model_dump(mode="json"),
            _head(isolated_engine, old),
        )
    _migrate("downgrade", "0009")
    with isolated_engine.connect() as observer:
        evidence.check(
            "Downgrade preserves all immutable pins",
            4,
            len(observer.execute(select(table_metadata)).all()),
        )
        evidence.check(
            "Downgrade removes head storage",
            None,
            observer.scalar(text("SELECT to_regclass('table_metadata_heads')")),
        )


def test_reader_sees_current_revision_after_historical_namespace_is_removed(
    tmp_path: Path,
    engine: Engine,
    registered: tuple[dict[str, TablePin], dict[str, NamespaceKey], int],
    evidence: Any,
) -> None:
    pins, namespaces, revision = registered
    source, target = pins["source"], pins["visible"]
    source_id, target_id = _asset(source), _asset(target)
    reader = _authenticated(READER)
    with _api(
        tmp_path,
        reader_domains=["source", "visible"],
        reader_tables=[source_id, target_id],
    ) as client:
        original_job = _job_id(
            evidence, _post(client, source_id, "before-move", token=READER)
        )
        original_attempt = _wait_for_worker(engine, original_job, tmp_path, evidence)
        (original,) = original_attempt.result["candidates"]

        moved = _next_pin(target, snapshot_id=3)
        _register(engine, moved, "moved")
        namespaces["moved"] = NamespaceKey(catalog_id=CATALOG, namespace=("moved",))
        publish_domains(
            DomainRegistryRepository(engine),
            namespaces,
            revision=revision,
            domain_by_role={
                "source": "source",
                "visible": "visible",
                "moved": "visible",
                "table_denied": "visible",
                "domain_denied": "blocked",
            },
            out_of_scope=frozenset({"visible"}),
        )
        current_job = _job_id(
            evidence, _post(client, source_id, "after-move", token=READER)
        )
        current_attempt = _wait_for_worker(engine, current_job, tmp_path, evidence)
        (current,) = current_attempt.result["candidates"]

        evidence.check(
            "Stable relation ID survives a namespace move",
            original["hypothesis_id"],
            current["hypothesis_id"],
        )
        path = f"/v1/relations/{current['hypothesis_id']}"
        detail = _read(evidence, client.get(path, headers=reader))
        evidence.check(
            "Reader can still open the latest revision",
            (4, "fresh"),
            (detail["revision"], detail["freshness"]),
        )
        history = _read(evidence, client.get(f"{path}/evidence", headers=reader))[
            "items"
        ]
        evidence.check(
            "Reader sees only the revisions within current namespace scope",
            [3, 4],
            [row["revision"] for row in history],
        )
        _pages(
            client,
            f"{path}/evidence",
            evidence,
            token=READER,
            filters={},
            expected=history,
        )
        _pages(
            client,
            f"{path}/evidence",
            evidence,
            token=READER,
            filters={"revision": 1},
            expected=[],
        )
        _read(evidence, client.get(f"/v1/jobs/{original_job}", headers=reader), 404)
        _check_job(
            client, evidence, current_job, source_id, "succeeded", 1, token=READER
        )

        without_field = _next_pin(moved, snapshot_id=4)
        TableMetadataRepository(engine).register(
            without_field,
            namespace=("moved",),
            table_name="customers",
            description=None,
            fields=[StructuralField(2, "replacement", "long")],
        )
        _read(evidence, client.get(path, headers=reader), 404)
        _read(evidence, client.get(f"{path}/evidence", headers=reader), 404)
        _pages(
            client,
            f"{ASSETS}/{source_id}/relations",
            evidence,
            token=READER,
            filters={},
            expected=[],
        )
