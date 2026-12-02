"""Verify Trino limits and budget accounting against the isolated M20 profile."""

import asyncio
import json
import os
import subprocess
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy.engine import Engine
from test_m19 import (
    ESTIMATE,
    READER,
    ZERO,
    _duration_ms,
    _exact_bytes,
    _ledger,
    _pin,
    _rows,
    _sql_evidence,
    _trino_endpoint,
)
from test_m19 import (
    engine as engine,  # noqa: PLC0414
)
from test_m19 import (
    isolated_engine as isolated_engine,  # noqa: PLC0414
)
from test_m19 import (
    lease as lease,  # noqa: PLC0414
)
from trino.dbapi import connect

from discovery import validator as validation
from discovery.db.budgets import BudgetRepository
from discovery.db.jobs import JobLease
from discovery.iceberg import IcebergMetadataAdapter
from discovery.validator import PinnedTable, ReadRows, TrinoValidator

ROOT = Path(__file__).resolve().parents[2]
SCAN_BYTES = 1_048_576
EXECUTION_MS = 4000
RUN_MS = 6000
TERMINAL = {"FINISHED", "FAILED"}
WRITER = "fixture_writer"
PROPERTIES = {
    "query_max_scan_physical_bytes": "1GB",
    "query_max_execution_time": "1h",
    "query_max_run_time": "1h",
    "query_max_memory": "10GB",
    "query_max_total_memory": "20GB",
    "resource_overcommit": "true",
    "retry_policy": "TASK",
}


def _docker(*args: str) -> str:
    result = subprocess.run(
        ["docker", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if result.returncode:
        pytest.fail(f"Docker command failed: {' '.join(args)}", pytrace=False)
    return result.stdout.strip()


def _config(text: str) -> dict[str, str]:
    return dict(
        line.split("=", 1)
        for raw in text.splitlines()
        if (line := raw.strip()) and not line.startswith("#")
    )


def _headers(user: str = READER, source: str | None = None) -> dict[str, str]:
    headers = {"X-Trino-User": user, "X-Trino-Catalog": "lakehouse"}
    if source is not None:
        headers["X-Trino-Source"] = source
    return headers


async def _statement(
    client: httpx.AsyncClient, sql: str, headers: dict[str, str]
) -> tuple[dict[str, Any], list[list[Any]]]:
    async with asyncio.timeout(12):
        response = await client.post("/v1/statement", content=sql, headers=headers)
        rows = []
        while True:
            response.raise_for_status()
            page = response.json()
            rows.extend(page.get("data", []))
            if "nextUri" not in page:
                return page, rows
            response = await client.get(page["nextUri"], headers=headers)


async def _details(client: httpx.AsyncClient, query_id: str) -> dict[str, Any] | None:
    response = await client.get(f"/v1/query/{query_id}", headers=_headers())
    if response.status_code == 404 or response.status_code == 410:
        return None
    response.raise_for_status()
    return response.json()


async def _observe(
    client: httpx.AsyncClient,
    query_id: str,
    condition: Callable[[dict[str, Any]], bool],
    *,
    timeout: float = 10,
) -> dict[str, Any]:
    async with asyncio.timeout(timeout):
        while True:
            info = await _details(client, query_id)
            if info is not None and condition(info):
                return info
            await asyncio.sleep(0.025)


def _final(info: dict[str, Any]) -> bool:
    return info["state"] in TERMINAL and info.get("finalQueryInfo") is True


def _group(info: dict[str, Any]) -> str:
    return ".".join(info.get("resourceGroupId") or [])


def _check_error(
    evidence: Any, label: str, expected: str, page: dict[str, Any]
) -> None:
    error = page.get("error", {})
    evidence.check(label, expected, error.get("errorName"))
    assert error.get("message")


def test_coordinator_profile_and_resource_groups(evidence: Any) -> None:
    config = _config(
        _docker("compose", "exec", "-T", "trino", "cat", "/etc/trino/config.properties")
    )
    manager = _config(
        _docker(
            "compose",
            "exec",
            "-T",
            "trino",
            "cat",
            "/etc/trino/resource-groups.properties",
        )
    )
    groups = json.loads(
        _docker(
            "compose", "exec", "-T", "trino", "cat", "/etc/trino/resource-groups.json"
        )
    )
    digest = json.loads(
        _docker(
            "image", "inspect", "--format", "{{json .RepoDigests}}", "trinodb/trino:483"
        )
    )
    evidence.record(
        effective_profile=config,
        effective_resource_groups=groups,
        trino_image_digests=digest,
    )
    assert any("@sha256:" in item for item in digest)
    evidence.check(
        "Effective resource group manager",
        "file",
        manager["resource-groups.configuration-manager"],
    )
    evidence.check(
        "Effective scan, execution, run and retry ceilings",
        (f"{SCAN_BYTES}B", "4s", "6s", "NONE"),
        tuple(
            config[name]
            for name in (
                "query.max-scan-physical-bytes",
                "query.max-execution-time",
                "query.max-run-time",
                "retry-policy",
            )
        ),
    )
    definitions = {group["name"]: group for group in groups["rootGroups"]}
    group = definitions["validation"]
    evidence.check(
        "Validation group concurrency, queue and JMX",
        (1, 1, True),
        (group["hardConcurrencyLimit"], group["maxQueued"], group["jmxExport"]),
    )
    assert group["softMemoryLimit"]
    memory_limits = {
        "query.max-memory": 1024**3,
        "query.max-total-memory": 2 * 1024**3,
        "query.max-memory-per-node": 1024**3,
    }
    evidence.check(
        "Effective coordinator memory ceilings in bytes",
        memory_limits,
        {key: _size_bytes(config[key]) for key in memory_limits},
    )
    assert config["coordinator"] == "true"

    async def verify() -> None:
        async with httpx.AsyncClient(base_url=_trino_endpoint(), timeout=6) as client:
            _, version = await _statement(client, "SELECT version()", _headers(WRITER))
            evidence.check("Trino version", [["483"]], version)
            _, rows = await _statement(client, "SHOW SESSION", _headers())
            settings = {row[0]: row[1] for row in rows}
            expected = {
                "query_max_execution_time": EXECUTION_MS,
                "query_max_run_time": RUN_MS,
            }
            evidence.check(
                "Reader time ceilings in SHOW SESSION",
                expected,
                {key: _duration_ms(settings[key]) for key in expected},
            )
            evidence.check(
                "Reader SHOW SESSION scan ceiling",
                SCAN_BYTES,
                _size_bytes(settings["query_max_scan_physical_bytes"]),
            )
            evidence.check(
                "Reader SHOW SESSION resource overcommit default",
                "false",
                settings["resource_overcommit"],
            )
            routes = []
            for user, source in (
                (READER, "discovery-validator"),
                (READER, "other"),
                (READER, None),
                (WRITER, None),
            ):
                page, values = await _statement(
                    client, "SELECT 42", _headers(user, source)
                )
                assert values == [[42]], page.get("error")
                info = await _observe(client, page["id"], _final)
                routes.append(
                    {
                        "user": user,
                        "source": source,
                        "group": _group(info),
                        "query_id": page["id"],
                    }
                )
            evidence.record(
                routes=routes,
                reader_session={key: settings.get(key) for key in PROPERTIES},
            )
            evidence.check(
                "Reader group depends on user across three sources",
                ["validation"] * 3,
                [item["group"] for item in routes[:3]],
            )
            assert routes[3]["group"] and routes[3]["group"] != "validation"

    asyncio.run(verify())


def _size_bytes(value: str) -> int:
    for unit, scale in (
        ("TB", 1024**4),
        ("GB", 1024**3),
        ("MB", 1024**2),
        ("kB", 1024),
        ("B", 1),
    ):
        if value.endswith(unit):
            return round(float(value.removesuffix(unit)) * scale)
    raise AssertionError(f"Unrecognized size: {value}")


@pytest.mark.parametrize(("property_name", "value"), PROPERTIES.items())
def test_reader_cannot_raise_trino_session_limits(
    property_name: str, value: str, evidence: Any
) -> None:
    async def checks() -> None:
        literal = value if value == "true" else f"'{value}'"
        async with httpx.AsyncClient(base_url=_trino_endpoint(), timeout=6) as client:
            headers = _headers(source="arbitrary")
            sql = f"SET SESSION {property_name} = {literal}"
            sql_page, _ = await _statement(client, sql, headers)
            header_page, _ = await _statement(
                client,
                "SELECT 1",
                headers | {"X-Trino-Session": f"{property_name}={value}"},
            )
            evidence.record(
                property=property_name,
                query_ids=[sql_page["id"], header_page["id"]],
                sql_error=sql_page.get("error", {}).get("errorName"),
                header_error=header_page.get("error", {}).get("errorName"),
            )
            _check_error(
                evidence, f"SET SESSION {property_name}", "PERMISSION_DENIED", sql_page
            )
            _check_error(
                evidence,
                f"X-Trino-Session {property_name}",
                "PERMISSION_DENIED",
                header_page,
            )

    asyncio.run(checks())


def test_reader_cannot_set_limit_via_with_session(evidence: Any) -> None:
    async def checks() -> None:
        async with httpx.AsyncClient(base_url=_trino_endpoint(), timeout=6) as client:
            page, _ = await _statement(
                client, "WITH SESSION query_max_run_time = '1h' SELECT 1", _headers()
            )
            evidence.record(query_ids=[page["id"]])
            _check_error(evidence, "WITH SESSION", "PERMISSION_DENIED", page)

    asyncio.run(checks())


@pytest.fixture
def live_target(request: pytest.FixtureRequest, evidence: Any) -> Iterator[PinnedTable]:
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1"
    kind = getattr(request, "param", "small")
    endpoint = httpx.URL(_trino_endpoint())
    identifier = ("demo", f"m20_{uuid4().hex}")
    qualified = ".".join(("lakehouse", *identifier))
    with (
        closing(
            connect(
                host=endpoint.host,
                port=endpoint.port or 80,
                user=WRITER,
                request_timeout=40,
                max_attempts=1,
                session_properties={
                    "query_max_execution_time": "40s",
                    "query_max_run_time": "45s",
                },
            )
        ) as connection,
        closing(connection.cursor()) as cursor,
    ):
        if kind == "small":
            data = (
                "SELECT * FROM (VALUES (1, 'alpha'), (2, 'beta')) AS records(id, label)"
            )
        else:
            prefix = "CAST(id AS varchar)"
            if kind == "scan":
                prefix = "array_join(transform(sequence(1, 64), salt -> to_hex(sha256(to_utf8(format('%s:%s', id, salt))))), '')"
            data = (
                f"SELECT id, rpad({prefix}, 65536, 'm20') AS label "
                "FROM UNNEST(sequence(1, 4096)) AS records(id)"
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
                fixture_kind=kind,
                snapshot_ids=[target.version.snapshot_id],
                table_uuid=str(target.identity.table_uuid),
            )
            yield target
        finally:
            cursor.execute(f"DROP TABLE IF EXISTS {qualified}").fetchall()
            evidence.record(fixture_cleanup={"table": qualified, "result": "dropped"})


@pytest.fixture
def repository(engine: Engine) -> BudgetRepository:
    repo = BudgetRepository(engine)
    limits = dict.fromkeys(ZERO, 100_000_000) | {"concurrency": 4}
    repo.put_policy("domain", "lake", "sales", limits)
    repo.put_policy("warehouse", "lake", None, limits)
    return repo


class LiveSelect:
    def __init__(
        self,
        *,
        engine: Engine,
        repository: BudgetRepository,
        lease: JobLease,
        key: str,
        action: ReadRows,
        client: httpx.AsyncClient,
        hold: Callable[[dict[str, Any]], bool] | None = None,
    ) -> None:
        self.engine = engine
        self.repository = repository
        self.lease = lease
        self.key = key
        self.action = action
        self.client = client
        self.hold = hold
        self.cancel = asyncio.Event()
        self.id = ""
        self.posts = 0
        self.deletes: list[int] = []
        self.pending_uris: list[str] = []
        self.samples: list[dict[str, Any]] = []

    async def forward(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.posts += 1
            assert (
                f"FOR VERSION AS OF {self.action.target.version.snapshot_id}"
                in request.content.decode()
            )
            response = await self.client.send(request)
            self.id = response.json()["id"]
            self.pending_uris.append(response.json().get("nextUri", ""))
            return response
        if request.method == "DELETE":
            assert str(request.url) in self.pending_uris
            response = await self.client.send(request)
            self.deletes.append(response.status_code)
            return response
        if self.hold is not None and "/executing/" in request.url.path:
            await self.observe(
                lambda info: (
                    self.hold is None or self.hold(info) or info["state"] in TERMINAL
                )
            )
            self.hold = None
        response = await self.client.send(request)
        if "/statement/" in request.url.path and response.is_success:
            self.pending_uris.append(response.json().get("nextUri", ""))
        return response

    async def run(self) -> Any:
        async with TrinoValidator(
            endpoint=_trino_endpoint(), transport=httpx.MockTransport(self.forward)
        ) as validator:
            execute = getattr(validator, "execute_budgeted", None)
            assert execute is not None, "Missing TrinoValidator.execute_budgeted"
            limits_type: Any = getattr(validation, "ValidationLimits", None)
            assert limits_type is not None, "Missing ValidationLimits"
            limits = limits_type(
                scan_bytes=SCAN_BYTES, execution_ms=EXECUTION_MS, run_ms=RUN_MS
            )
            return await execute(
                self.action,
                repository=self.repository,
                action_key=self.key,
                warehouse="lake",
                domain="sales",
                estimate=dict(ESTIMATE),
                lease=self.lease,
                limits=limits,
                timeout_s=18,
                cancel=self.cancel,
            )

    async def observe(
        self, condition: Callable[[dict[str, Any]], bool]
    ) -> dict[str, Any]:
        async with asyncio.timeout(3):
            while not self.id:
                await asyncio.sleep(0.02)

        def sample(info: dict[str, Any]) -> bool:
            state = info["state"]
            if not self.samples or state != self.samples[-1]["state"]:
                self.samples.append(
                    {
                        "time_utc": datetime.now(UTC).isoformat(),
                        "state": state,
                        "group": _group(info),
                    }
                )
            return condition(info)

        return await _observe(self.client, self.id, sample)

    def verify_pending(self, evidence: Any) -> None:
        state = _rows(
            self.engine,
            "SELECT r.status, l.terminal, l.query_id, l.job_id, l.attempt_no "
            "FROM budget_reservations r JOIN budget_ledger l ON l.reservation_id=r.id "
            "WHERE r.action_key=%s",
            self.key,
        )
        evidence.check(
            f"Reservation remains open with bound ID for {self.key}",
            [
                (
                    "reserved",
                    False,
                    self.id,
                    str(self.lease.job.id),
                    self.lease.attempt_no,
                )
            ],
            [
                tuple(
                    str(item) if index == 3 else item for index, item in enumerate(row)
                )
                for row in state
            ],
        )

    def verify_settled(self, evidence: Any) -> None:
        totals = dict(ZERO)
        records = _rows(
            self.engine,
            "SELECT actual FROM budget_ledger WHERE terminal AND state = 'finalized'",
        )
        for (actual,) in records:
            for name in totals:
                totals[name] += actual[name]
        windows = _rows(
            self.engine,
            "SELECT used, reserved FROM budget_windows ORDER BY policy_id",
        )
        evidence.check(
            "Both windows charge final actuals and release reservations",
            [(totals, ZERO)] * 2,
            windows,
        )

    def save(
        self, result: Any, details: dict[str, Any], evidence: Any
    ) -> dict[str, Any]:
        admission = result.admission
        ledger = _ledger(self.engine, admission.reservation_id)
        stats = details["queryStats"]
        actual = {
            "physical_input_bytes": _exact_bytes(stats["physicalInputDataSize"]),
            "cpu_ms": _duration_ms(stats["totalCpuTime"]),
            "wall_ms": _duration_ms(stats["totalScheduledTime"]),
        }
        limits = {
            "physical_input_bytes": SCAN_BYTES,
            "execution_ms": EXECUTION_MS,
            "elapsed_ms": RUN_MS,
        }
        clocks = {
            "queued_ms": _duration_ms(stats["queuedTime"]),
            "execution_ms": _duration_ms(stats["executionTime"]),
            "elapsed_ms": _duration_ms(stats["elapsedTime"]),
        }
        engine_overshoot = {
            key: max(0, (actual | clocks)[key] - ceiling)
            for key, ceiling in limits.items()
        }
        evidence.record(
            **{
                self.key: {
                    "query_id": self.id,
                    "query_details": f"{_trino_endpoint()}/v1/query/{self.id}",
                    "final_state": details["state"],
                    "group": _group(details),
                    "samples": self.samples,
                    "error_name": (details.get("errorCode") or {}).get("name"),
                    "timestamps": {
                        key: stats.get(key)
                        for key in ("createTime", "executionStartTime", "endTime")
                    },
                    "trino_actual": actual | clocks,
                    "trino_overshoot": engine_overshoot,
                    "original_estimate": result.original_estimate,
                    "effective_estimate": result.effective_estimate,
                    "delete_statuses": self.deletes,
                    **_sql_evidence(self.engine, admission, ledger),
                }
            }
        )
        evidence.check(
            f"One POST and query ID of {self.key}",
            (1, self.id, self.id),
            (self.posts, result.query_result.query_id, ledger["query_id"]),
        )
        evidence.check(
            f"Terminal accounting of {self.key}",
            (True, "finalized", 1),
            (ledger["terminal"], ledger["state"], ledger["actual"]["query_count"]),
        )
        evidence.check(
            f"Final metrics of {self.key}",
            actual,
            {key: ledger["actual"][key] for key in actual},
        )
        evidence.check(
            f"Full exposure of {self.key}",
            ESTIMATE | {"physical_input_bytes": SCAN_BYTES, "wall_ms": RUN_MS},
            result.effective_estimate,
        )
        return actual | clocks | {"overshoot": engine_overshoot, "ledger": ledger}


@pytest.fixture
def live_selects(
    engine: Engine,
    repository: BudgetRepository,
    lease: JobLease,
    live_target: PinnedTable,
):
    @asynccontextmanager
    async def sessions() -> AsyncIterator[Callable[..., LiveSelect]]:
        async with httpx.AsyncClient(base_url=_trino_endpoint(), timeout=8) as client:

            def create(key: str, *, columns=("label",), hold=None) -> LiveSelect:
                return LiveSelect(
                    engine=engine,
                    repository=repository,
                    lease=lease,
                    key=key,
                    action=ReadRows(target=live_target, columns=columns),
                    client=client,
                    hold=hold,
                )

            yield create

    return sessions


def test_pinned_select_reserves_and_bills_both_windows(
    live_selects, evidence: Any
) -> None:
    async def checks() -> None:
        async with live_selects() as new:
            query = new("small", columns=("id", "label"))
            result = await query.run()
            details = await query.observe(_final)
            final = query.save(result, details, evidence)
            evidence.check(
                "Pinned SELECT rows",
                [(1, "alpha"), (2, "beta")],
                sorted(result.query_result.rows),
            )
            evidence.check(
                "Pinned SELECT succeeded", "succeeded", result.query_result.status
            )
            assert 0 < final["physical_input_bytes"] <= SCAN_BYTES
            query.verify_settled(evidence)

    asyncio.run(checks())


@pytest.mark.parametrize("live_target", ["scan"], indirect=True)
def test_physical_scan_ceiling_records_overshoot(live_selects, evidence: Any) -> None:
    async def checks() -> None:
        async with live_selects() as new:
            query = new("scan", hold=_final)
            result = await query.run()
            details = await query.observe(_final)
            final = query.save(result, details, evidence)
            evidence.check(
                "Trino scan ceiling aborts query",
                "EXCEEDED_SCAN_LIMIT",
                result.query_result.error.error_name,
            )
            assert final["physical_input_bytes"] > SCAN_BYTES
            assert final["overshoot"]["physical_input_bytes"] > 0
            evidence.check(
                "Ledger scan overshoot equals Trino overshoot",
                final["overshoot"]["physical_input_bytes"],
                final["ledger"]["overshoot"]["physical_input_bytes"],
            )
            assert query.deletes == []
            query.verify_settled(evidence)

    asyncio.run(checks())


def _active(info: dict[str, Any]) -> bool:
    return (
        info["state"] == "RUNNING"
        and _exact_bytes(info["queryStats"]["physicalInputDataSize"]) > 0
    )


def _queued(info: dict[str, Any]) -> bool:
    return info["state"] == "QUEUED" and _group(info) == "validation"


@pytest.mark.parametrize("live_target", ["wide"], indirect=True)
def test_queue_rejects_third_and_cancels_waiting_and_reading_queries(
    live_selects, evidence: Any
) -> None:
    async def checks() -> None:
        async with live_selects() as new, asyncio.TaskGroup() as tasks:
            first = new("running_cancelled", hold=lambda _: False)
            running = tasks.create_task(first.run())
            await first.observe(_active)
            first.verify_pending(evidence)
            second = new("queued_cancelled")
            queued = tasks.create_task(second.run())
            await second.observe(_queued)
            second.verify_pending(evidence)
            third = new("queue_full")
            rejected = await third.run()
            evidence.check(
                "Third SELECT rejected by Trino queue",
                "QUERY_QUEUE_FULL",
                rejected.query_result.error.error_name,
            )
            rejected_details = await third.observe(_final)
            third.save(rejected, rejected_details, evidence)
            second.cancel.set()
            queue_result = await queued
            queue_details = await second.observe(_final)
            first.cancel.set()
            run_result = await running
            run_details = await first.observe(_final)
            for query, result, info in (
                (second, queue_result, queue_details),
                (first, run_result, run_details),
            ):
                evidence.check(f"DELETE of {query.key}", [204], query.deletes)
                evidence.check(
                    f"Engine cancellation of {query.key}",
                    "USER_CANCELED",
                    info["errorCode"]["name"],
                )
                evidence.check(
                    f"Ledger cancellation of {query.key}",
                    "cancelled",
                    query.save(result, info, evidence)["ledger"]["outcome"],
                )
            queued_stats = queue_details["queryStats"]
            evidence.check(
                "Queued SELECT has zero confirmed CPU and scan",
                (0, 0),
                (
                    _duration_ms(queued_stats["totalCpuTime"]),
                    _exact_bytes(queued_stats["physicalInputDataSize"]),
                ),
            )
            assert _duration_ms(queued_stats["queuedTime"]) > 0
            assert _exact_bytes(run_details["queryStats"]["physicalInputDataSize"]) > 0
            first.verify_settled(evidence)

    asyncio.run(checks())


@pytest.mark.parametrize("live_target", ["wide"], indirect=True)
def test_execution_and_run_time_in_same_profile(live_selects, evidence: Any) -> None:
    async def checks() -> None:
        async with live_selects() as new, asyncio.TaskGroup() as tasks:
            execution = new("execution_timeout", hold=_final)
            first = tasks.create_task(execution.run())
            await execution.observe(_active)
            execution.verify_pending(evidence)
            queued = new("run_timeout", hold=_final)
            second = tasks.create_task(queued.run())
            await queued.observe(_queued)
            queued.verify_pending(evidence)
            execution_result = await first
            execution_details = await execution.observe(_final)
            await queued.observe(_active)
            run_result = await second
            run_details = await queued.observe(_final)
            for query, result, info, reason, metric in (
                (
                    execution,
                    execution_result,
                    execution_details,
                    "execution time",
                    "execution_ms",
                ),
                (queued, run_result, run_details, "maximum time limit", "elapsed_ms"),
            ):
                assert result.query_result.error is not None
                evidence.check(
                    f"Time error of {query.key}",
                    "EXCEEDED_TIME_LIMIT",
                    result.query_result.error.error_name,
                )
                message = info["failureInfo"]["message"]
                assert reason in message.lower()
                evidence.record(**{f"{query.key}_reason": metric})
                final = query.save(result, info, evidence)
                assert final["overshoot"][metric] > 0
                assert query.deletes == []
                if query is queued:
                    assert final["queued_ms"] > RUN_MS - EXECUTION_MS
            execution.verify_settled(evidence)

    asyncio.run(checks())
