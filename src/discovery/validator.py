"""Bounded reads of pinned Iceberg snapshots through the Trino statement API."""

import asyncio
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from http import HTTPStatus
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self
from urllib.parse import urlsplit

import httpx
from pydantic import StrictInt

from discovery.contracts import TableIdentity, TableVersion
from discovery.db.budgets import (
    BudgetAdmission,
    BudgetOutcome,
    BudgetRepository,
    CostObservation,
    ExecutionAccounting,
    validate_budget_estimate,
)
from discovery.db.jobs import JobLease
from discovery.db.schema import BUDGET_DIMENSIONS

_MAX_ROWS = 1000
_MAX_SNAPSHOT_ID = 2**63 - 1
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_ERROR_TOKEN = re.compile(r"[A-Z][A-Z0-9_]{0,127}")
_QUERY_ID = re.compile(r"[A-Za-z0-9_-]+")
_TERMINAL_QUERY_STATES = ("FINISHED", "FAILED")
_COST_METRICS = ("physical_input_bytes", "cpu_ms", "wall_ms")
_DURATION = re.compile(r"([0-9]{1,24}(?:\.[0-9]{1,12})?)\s*(ns|us|ms|s|m|h|d)")
_MILLISECONDS = {
    "ns": Decimal("0.000001"),
    "us": Decimal("0.001"),
    "ms": Decimal(1),
    "s": Decimal(1000),
    "m": Decimal(60_000),
    "h": Decimal(3_600_000),
    "d": Decimal(86_400_000),
}
_DATA_SIZE = re.compile(r"([0-9]{1,24}(?:\.[0-9]{1,12})?)\s*(B|kB|MB|GB|TB|PB)")
_DATA_SIZE_UNITS = ("B", "kB", "MB", "GB", "TB", "PB")
_CLEANUP_TIMEOUT_S = 1.0
_QUERY_DETAILS_TIMEOUT_S = 2.0
_QUERY_DETAILS_POLL_S = 0.05
_COST_WRITE_TIMEOUT_S = 5.0

type QueryStatus = Literal[
    "succeeded",
    "invalid_request",
    "snapshot_unavailable",
    "query_failed",
    "transport_error",
    "protocol_error",
    "timed_out",
    "cancelled",
    "result_limit",
]
type CancelState = Literal["not_needed", "acknowledged", "unconfirmed", "unavailable"]
type JsonValue = (
    None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
)


@dataclass(frozen=True)
class PinnedTable:
    identity: TableIdentity
    version: TableVersion[StrictInt]
    catalog: str
    schema: str
    table: str


@dataclass(frozen=True)
class ReadRows:
    target: PinnedTable
    columns: tuple[str, ...]
    limit: int = _MAX_ROWS


@dataclass(frozen=True)
class CountRows:
    target: PinnedTable


type ReadAction = ReadRows | CountRows


@dataclass(frozen=True)
class QueryColumn:
    name: str
    type: str


@dataclass(frozen=True)
class QueryStats:
    physical_input_bytes: int | None = None
    processed_bytes: int | None = None
    processed_rows: int | None = None
    cpu_time_millis: int | None = None
    wall_time_millis: int | None = None
    elapsed_time_millis: int | None = None
    state: str | None = None
    final: bool = False


@dataclass(frozen=True)
class QueryError:
    detail: str
    error_name: str | None = None
    error_code: int | None = None
    error_type: str | None = None


@dataclass(frozen=True)
class QueryResult:
    status: QueryStatus
    action: ReadAction | object
    query_id: str | None = None
    columns: tuple[QueryColumn, ...] = ()
    rows: tuple[tuple[JsonValue, ...], ...] = ()
    stats: QueryStats = field(default_factory=QueryStats)
    cancel_state: CancelState = "not_needed"
    error: QueryError | None = None


@dataclass(frozen=True)
class ValidationLimits:
    scan_bytes: int
    execution_ms: int
    run_ms: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or value <= 0
            for value in (self.scan_bytes, self.execution_ms, self.run_ms)
        ):
            raise ValueError("Trino validation limits must be positive integers")
        if self.execution_ms > self.run_ms:
            raise ValueError("Trino execution limit cannot exceed the run limit")

    @classmethod
    def from_config(cls, path: Path | str) -> Self:
        """Load ceilings from the coordinator profile mounted by Compose."""
        scan_key = "query.max-scan-physical-bytes"
        execution_key = "query.max-execution-time"
        run_key = "query.max-run-time"
        keys = {scan_key, execution_key, run_key}
        properties = {}
        for line in Path(path).read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            key = key.strip()
            if key in keys:
                if key in properties:
                    raise ValueError(f"Duplicate Trino property: {key}")
                properties[key] = value.strip()

        missing = keys - properties.keys()
        if missing:
            raise ValueError(f"Missing Trino properties: {', '.join(sorted(missing))}")
        scan = _DATA_SIZE.fullmatch(properties[scan_key])
        execution = _duration_ms(properties[execution_key])
        run = _duration_ms(properties[run_key])
        if scan is None or execution is None or run is None:
            raise ValueError("Invalid Trino scan or time limit")
        scan_bytes = Decimal(scan[1]) * 1024 ** _DATA_SIZE_UNITS.index(scan[2])
        return cls(int(scan_bytes), execution, run)


@dataclass(frozen=True)
class BudgetedQueryResult:
    original_estimate: dict[str, int | None]
    effective_estimate: dict[str, int | None] | None
    admission: BudgetAdmission
    query_result: QueryResult | None = None


class _QueryFailure(Exception):
    def __init__(self, status: QueryStatus, error: QueryError) -> None:
        super().__init__(error.detail)
        self.status = status
        self.error = error


def _invalid_protocol(detail: str) -> _QueryFailure:
    return _QueryFailure("protocol_error", QueryError(detail))


def _is_identifier(name: object) -> bool:
    return type(name) is str and _IDENTIFIER.fullmatch(name) is not None


def _render_sql(action: ReadAction, catalog: str) -> str:
    if type(action) not in (ReadRows, CountRows):
        raise ValueError("Unsupported read action")

    target = action.target
    if (
        type(target) is not PinnedTable
        or not isinstance(target.identity, TableIdentity)
        or not isinstance(target.version, TableVersion)
    ):
        raise ValueError("Expected a pinned table")
    table_names = (target.catalog, target.schema, target.table)
    if target.catalog != catalog or not all(map(_is_identifier, table_names)):
        raise ValueError("Invalid or unconfigured SQL table identifier")

    snapshot_id = target.version.snapshot_id
    if type(snapshot_id) is not int or not 1 <= snapshot_id <= _MAX_SNAPSHOT_ID:
        raise ValueError("Expected a positive signed 64-bit snapshot ID")

    qualified_name = ".".join(f'"{name}"' for name in table_names)
    source = f"{qualified_name} FOR VERSION AS OF {snapshot_id}"
    if isinstance(action, CountRows):
        return f"SELECT count(*) FROM {source}"

    columns = action.columns
    if (
        type(columns) is not tuple
        or len(columns) == 0
        or not all(map(_is_identifier, columns))
        or len({column.lower() for column in columns}) != len(columns)
    ):
        raise ValueError("Expected distinct SQL column identifiers")
    if type(action.limit) is not int or not 1 <= action.limit <= _MAX_ROWS:
        raise ValueError("Read limit is outside the supported range")

    projection = ", ".join(f'"{name}"' for name in columns)
    return f"SELECT {projection} FROM {source} LIMIT {action.limit + 1}"


def _origin(url: httpx.URL) -> tuple[str, str, int | None]:
    default_port = {"http": 80, "https": 443}.get(url.scheme)
    return url.scheme, url.host, url.port if url.port is not None else default_port


def _decode_columns(raw_columns: object) -> tuple[QueryColumn, ...]:
    if not isinstance(raw_columns, list):
        raise _invalid_protocol("Invalid Trino result columns")
    columns = []
    for column in raw_columns:
        if not isinstance(column, dict):
            raise _invalid_protocol("Invalid Trino result column")
        name, column_type = column.get("name"), column.get("type")
        if not isinstance(name, str) or not isinstance(column_type, str):
            raise _invalid_protocol("Invalid Trino result column name or type")
        columns.append(QueryColumn(name, column_type))
    return tuple(columns)


def _decode_stats(raw_stats: object, *, final: bool) -> QueryStats:
    if not isinstance(raw_stats, dict):
        raise _invalid_protocol("Invalid Trino query statistics")

    def read_metric(name: str) -> int | None:
        metric = raw_stats.get(name)
        if metric is not None and (type(metric) is not int or metric < 0):
            raise _invalid_protocol("Invalid Trino query metric")
        return metric

    state = raw_stats.get("state")
    if state is not None and not isinstance(state, str):
        raise _invalid_protocol("Invalid Trino query state")
    return QueryStats(
        physical_input_bytes=read_metric("physicalInputBytes"),
        processed_bytes=read_metric("processedBytes"),
        processed_rows=read_metric("processedRows"),
        cpu_time_millis=read_metric("cpuTimeMillis"),
        wall_time_millis=read_metric("wallTimeMillis"),
        elapsed_time_millis=read_metric("elapsedTimeMillis"),
        state=state,
        final=final,
    )


def _exact_bytes(value: object) -> int | None:
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str):
        match = re.fullmatch(r"([0-9]{1,20})\s*B?", value)
        if match is not None:
            return int(match[1])
    return None


def _duration_ms(value: object) -> int | None:
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str):
        match = _DURATION.fullmatch(value)
        if match is not None:
            millis = Decimal(match[1]) * _MILLISECONDS[match[2]]
            return int(millis.to_integral_value(rounding=ROUND_HALF_UP))
    return None


def _query_cost_metrics(stats: QueryStats) -> dict[str, int | None]:
    return dict(
        zip(
            _COST_METRICS,
            (stats.physical_input_bytes, stats.cpu_time_millis, stats.wall_time_millis),
            strict=True,
        )
    )


def _query_details_cost(
    raw: dict[str, Any],
) -> tuple[bool, bool, dict[str, int | None]]:
    terminal = raw.get("state") in _TERMINAL_QUERY_STATES
    final = terminal and raw.get("finalQueryInfo") is True
    stats = raw.get("queryStats")
    if not isinstance(stats, dict):
        return terminal, final, {}
    return (
        terminal,
        final,
        {
            "physical_input_bytes": _exact_bytes(stats.get("physicalInputDataSize")),
            "cpu_ms": _duration_ms(stats.get("totalCpuTime")),
            "wall_ms": _duration_ms(stats.get("totalScheduledTime")),
        },
    )


def _decode_query_error(raw_error: object, snapshot_id: int) -> _QueryFailure:
    if not isinstance(raw_error, dict):
        raise _invalid_protocol("Invalid Trino query error")
    message = raw_error.get("message")
    if not isinstance(message, str):
        raise _invalid_protocol("Invalid Trino query error message")
    name = raw_error.get("errorName")
    code = raw_error.get("errorCode")
    error_type = raw_error.get("errorType")
    missing_snapshot = (
        name in ("INVALID_ARGUMENTS", "ICEBERG_INVALID_SNAPSHOT_ID")
        and re.search(
            rf"\b(?:snapshot(?: id)?\s*[:=]?\s*{snapshot_id}\b\s+"
            r"(?:does not exists?|was not found|not found)|"
            rf"snapshot(?: id)? (?:does not exists?|was not found|not found)\s*:\s*{snapshot_id}\b|"
            rf"(?:unknown|invalid) snapshot(?: id)?\s*[:=]?\s*{snapshot_id}\b)",
            message,
            re.IGNORECASE,
        )
        is not None
    )
    return _QueryFailure(
        "snapshot_unavailable" if missing_snapshot else "query_failed",
        QueryError(
            detail="Pinned snapshot is unavailable"
            if missing_snapshot
            else "Trino query failed",
            error_name=name
            if isinstance(name, str) and _ERROR_TOKEN.fullmatch(name)
            else None,
            error_code=code if type(code) is int and 0 <= code <= 2**31 - 1 else None,
            error_type=(
                error_type
                if isinstance(error_type, str) and _ERROR_TOKEN.fullmatch(error_type)
                else None
            ),
        ),
    )


@dataclass
class _QueryState:
    action: ReadAction
    query_id: str | None = None
    next_uri: httpx.URL | None = None
    columns: tuple[QueryColumn, ...] | None = None
    rows: list[tuple[JsonValue, ...]] = field(default_factory=list)
    stats: QueryStats = field(default_factory=QueryStats)
    submitted: bool = False
    terminal: bool = False
    accounting: ExecutionAccounting | None = None
    lower_bound: dict[str, int] = field(default_factory=dict)

    def consume_page(self, page: object, endpoint: httpx.URL) -> None:
        if not isinstance(page, dict):
            raise _invalid_protocol("Expected a Trino statement page")
        query_id = page.get("id")
        if not isinstance(query_id, str) or query_id == "":
            raise _invalid_protocol("Missing Trino query ID")
        if self.query_id is not None and query_id != self.query_id:
            raise _invalid_protocol("Trino query ID changed while fetching results")
        if self.query_id is None and self.accounting is not None:
            self.accounting.repository.bind_query(
                self.accounting.reservation_id, query_id
            )
        self.query_id = query_id

        next_uri = page.get("nextUri")
        if next_uri is not None:
            self.next_uri = self._validate_next_uri(next_uri, endpoint)
        self.terminal = next_uri is None or page.get("error") is not None
        if self.terminal:
            self.next_uri = None

        raw_stats = page.get("stats")
        if raw_stats is not None:
            self.stats = _decode_stats(raw_stats, final=self.terminal)
            if self.accounting is not None:
                self.observe_lower_bound(_query_cost_metrics(self.stats))
        if page.get("error") is not None:
            raise _decode_query_error(
                page["error"], self.action.target.version.snapshot_id
            )

        raw_columns = page.get("columns")
        if raw_columns is not None:
            columns = _decode_columns(raw_columns)
            width = len(self.action.columns) if isinstance(self.action, ReadRows) else 1
            if len(columns) != width or (
                self.columns is not None and columns != self.columns
            ):
                raise _invalid_protocol("Unexpected Trino result schema")
            self.columns = columns

        raw_rows = page.get("data", [])
        if not isinstance(raw_rows, list):
            raise _invalid_protocol("Invalid Trino result data")
        self._append_rows(raw_rows)
        if self.terminal:
            self._validate_final_result()

    def observe_lower_bound(self, metrics: dict[str, int | None]) -> None:
        for key, value in metrics.items():
            if value is not None:
                self.lower_bound[key] = max(value, self.lower_bound.get(key, 0))

    @staticmethod
    def _validate_next_uri(raw_uri: object, endpoint: httpx.URL) -> httpx.URL:
        if not isinstance(raw_uri, str):
            raise _invalid_protocol("Invalid Trino next URI")
        try:
            uri = httpx.URL(raw_uri)
            has_userinfo = "@" in urlsplit(raw_uri).netloc
        except (httpx.InvalidURL, ValueError):
            raise _invalid_protocol("Invalid Trino next URI") from None
        if (
            not uri.is_absolute_url
            or _origin(uri) != _origin(endpoint)
            or has_userinfo
            or len(uri.userinfo) > 0
            or "#" in raw_uri
        ):
            raise _invalid_protocol("Trino next URI must match the coordinator origin")
        return uri

    def _append_rows(self, raw_rows: list[Any]) -> None:
        for row in raw_rows:
            if (
                self.columns is None
                or not isinstance(row, list)
                or len(row) != len(self.columns)
            ):
                raise _invalid_protocol("Unexpected Trino result row width")
            if (
                isinstance(self.action, ReadRows)
                and len(self.rows) >= self.action.limit
            ):
                raise _QueryFailure(
                    "result_limit", QueryError("Trino result exceeds the read limit")
                )
            if isinstance(self.action, CountRows) and len(self.rows) == 1:
                raise _invalid_protocol("Trino count returned multiple rows")
            self.rows.append(tuple(row))

    def _validate_final_result(self) -> None:
        if self.columns is None:
            raise _invalid_protocol("Missing Trino result schema")
        if isinstance(self.action, CountRows) and (
            len(self.rows) != 1
            or type(self.rows[0][0]) is not int
            or self.rows[0][0] < 0
        ):
            raise _invalid_protocol("Trino count must return one nonnegative integer")

    def result(
        self,
        status: QueryStatus,
        *,
        error: QueryError | None = None,
        cancel_state: CancelState = "not_needed",
    ) -> QueryResult:
        return QueryResult(
            status=status,
            action=self.action,
            query_id=self.query_id,
            columns=self.columns if self.columns is not None else (),
            rows=tuple(self.rows) if status == "succeeded" else (),
            stats=self.stats,
            cancel_state=cancel_state,
            error=error,
        )


class TrinoValidator:
    """Execute snapshot reads with an overall deadline and bounded cleanup."""

    def __init__(
        self,
        *,
        endpoint: str,
        catalog: str = "lakehouse",
        user: str = "discovery_reader",
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not isinstance(endpoint, str):
            raise ValueError("Invalid Trino coordinator endpoint")  # noqa: TRY004
        try:
            url = httpx.URL(endpoint)
            has_userinfo = "@" in urlsplit(endpoint).netloc
        except (httpx.InvalidURL, ValueError):
            raise ValueError("Invalid Trino coordinator endpoint") from None
        if (
            not url.is_absolute_url
            or url.scheme not in ("http", "https")
            or has_userinfo
            or len(url.userinfo) > 0
            or url.path != "/"
            or "?" in endpoint
            or "#" in endpoint
        ):
            raise ValueError("Expected a Trino HTTP(S) coordinator origin")
        if not _is_identifier(catalog):
            raise ValueError("Invalid Trino catalog")
        if not isinstance(user, str) or re.fullmatch(r"[!-~]+", user) is None:
            raise ValueError("Invalid Trino user")
        self._endpoint = url
        self._statement_uri = url.copy_with(path="/v1/statement")
        self._catalog = catalog
        self._headers = {
            "X-Trino-User": user,
            "X-Trino-Catalog": catalog,
            "X-Trino-Source": "discovery-validator",
        }
        self._client = httpx.AsyncClient(
            transport=transport,
            follow_redirects=False,
            timeout=None,
            trust_env=False,
        )

    async def __aenter__(self) -> Self:
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._client.__aexit__(exc_type, exc, traceback)

    async def execute(
        self,
        action: ReadAction,
        *,
        timeout_s: float,
        cancel: asyncio.Event | None = None,
        accounting: ExecutionAccounting | None = None,
    ) -> QueryResult:
        state = _QueryState(action, accounting=accounting)
        if accounting is not None:
            accounting.begin("trino", "SELECT")
        try:
            result = await self._execute_query(action, state, timeout_s, cancel)
            observation = (
                await self._observe_query_cost(state, result)
                if accounting is not None
                else None
            )
        except asyncio.CancelledError as cancelled:
            try:
                cancel_state = await self._cancel_query(state)
                if accounting is not None:
                    observation = await self._observe_query_cost(
                        state, state.result("cancelled", cancel_state=cancel_state)
                    )
                    await self._persist_query_cost(accounting, observation)
            except Exception as error:
                raise cancelled from error
            raise
        if accounting is not None and observation is not None:
            await self._persist_query_cost(accounting, observation)
        return result

    async def execute_budgeted(
        self,
        action: ReadAction,
        *,
        repository: BudgetRepository,
        action_key: str,
        warehouse: str,
        domain: str,
        estimate: Mapping[str, int | None],
        lease: JobLease,
        limits: ValidationLimits,
        timeout_s: float,
        cancel: asyncio.Event | None = None,
    ) -> BudgetedQueryResult:
        """Reserve the configured Trino ceilings for one accounted SELECT."""
        original = dict(estimate)
        validate_budget_estimate(original)
        repository.require_active_lease(lease)

        scan, wall = original["physical_input_bytes"], original["wall_ms"]
        if any(value is None for value in original.values()):
            admission = repository.reserve(
                action_key, warehouse, domain, "trino", original
            )
            return BudgetedQueryResult(original, None, admission)
        if (scan is not None and scan > limits.scan_bytes) or (
            wall is not None and wall > limits.run_ms
        ):
            admission = BudgetAdmission(
                "deferred", original, "trino", reason="estimate_above_limit"
            )
            return BudgetedQueryResult(original, None, admission)

        effective = dict(
            original,
            physical_input_bytes=limits.scan_bytes,
            wall_ms=limits.run_ms,
            query_count=1,
            concurrency=1,
        )
        admission = repository.reserve(
            action_key, warehouse, domain, "trino", effective
        )
        if admission.status == "deferred":
            return BudgetedQueryResult(original, effective, admission)
        if admission.reservation_id is None:
            raise ValueError("Reserved admission requires a reservation ID")
        query_result = await self.execute(
            action,
            timeout_s=timeout_s,
            cancel=cancel,
            accounting=ExecutionAccounting(
                repository, admission.reservation_id, lease.job.id, lease.attempt_no
            ),
        )
        return BudgetedQueryResult(original, effective, admission, query_result)

    async def _execute_query(
        self,
        action: ReadAction,
        state: _QueryState,
        timeout_s: float,
        cancel: asyncio.Event | None,
    ) -> QueryResult:
        try:
            sql = _render_sql(action, self._catalog)
            if (
                type(timeout_s) not in (float, int)
                or timeout_s <= 0
                or not math.isfinite(timeout_s)
            ):
                raise ValueError("Expected a finite positive timeout")
        except OverflowError:
            return QueryResult(
                "invalid_request", action, error=QueryError("Timeout is too large")
            )
        except ValueError as error:
            return QueryResult("invalid_request", action, error=QueryError(str(error)))

        deadline = asyncio.get_running_loop().time() + timeout_s
        try:
            async with asyncio.timeout_at(deadline):
                await self._fetch_pages(sql, state, deadline, cancel)
        except TimeoutError:
            cancel_state = await self._cancel_query(state)
            return state.result(
                "timed_out",
                cancel_state=cancel_state,
                error=QueryError("Query deadline elapsed"),
            )
        except _QueryFailure as failure:
            cancel_state = await self._cancel_query(state)
            return state.result(
                failure.status, error=failure.error, cancel_state=cancel_state
            )
        return state.result("succeeded")

    async def _fetch_pages(
        self,
        sql: str,
        state: _QueryState,
        deadline: float,
        cancel: asyncio.Event | None,
    ) -> None:
        self._check_read_budget(deadline, cancel)
        request = self._client.build_request(
            "POST",
            self._statement_uri,
            headers=self._headers,
            content=sql.encode("ascii"),
        )
        state.submitted = True
        while True:
            try:
                response = await self._send_request(request, cancel)
            except _QueryFailure as failure:
                if (
                    request.method == "POST"
                    and failure.__cause__ is not None
                    and isinstance(
                        failure.__cause__,
                        (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout),
                    )
                ):
                    state.submitted = False
                raise
            if response.status_code != HTTPStatus.OK:
                raise _QueryFailure(
                    "transport_error",
                    QueryError(f"Trino returned HTTP {response.status_code}"),
                )
            try:
                page = response.json()
            except ValueError:
                raise _invalid_protocol("Invalid Trino statement JSON") from None
            try:
                state.consume_page(page, self._endpoint)
            except _QueryFailure:
                self._check_read_budget(deadline, cancel=None)
                raise
            self._check_read_budget(deadline, cancel=None)
            if state.next_uri is None:
                return
            self._check_read_budget(deadline, cancel)
            request = self._client.build_request(
                "GET", state.next_uri, headers=self._headers
            )

    async def _send_request(
        self,
        request: httpx.Request,
        cancel: asyncio.Event | None,
    ) -> httpx.Response:
        try:
            if cancel is None:
                return await self._client.send(request)
            async with asyncio.TaskGroup() as tasks:
                pending_response = tasks.create_task(self._request_outcome(request))
                pending_cancel = tasks.create_task(cancel.wait())
                outcome: httpx.Response | httpx.HTTPError | _QueryFailure
                try:
                    await asyncio.wait(
                        (pending_response, pending_cancel),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if pending_response.done():
                        outcome = pending_response.result()
                    else:
                        outcome = _QueryFailure(
                            "cancelled", QueryError("Query cancelled")
                        )
                finally:
                    pending_response.cancel()
                    pending_cancel.cancel()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        except httpx.HTTPError as error:
            raise _QueryFailure(
                "transport_error", QueryError("Trino HTTP request failed")
            ) from error

    async def _request_outcome(
        self, request: httpx.Request
    ) -> httpx.Response | httpx.HTTPError:
        try:
            return await self._client.send(request)
        except httpx.HTTPError as error:
            return error

    @staticmethod
    def _check_read_budget(deadline: float, cancel: asyncio.Event | None) -> None:
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError
        if cancel is not None and cancel.is_set():
            raise _QueryFailure("cancelled", QueryError("Query cancelled"))

    async def _cancel_query(self, state: _QueryState) -> CancelState:
        if state.terminal or not state.submitted:
            return "not_needed"
        if state.next_uri is None:
            return "unavailable"
        try:
            async with asyncio.timeout(_CLEANUP_TIMEOUT_S):
                async with self._client.stream(
                    "DELETE", state.next_uri, headers=self._headers
                ) as response:
                    return "acknowledged" if response.is_success else "unconfirmed"
        except (TimeoutError, httpx.HTTPError):
            return "unconfirmed"

    async def _read_query_details(
        self, state: _QueryState, *, wait_for_final: bool
    ) -> tuple[bool, dict[str, int | None]]:
        query_id = state.query_id
        if query_id is None or _QUERY_ID.fullmatch(query_id) is None:
            return False, {}
        url = self._endpoint.copy_with(path=f"/v1/query/{query_id}")
        terminal = False
        try:
            async with asyncio.timeout(_QUERY_DETAILS_TIMEOUT_S):
                while True:
                    response = await self._client.get(url, headers=self._headers)
                    if response.status_code != HTTPStatus.OK:
                        break
                    raw = response.json()
                    if not isinstance(raw, dict) or raw.get("queryId") != query_id:
                        break
                    detail_terminal, final, metrics = _query_details_cost(raw)
                    terminal = terminal or detail_terminal
                    state.observe_lower_bound(metrics)
                    if final:
                        return terminal, metrics
                    if not wait_for_final:
                        break
                    await asyncio.sleep(_QUERY_DETAILS_POLL_S)
        except (TimeoutError, httpx.HTTPError, ValueError):
            pass
        return terminal, {}

    async def _observe_query_cost(
        self, state: _QueryState, result: QueryResult
    ) -> CostObservation:
        outcome: BudgetOutcome = "failed"
        actual: dict[str, int | None] = dict.fromkeys(BUDGET_DIMENSIONS, 0)
        terminal = True
        reason = None
        if not state.submitted:
            outcome = "not_started"
        else:
            if result.status == "succeeded":
                outcome = "success"
            elif result.status in ("cancelled", "timed_out"):
                outcome = result.status
            terminal = state.terminal or result.cancel_state == "acknowledged"
            actual["query_count"] = 1 if state.query_id is not None else None
            metrics = _query_cost_metrics(state.stats)
            actual.update(
                metrics if state.stats.final else dict.fromkeys(_COST_METRICS)
            )
            if state.query_id is None:
                reason = "trino_submission_unconfirmed"
            elif any(actual[key] is None for key in _COST_METRICS):
                detail_terminal, final_metrics = await self._read_query_details(
                    state, wait_for_final=result.cancel_state == "acknowledged"
                )
                terminal = terminal or detail_terminal
                actual.update(
                    {
                        key: value
                        for key, value in final_metrics.items()
                        if value is not None
                    }
                )
                if any(actual[key] is None for key in _COST_METRICS):
                    reason = "trino_final_metrics_unavailable"
        return CostObservation(
            revision=1,
            actual=actual,
            outcome=outcome,
            terminal=terminal,
            incomplete_reason=reason,
            lower_bound=state.lower_bound,
        )

    @staticmethod
    async def _persist_query_cost(
        accounting: ExecutionAccounting, observation: CostObservation
    ) -> None:
        async def persist() -> None:
            async with asyncio.timeout(_COST_WRITE_TIMEOUT_S):
                await asyncio.to_thread(accounting.record, observation)

        # Once the observation has been handed off, cancellation must not race a
        # second payload against the same revision.
        write = asyncio.create_task(persist())
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError as cancelled:
            try:
                await asyncio.shield(write)
            except Exception as error:
                raise cancelled from error
            raise
