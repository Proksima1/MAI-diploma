"""Bounded reads of pinned Iceberg snapshots through the Trino statement API."""

import asyncio
import math
import re
from dataclasses import dataclass, field
from http import HTTPStatus
from types import TracebackType
from typing import Any, Literal, Self
from urllib.parse import urlsplit

import httpx
from pydantic import StrictInt

from discovery.contracts import TableIdentity, TableVersion

_MAX_ROWS = 1000
_MAX_SNAPSHOT_ID = 2**63 - 1
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_ERROR_TOKEN = re.compile(r"[A-Z][A-Z0-9_]{0,127}")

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

    def consume_page(self, page: object, endpoint: httpx.URL) -> None:
        if not isinstance(page, dict):
            raise _invalid_protocol("Expected a Trino statement page")
        query_id = page.get("id")
        if not isinstance(query_id, str) or query_id == "":
            raise _invalid_protocol("Missing Trino query ID")
        if self.query_id is not None and query_id != self.query_id:
            raise _invalid_protocol("Trino query ID changed while fetching results")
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

        state = _QueryState(action)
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
        except asyncio.CancelledError:
            await self._cancel_query(state)
            raise

        return state.result("succeeded")

    async def _fetch_pages(
        self,
        sql: str,
        state: _QueryState,
        deadline: float,
        cancel: asyncio.Event | None,
    ) -> None:
        self._check_read_budget(deadline, cancel)
        state.submitted = True
        request = self._client.build_request(
            "POST",
            self._statement_uri,
            headers=self._headers,
            content=sql.encode("ascii"),
        )
        while True:
            response = await self._send_request(request, cancel)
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
            request = self._client.build_request("GET", state.next_uri)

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
        except httpx.HTTPError:
            raise _QueryFailure(
                "transport_error", QueryError("Trino HTTP request failed")
            ) from None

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
            cleanup_timeout_s = 1.0
            async with asyncio.timeout(cleanup_timeout_s):
                async with self._client.stream("DELETE", state.next_uri) as response:
                    return "acknowledged" if response.is_success else "unconfirmed"
        except (TimeoutError, httpx.HTTPError):
            return "unconfirmed"
