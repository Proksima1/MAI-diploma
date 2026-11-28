import asyncio
from uuid import UUID

import httpx
import pytest
from pydantic import StrictInt

from discovery.contracts import TableIdentity, TableVersion
from discovery.validator import CountRows, PinnedTable, ReadRows, TrinoValidator

ENDPOINT = "http://localhost:8080"
PAGE_ONE = f"{ENDPOINT}/v1/statement/next/1"
PAGE_TWO = f"{ENDPOINT}/v1/statement/next/2"
QUERY_ID = "20261212_000001_00001_test"
COLUMNS = [{"name": "label", "type": "varchar"}, {"name": "id", "type": "integer"}]
SOURCE = '"lakehouse"."demo"."fixture" FOR VERSION AS OF 17'
SNAPSHOT_ERROR = {
    "errorName": "INVALID_ARGUMENTS",
    "errorCode": 8,
    "errorType": "USER_ERROR",
    "message": "Iceberg snapshot ID does not exist: 17",
}


def _target(*, snapshot_id=17, **names):
    return PinnedTable(
        identity=TableIdentity(
            catalog_id="lakekeeper",
            table_uuid=UUID("17686c17-ac81-430d-ae82-ea62c8dc2d6c"),
        ),
        version=TableVersion[StrictInt].model_construct(
            metadata_location="s3://bucket/metadata/fixture.json",
            schema_id=2,
            partition_spec_id=1,
            ref="main",
            snapshot_id=snapshot_id,
        ),
        **({"catalog": "lakehouse", "schema": "demo", "table": "fixture"} | names),
    )


def _page(**values):
    return httpx.Response(200, json={"id": QUERY_ID, **values})


def _execute(action, handler, *, timeout_s=3):
    async def run():
        async with TrinoValidator(
            endpoint=ENDPOINT, transport=httpx.MockTransport(handler)
        ) as validator:
            return await validator.execute(action, timeout_s=timeout_s)

    return asyncio.run(run())


@pytest.mark.parametrize("action_kind", ["read", "count"])
def test_exact_pinned_sql_and_ordered_results(action_kind):
    target = _target()
    action: ReadRows | CountRows
    if action_kind == "read":
        action = ReadRows(target=target, columns=("label", "id"))
        sql = f'SELECT "label", "id" FROM {SOURCE} LIMIT 1001'
        columns = COLUMNS
        rows = [["beta", 2], ["alpha", 1]]
    else:
        action = CountRows(target=target)
        sql = f"SELECT count(*) FROM {SOURCE}"
        columns = [{"name": "_col0", "type": "bigint"}]
        rows = [[2]]

    requests = []

    def handle(request):
        requests.append((request.method, str(request.url)))
        if request.method == "POST":
            assert request.content.decode() == sql
            assert request.headers["X-Trino-User"] == "discovery_reader"
            assert request.headers["X-Trino-Catalog"] == "lakehouse"
            assert request.headers["X-Trino-Source"] == "discovery-validator"
            return _page(nextUri=PAGE_ONE, stats={"physicalInputBytes": 900})
        if str(request.url) == PAGE_ONE:
            return _page(columns=columns, data=rows[:-1], nextUri=PAGE_TWO)
        return _page(
            columns=columns,
            data=rows[-1:],
            stats={
                "state": "FINISHED",
                "physicalInputBytes": 0,
                "processedBytes": 41,
                "processedRows": 2,
                "cpuTimeMillis": 3,
                "wallTimeMillis": 4,
                "elapsedTimeMillis": 5,
            },
        )

    result = _execute(action, handle)
    assert requests == [
        ("POST", f"{ENDPOINT}/v1/statement"),
        ("GET", PAGE_ONE),
        ("GET", PAGE_TWO),
    ]
    assert result.status == "succeeded"
    assert result.query_id == QUERY_ID
    assert result.action == action
    assert result.rows == tuple(map(tuple, rows))
    assert tuple((column.name, column.type) for column in result.columns) == tuple(
        (column["name"], column["type"]) for column in columns
    )
    assert result.stats.final is True
    assert result.stats.state == "FINISHED"
    assert result.stats.physical_input_bytes == 0
    assert result.stats.processed_bytes == 41
    assert result.stats.processed_rows == 2
    assert result.stats.cpu_time_millis == 3
    assert result.stats.wall_time_millis == 4
    assert result.stats.elapsed_time_millis == 5
    assert result.cancel_state == "not_needed"


@pytest.mark.parametrize(
    ("target_options", "columns", "limit"),
    [
        ({"catalog": "other"}, ("id",), 1),
        ({"schema": 'de"mo'}, ("id",), 1),
        ({"table": "demo.fixture"}, ("id",), 1),
        ({"table": "fixture$snapshots"}, ("id",), 1),
        ({"table": "fixture\n"}, ("id",), 1),
        ({"table": "1fixture"}, ("id",), 1),
        ({}, ("first name",), 1),
        ({}, ("id", "id"), 1),
        ({}, (), 1),
        ({}, ("id",), 0),
        ({}, ("id",), 1001),
        ({}, ("id",), True),
        ({"snapshot_id": None}, ("id",), 1),
        ({"snapshot_id": 0}, ("id",), 1),
        ({"snapshot_id": 2**63}, ("id",), 1),
        ({"snapshot_id": True}, ("id",), 1),
    ],
)
def test_invalid_pins_projections_and_limits_send_no_http(
    target_options, columns, limit
):
    action = ReadRows(target=_target(**target_options), columns=columns, limit=limit)
    result = _execute(action, _unexpected_request)
    assert result.status == "invalid_request"
    assert result.rows == ()


def _unexpected_request(request):
    pytest.fail(f"unexpected HTTP request: {request.method} {request.url}")


class _DerivedCount(CountRows):
    pass


@pytest.mark.parametrize("action_kind", ["sql", "object", "subclass"])
def test_exact_action_types_are_required(action_kind):
    action: object
    if action_kind == "sql":
        action = "SELECT 1"
    elif action_kind == "object":
        action = object()
    else:
        action = _DerivedCount(target=_target())
    assert _execute(action, _unexpected_request).status == "invalid_request"


@pytest.mark.parametrize("timeout_s", [0.0, -1.0, float("inf"), float("nan")])
def test_invalid_timeout_sends_no_http(timeout_s):
    action = CountRows(target=_target())
    result = _execute(action, _unexpected_request, timeout_s=timeout_s)
    assert result.status == "invalid_request"


@pytest.mark.parametrize("terminal_stats", [None, {"processedBytes": 0}])
def test_terminal_stats_missing_scan_do_not_claim_intermediate_value_is_final(
    terminal_stats,
):
    def handle(request):
        if request.method == "POST":
            return _page(nextUri=PAGE_ONE, stats={"physicalInputBytes": 53})
        fields = {"stats": terminal_stats} if terminal_stats is not None else {}
        return _page(columns=COLUMNS, data=[["alpha", 1]], **fields)

    action = ReadRows(target=_target(), columns=("label", "id"), limit=1)
    result = _execute(action, handle)
    assert result.status == "succeeded"
    assert result.rows == (("alpha", 1),)
    if terminal_stats is None:
        assert result.stats.final is False
        assert result.stats.physical_input_bytes == 53
        assert result.stats.processed_bytes is None
    else:
        assert result.stats.final is True
        assert result.stats.physical_input_bytes is None
        assert result.stats.processed_bytes == 0


def test_active_read_above_row_limit_cancels_and_discards_all_rows():
    requests = []

    def handle(request):
        requests.append((request.method, str(request.url)))
        if request.method == "POST":
            assert (
                request.content.decode()
                == f'SELECT "label", "id" FROM {SOURCE} LIMIT 2'
            )
            return _page(columns=COLUMNS, data=[["alpha", 1]], nextUri=PAGE_ONE)
        if request.method == "GET":
            return _page(data=[["beta", 2]], nextUri=PAGE_TWO)
        return httpx.Response(204)

    action = ReadRows(target=_target(), columns=("label", "id"), limit=1)
    result = _execute(action, handle)
    assert result.status == "result_limit"
    assert result.rows == ()
    assert result.query_id == QUERY_ID
    assert result.cancel_state == "acknowledged"
    assert requests[-2:] == [("GET", PAGE_ONE), ("DELETE", PAGE_TWO)]
    assert len(requests) == 3


@pytest.mark.parametrize(
    "next_uri",
    [
        "http://other.example/v1/statement/1",
        f"{PAGE_ONE}#fragment",
        "http://user@localhost:8080/v1/statement/1",
    ],
)
def test_unsafe_next_uri_is_never_used(next_uri):
    def handle(request):
        assert request.method == "POST"
        return _page(nextUri=next_uri)

    result = _execute(CountRows(target=_target()), handle)
    assert result.status == "protocol_error"
    assert result.rows == ()


@pytest.mark.parametrize("code", [307, 400, 429, 502, 503, 504])
def test_http_failure_never_retries_or_follows_redirect(code):
    requests = []

    def handle(request):
        requests.append((request.method, str(request.url)))
        return httpx.Response(
            code, headers={"Location": "http://other.example"}, text="secret-body"
        )

    result = _execute(CountRows(target=_target()), handle)
    expected_statuses = {"transport_error", "query_failed"}
    if code == 307:
        expected_statuses.add("protocol_error")
    assert result.status in expected_statuses
    assert result.rows == ()
    assert result.error is not None
    assert "secret-body" not in repr(result.error)
    assert requests == [("POST", f"{ENDPOINT}/v1/statement")]


@pytest.mark.parametrize(
    "page_fields",
    [
        {"id": "other-query"},
        {"data": [["alpha"]]},
        {"columns": [{"name": "unexpected", "type": "varchar"}]},
    ],
)
def test_inconsistent_pages_discard_previously_received_rows(page_fields):
    def handle(request):
        if request.method == "POST":
            return _page(columns=COLUMNS, data=[["alpha", 1]], nextUri=PAGE_ONE)
        if request.method == "DELETE":
            return httpx.Response(204)
        return _page(**page_fields)

    action = ReadRows(target=_target(), columns=("label", "id"))
    result = _execute(action, handle)
    assert result.status == "protocol_error"
    assert result.rows == ()
    assert result.query_id == QUERY_ID


def test_malformed_json_is_protocol_error():
    result = _execute(
        CountRows(target=_target()), lambda _: httpx.Response(200, content=b"<html>")
    )
    assert result.status == "protocol_error"
    assert result.rows == ()


def test_inflight_transport_failure_preserves_query_identity_and_partial_stats():
    def handle(request):
        if request.method == "POST":
            return _page(nextUri=PAGE_ONE, stats={"physicalInputBytes": 27})
        if request.method == "DELETE":
            return httpx.Response(204)
        raise httpx.ReadError("secret-transport-detail", request=request)

    result = _execute(CountRows(target=_target()), handle)
    assert result.status == "transport_error"
    assert result.query_id == QUERY_ID
    assert result.stats.final is False
    assert result.stats.physical_input_bytes == 27
    assert "secret-transport-detail" not in repr(result.error)


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (SNAPSHOT_ERROR, "snapshot_unavailable"),
        (
            SNAPSHOT_ERROR | {"message": "Iceberg snapshot ID does not exists: 17"},
            "snapshot_unavailable",
        ),
        (
            SNAPSHOT_ERROR | {"message": "Iceberg snapshot ID does not exist: 170"},
            "query_failed",
        ),
        (
            SNAPSHOT_ERROR | {"message": "Unexpected invalid argument 17"},
            "query_failed",
        ),
        (SNAPSHOT_ERROR | {"errorName": "PERMISSION_DENIED"}, "query_failed"),
        (SNAPSHOT_ERROR | {"errorName": "ICEBERG_CATALOG_ERROR"}, "query_failed"),
    ],
)
def test_classifies_structured_snapshot_errors_narrowly(error, status):
    result = _execute(CountRows(target=_target()), lambda _: _page(error=error))
    assert result.status == status
    assert result.query_id == QUERY_ID
    assert result.rows == ()
    assert result.error is not None
    assert result.error.error_name == error["errorName"]
    assert result.error.error_code == error["errorCode"]
    assert result.error.error_type == error["errorType"]


def test_preexisting_cancellation_sends_no_http():
    async def run():
        cancellation = asyncio.Event()
        cancellation.set()
        async with TrinoValidator(
            endpoint=ENDPOINT, transport=httpx.MockTransport(_unexpected_request)
        ) as validator:
            return await validator.execute(
                CountRows(target=_target()), timeout_s=3, cancel=cancellation
            )

    result = asyncio.run(run())
    assert result.status == "cancelled"
    assert result.cancel_state == "not_needed"
    assert result.query_id is None


@pytest.mark.parametrize("external_task_cancel", [False, True])
def test_inflight_cancellation_stops_get_before_one_delete(external_task_cancel):
    async def run():
        get_started = asyncio.Event()
        get_stopped = asyncio.Event()
        cancellation = asyncio.Event()
        requests = []

        async def handle(request):
            requests.append((request.method, str(request.url)))
            if request.method == "POST":
                return _page(nextUri=PAGE_ONE, stats={"processedRows": 5})
            if request.method == "GET":
                get_started.set()
                try:
                    await asyncio.Future()
                finally:
                    get_stopped.set()
            assert get_stopped.is_set()
            return httpx.Response(204)

        async with TrinoValidator(
            endpoint=ENDPOINT, transport=httpx.MockTransport(handle)
        ) as validator:
            task = asyncio.create_task(
                validator.execute(
                    CountRows(target=_target()), timeout_s=3, cancel=cancellation
                )
            )
            await asyncio.wait_for(get_started.wait(), timeout=2)
            if external_task_cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                cancellation.set()
                result = await task
                assert result.status == "cancelled"
                assert result.cancel_state == "acknowledged"
                assert result.query_id == QUERY_ID
                assert result.stats.final is False
                assert result.stats.processed_rows == 5
        assert requests == [
            ("POST", f"{ENDPOINT}/v1/statement"),
            ("GET", PAGE_ONE),
            ("DELETE", PAGE_ONE),
        ]

    asyncio.run(run())


def test_deadline_spans_pages_and_bounds_cleanup():
    requests = []

    async def handle(request):
        requests.append((request.method, str(request.url)))
        if request.method == "POST":
            return _page(nextUri=PAGE_ONE)
        if request.method == "DELETE":
            await asyncio.Future()
        await asyncio.sleep(0.07)
        if str(request.url) == PAGE_ONE:
            return _page(nextUri=PAGE_TWO, stats={"processedRows": 2})
        return _page(columns=[{"name": "_col0", "type": "bigint"}], data=[[2]])

    async def run():
        async with TrinoValidator(
            endpoint=ENDPOINT, transport=httpx.MockTransport(handle)
        ) as validator:
            return await asyncio.wait_for(
                validator.execute(CountRows(target=_target()), timeout_s=0.12),
                timeout=1.8,
            )

    result = asyncio.run(run())
    assert result.status == "timed_out"
    assert result.cancel_state == "unconfirmed"
    assert result.query_id == QUERY_ID
    assert result.rows == ()
    assert requests == [
        ("POST", f"{ENDPOINT}/v1/statement"),
        ("GET", PAGE_ONE),
        ("GET", PAGE_TWO),
        ("DELETE", PAGE_TWO),
    ]


def test_timeout_before_first_response_has_no_query_handle_and_no_retry():
    requests = []

    async def handle(request):
        requests.append(request.method)
        await asyncio.Future()

    result = _execute(CountRows(target=_target()), handle, timeout_s=0.05)
    assert result.status == "timed_out"
    assert result.cancel_state == "unavailable"
    assert result.query_id is None
    assert requests == ["POST"]
