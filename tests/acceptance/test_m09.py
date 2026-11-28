import asyncio
import os
from contextlib import closing
from dataclasses import dataclass
from uuid import uuid4

import httpx
import pytest
from pydantic import StrictInt

from discovery.contracts import TableIdentity, TableVersion
from discovery.validator import CountRows, PinnedTable, ReadRows, TrinoValidator

ENDPOINT = "http://localhost:8080"
REST_CATALOG_URL = "http://localhost:8181/catalog"
CATALOG = "lakehouse"
SCHEMA = "demo"
WRITER = "fixture_writer"
READER = "discovery_reader"
S1_ROWS = ((1, "alpha"), (2, "beta"))
S2_ROWS = (*S1_ROWS, (2, "beta"), (3, "gamma"))


@dataclass(frozen=True)
class SnapshotFixture:
    table_name: tuple[str, str]
    iceberg_catalog: object
    first: PinnedTable
    second: PinnedTable
    synthetic: PinnedTable


def _pin(table, table_name, snapshot_id):
    schema, name = table_name
    return PinnedTable(
        identity=TableIdentity(
            catalog_id=CATALOG, table_uuid=table.metadata.table_uuid
        ),
        version=TableVersion[StrictInt](
            metadata_location=table.metadata_location,
            schema_id=table.metadata.current_schema_id,
            partition_spec_id=table.metadata.default_spec_id,
            ref="main",
            snapshot_id=snapshot_id,
        ),
        catalog=CATALOG,
        schema=schema,
        table=name,
    )


@pytest.fixture
def snapshot_fixture(evidence):
    assert os.getenv("DISCOVERY_ACCEPTANCE") == "1", (
        "M09 requires DISCOVERY_ACCEPTANCE=1 and a running, bootstrapped M06 stack"
    )

    import trino
    from pyiceberg.catalog import load_catalog

    iceberg_catalog = load_catalog(
        "discovery", type="rest", uri=REST_CATALOG_URL, warehouse="discovery"
    )
    table_name = (SCHEMA, f"m09_{uuid4().hex}")
    qualified_name = ".".join((CATALOG, *table_name))
    evidence.record(
        trino_endpoint=ENDPOINT,
        rest_catalog_endpoint=REST_CATALOG_URL,
        sql_users=[WRITER, READER],
        fixture_identities=[qualified_name],
    )

    with closing(
        trino.dbapi.connect(
            host="localhost", port=8080, user=WRITER, request_timeout=10, max_attempts=1
        )
    ) as connection:
        writer = connection.cursor()
        trino_version = writer.execute("SELECT version()").fetchall()
        evidence.record(trino_version=trino_version)
        evidence.check("Trino SQL version", [["483"]], trino_version)
        writer.execute(
            f"CREATE TABLE {qualified_name} WITH (format = 'PARQUET', format_version = 2) AS "
            "SELECT id, CAST(label AS VARCHAR) AS label "
            "FROM (VALUES (2, 'beta'), (1, 'alpha')) AS s1(id, label)"
        ).fetchall()
        try:
            table = iceberg_catalog.load_table(table_name)
            evidence.check("Iceberg format version", 2, table.metadata.format_version)
            first_snapshot = table.current_snapshot()
            assert first_snapshot is not None
            first = _pin(table, table_name, first_snapshot.snapshot_id)

            writer.execute(
                f"INSERT INTO {qualified_name} VALUES (2, 'beta'), (3, 'gamma')"
            ).fetchall()
            table.refresh()
            second_snapshot = table.current_snapshot()
            assert second_snapshot is not None
            evidence.check(
                "S2 parent is S1",
                first_snapshot.snapshot_id,
                second_snapshot.parent_snapshot_id,
            )
            evidence.check(
                "S1 and S2 in catalog history",
                sorted([first_snapshot.snapshot_id, second_snapshot.snapshot_id]),
                sorted(snapshot.snapshot_id for snapshot in table.snapshots()),
            )
            second = _pin(table, table_name, second_snapshot.snapshot_id)
            missing_snapshot_id = 2**63 - 1
            while table.snapshot_by_id(missing_snapshot_id) is not None:
                missing_snapshot_id -= 1
            synthetic = _pin(table, table_name, missing_snapshot_id)
            evidence.record(
                table_uuid=str(first.identity.table_uuid),
                snapshot_ids=[first.version.snapshot_id, second.version.snapshot_id],
                synthetic_snapshot_id=missing_snapshot_id,
            )
            yield SnapshotFixture(table_name, iceberg_catalog, first, second, synthetic)
        finally:
            writer.execute(f"DROP TABLE IF EXISTS {qualified_name}").fetchall()


def _record_result(evidence, label, result):
    stats = result.stats
    evidence.record(
        **{
            label: {
                "status": result.status,
                "query_id": result.query_id,
                "rows": result.rows,
                "cancel_state": result.cancel_state,
                "error_name": result.error.error_name
                if result.error is not None
                else None,
                "stats": {
                    "final": stats.final,
                    "state": stats.state,
                    "physical_input_bytes": stats.physical_input_bytes,
                    "processed_bytes": stats.processed_bytes,
                    "processed_rows": stats.processed_rows,
                    "cpu_time_millis": stats.cpu_time_millis,
                    "wall_time_millis": stats.wall_time_millis,
                    "elapsed_time_millis": stats.elapsed_time_millis,
                }
                if stats is not None
                else None,
            }
        }
    )


def _check_success(evidence, label, result, expected_rows):
    _record_result(evidence, label, result)
    evidence.check(f"{label} status", "succeeded", result.status)
    evidence.check(
        f"{label} exact row multiset", expected_rows, tuple(sorted(result.rows))
    )
    evidence.check(f"{label} has query ID", True, bool(result.query_id))
    evidence.check(f"{label} final statistics", True, result.stats.final)
    evidence.check(f"{label} terminal state", "FINISHED", result.stats.state)
    for unit, value in (
        ("physical input bytes", result.stats.physical_input_bytes),
        ("CPU milliseconds", result.stats.cpu_time_millis),
        ("wall milliseconds", result.stats.wall_time_millis),
        ("elapsed milliseconds", result.stats.elapsed_time_millis),
    ):
        evidence.check(
            f"{label} reports {unit}", True, type(value) is int and value >= 0
        )


def test_reads_appended_snapshots_and_rejects_expired_snapshot(
    snapshot_fixture, evidence
):
    fixture = snapshot_fixture

    async def read_before_expiry():
        async with TrinoValidator(endpoint=ENDPOINT) as validator:
            first = await validator.execute(
                ReadRows(target=fixture.first, columns=("id", "label")), timeout_s=20
            )
            second = await validator.execute(
                ReadRows(target=fixture.second, columns=("id", "label")), timeout_s=20
            )
            count = await validator.execute(
                CountRows(target=fixture.second), timeout_s=20
            )
        return first, second, count

    first, second, count = asyncio.run(read_before_expiry())
    _check_success(evidence, "read_s1", first, S1_ROWS)
    _check_success(evidence, "read_s2", second, S2_ROWS)
    _check_success(evidence, "count_s2", count, ((len(S2_ROWS),),))
    evidence.check(
        "distinct initial query IDs",
        3,
        len({first.query_id, second.query_id, count.query_id}),
    )

    table = fixture.iceberg_catalog.load_table(fixture.table_name)
    table.maintenance.expire_snapshots().by_id(
        fixture.first.version.snapshot_id
    ).commit()
    table.refresh()
    evidence.check(
        "only S2 remains in catalog history after expiring S1",
        [fixture.second.version.snapshot_id],
        [snapshot.snapshot_id for snapshot in table.snapshots()],
    )

    async def read_after_expiry():
        async with TrinoValidator(endpoint=ENDPOINT) as validator:
            for label, target in (
                ("expired_s1", fixture.first),
                ("synthetic_pin", fixture.synthetic),
            ):
                outcome = await validator.execute(
                    ReadRows(target=target, columns=("id", "label")), timeout_s=20
                )
                _record_result(evidence, label, outcome)
                evidence.check(
                    f"{label} status", "snapshot_unavailable", outcome.status
                )
                evidence.check(f"{label} rows", (), outcome.rows)
                evidence.check(f"{label} has query ID", True, bool(outcome.query_id))
                assert outcome.error is not None
                assert outcome.error.error_name is not None
            surviving = await validator.execute(
                ReadRows(target=fixture.second, columns=("id", "label")), timeout_s=20
            )
            _check_success(evidence, "read_s2_after_expiry", surviving, S2_ROWS)

    asyncio.run(read_after_expiry())


@pytest.mark.parametrize("interruption", ["cancelled", "timed_out"])
def test_interrupts_live_query_and_coordinator_confirms_stop(
    snapshot_fixture, evidence, interruption
):
    target = snapshot_fixture.second

    async def run():
        cancellation = asyncio.Event()
        query_id = None
        stop_uri = None
        delete_attempts = []
        headers = {"X-Trino-User": READER}

        async with httpx.AsyncClient(
            base_url=ENDPOINT, timeout=5, follow_redirects=False
        ) as coordinator:

            async def query_info():
                response = await coordinator.get(
                    f"/v1/query/{query_id}", headers=headers
                )
                response.raise_for_status()
                return response.json()

            async def forward(request):
                nonlocal query_id, stop_uri
                if request.method == "GET" and "/queued/" not in request.url.path:
                    stop_uri = str(request.url)
                    if interruption == "cancelled":
                        cancellation.set()
                    await asyncio.Future()
                if request.method == "DELETE":
                    before = await query_info()
                    response = await coordinator.send(request)
                    delete_attempts.append(
                        (str(request.url), response.status_code, before["state"])
                    )
                    return response
                response = await coordinator.send(request)
                if request.method == "POST":
                    payload = response.json()
                    query_id = payload["id"]
                    assert payload.get("nextUri") is not None
                return response

            async with TrinoValidator(
                endpoint=ENDPOINT, transport=httpx.MockTransport(forward)
            ) as validator:
                outcome = await validator.execute(
                    ReadRows(target=target, columns=("id", "label")),
                    timeout_s=3 if interruption == "timed_out" else 15,
                    cancel=cancellation,
                )
            _record_result(evidence, interruption, outcome)
            evidence.record(
                delete_attempts=[
                    {"http_status": status, "state_before_delete": state}
                    for _, status, state in delete_attempts
                ]
            )
            evidence.check("interruption status", interruption, outcome.status)
            evidence.check(
                "live DELETE acknowledged", "acknowledged", outcome.cancel_state
            )
            evidence.check("interrupted query emitted no rows", (), outcome.rows)
            assert query_id is not None
            evidence.check("same query ID as real POST", query_id, outcome.query_id)
            assert stop_uri is not None and query_id in stop_uri
            evidence.check("one live DELETE", 1, len(delete_attempts))
            delete_uri, http_status, state_before_delete = delete_attempts[0]
            evidence.check(
                "DELETE uses the last executing URI", True, stop_uri == delete_uri
            )
            evidence.check(
                "coordinator responded 2xx to DELETE", True, 200 <= http_status < 300
            )
            evidence.check(
                "query was in flight immediately before DELETE",
                True,
                state_before_delete not in {"FAILED", "FINISHED"},
            )

            async with asyncio.timeout(5):
                state = await query_info()
                while state["state"] not in {"FAILED", "FINISHED"}:
                    await asyncio.sleep(0.1)
                    state = await query_info()
            evidence.check("query stopped in Trino", "FAILED", state["state"])
            evidence.check(
                "Trino failure reason", "USER_CANCELED", state["errorCode"]["name"]
            )

    asyncio.run(run())
