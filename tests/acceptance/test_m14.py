import os
from contextlib import ExitStack, closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit
from uuid import uuid4

import httpx
import pytest

PROPERTY = "relationshipSummary"
SUMMARY = "Связи и результаты проверок доступны по ссылке"
CONTROL = "m14Control"
CONTROL_VALUE = "Independent M14 property"
COLUMN = "id"
COLUMNS = [{"name": COLUMN, "dataType": "INT"}]
CATALOG = "lakehouse"


def _setting(name: str) -> str:
    value = os.getenv(name, "").strip()
    assert value, f"M14 requires {name}"
    return value


def _origin() -> str:
    url = _setting("OPENMETADATA_URL").rstrip("/")
    parsed = urlsplit(url)
    assert (
        parsed.scheme in {"http", "https"}
        and parsed.hostname
        and not (
            parsed.username
            or parsed.password
            or parsed.path
            or parsed.query
            or parsed.fragment
        )
    ), "OPENMETADATA_URL must be an origin without credentials"
    return url


def _request(client, evidence, method, path, *, status=(200,), body=None, **kwargs):
    response = client.request(method, f"/api/v1/{path}", json=body, **kwargs)
    evidence.check(
        f"{method} {path} status allowed", True, response.status_code in status
    )
    return response


def _parents(admin, evidence, name: str) -> str:
    service = _request(
        admin,
        evidence,
        "POST",
        "services/databaseServices",
        status=(200, 201),
        body={
            "name": name,
            "serviceType": "Trino",
            "connection": {
                "config": {
                    "type": "Trino",
                    "hostPort": "trino:8080",
                    "catalog": CATALOG,
                }
            },
        },
    ).json()
    database = _request(
        admin,
        evidence,
        "POST",
        "databases",
        status=(200, 201),
        body={"name": CATALOG, "service": service["fullyQualifiedName"]},
    ).json()
    schema = _request(
        admin,
        evidence,
        "POST",
        "databaseSchemas",
        status=(200, 201),
        body={"name": name, "database": database["fullyQualifiedName"]},
    ).json()
    return schema["fullyQualifiedName"]


def _observed_query(evidence, schema: str):
    import trino  # type: ignore[import-not-found, import-untyped]

    prefix = f"{CATALOG}.{schema}"
    with ExitStack() as resources:
        writer = resources.enter_context(
            closing(
                trino.dbapi.connect(
                    host="localhost",
                    port=8080,
                    user="fixture_writer",
                    request_timeout=15,
                    max_attempts=1,
                )
            )
        ).cursor()
        reader = resources.enter_context(
            closing(
                trino.dbapi.connect(
                    host="localhost",
                    port=8080,
                    user="discovery_reader",
                    request_timeout=15,
                    max_attempts=1,
                )
            )
        ).cursor()

        def execute(statement: str) -> None:
            writer.execute(statement).fetchall()

        execute(f"CREATE SCHEMA {prefix}")
        resources.callback(execute, f"DROP SCHEMA IF EXISTS {prefix}")
        for name in ("source", "target"):
            execute(
                f"CREATE TABLE {prefix}.{name} (id INTEGER) WITH (format = 'PARQUET')"
            )
            resources.callback(execute, f"DROP TABLE IF EXISTS {prefix}.{name}")
        execute(f"INSERT INTO {prefix}.source VALUES (1), (2), (3)")
        execute(f"INSERT INTO {prefix}.target VALUES (1), (2), (4)")

        version = reader.execute("SELECT version()").fetchall()
        evidence.check("M06 Trino version", [["483"]], version)
        rows = reader.execute(
            f"SELECT a.id FROM {prefix}.source a JOIN {prefix}.target b ON a.id = b.id ORDER BY a.id"
        ).fetchall()
        completed_at = datetime.now(UTC)
        query_id = reader.stats["queryId"]
        evidence.check(
            "Trino JOIN produced the exact fixture rows", True, rows == [[1], [2]]
        )
        evidence.check(
            "Trino JOIN provided a query ID",
            True,
            isinstance(query_id, str) and bool(query_id),
        )
        evidence.record(
            query_id=query_id,
            completion_utc=completed_at.isoformat(),
            trino_version=version[0][0],
        )
        return query_id, completed_at


def _browser_check(
    evidence, origin: str, table_fqn: str, other_fqn: str, screenshot: Path
):
    try:
        from playwright.sync_api import (  # type: ignore[import-not-found]
            Error,
            expect,
            sync_playwright,
        )
    except ImportError:
        pytest.fail(
            "M14 requires Playwright with Chromium for the live UI check", pytrace=False
        )

    url = f"{origin}/table/{quote(table_fqn, safe='')}"
    screenshot.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as driver:
        browser = driver.chromium.launch()
        try:
            page = browser.new_page()
            try:
                page.goto(f"{origin}/signin")
                page.locator("#email").fill(_setting("M14_OM_VIEWER_EMAIL"))
                page.locator("#password").fill(_setting("M14_OM_VIEWER_PASSWORD"))
                page.get_by_test_id("login").click()
                page.wait_for_url(lambda current: "/signin" not in current)
            except Error:
                pytest.fail("M14 browser demo viewer did not sign in", pytrace=False)
            page.goto(url)
            page.get_by_test_id("custom_properties").click()
            summary = page.get_by_text(SUMMARY, exact=True)
            expect(summary).to_be_visible()
            page.reload()
            expect(summary).to_have_text(SUMMARY)
            expect(summary).to_be_visible()
            expect(
                page.get_by_test_id(f"custom-property-{PROPERTY}-card")
            ).to_be_visible()
            expect(page.get_by_text(other_fqn, exact=True)).to_have_count(0)
            page.screenshot(path=screenshot)
            evidence.check(
                "custom property visible after browser reload",
                True,
                summary.is_visible(),
            )
            location = urlsplit(page.url)
            evidence.record(
                browser_url=f"{location.scheme}://{location.netloc}{location.path}",
                browser_table_fqn=table_fqn,
                browser_account_type="demo audience viewer",
                browser_checked_utc=datetime.now(UTC).isoformat(),
                browser_screenshot=str(screenshot.name),
            )
        finally:
            browser.close()


class _JoinWriteTrace(httpx.HTTPTransport):
    def __init__(self) -> None:
        super().__init__(retries=0, trust_env=False)
        self.statuses: list[int] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = super().handle_request(request)
        if request.method == "PUT" and request.url.path.endswith("/joins"):
            self.statuses.append(response.status_code)
        return response


def _table_state(reader, evidence, source, target):
    result = {}
    for item in (source, target):
        table_id = item["id"]
        state = _request(
            reader,
            evidence,
            "GET",
            f"tables/{table_id}",
            params={"fields": "extension,joins,columns"},
        ).json()
        result[table_id] = {
            "joins": state.get("joins"),
            "extension": state.get("extension"),
        }
    return result


def _join_pair(state, row, counterpart):
    joins = state[row["id"]]["joins"] or {}
    pairs = [
        match
        for column in joins.get("columnJoins") or []
        if column["columnName"] == COLUMN
        for match in column["joinedWith"]
        if match["fullyQualifiedName"]
        == f"{counterpart['fullyQualifiedName']}.{COLUMN}"
    ]
    assert len(pairs) <= 1, (
        "M14 fixture must have no duplicate records for the joined columns"
    )
    return pairs[0] if pairs else None


def _counts(state, source, target):
    return tuple(
        pair["joinCount"] if pair is not None else None
        for pair in (
            _join_pair(state, source, target),
            _join_pair(state, target, source),
        )
    )


def _http_client(origin: str, jwt: str) -> httpx.Client:
    return httpx.Client(
        base_url=origin,
        headers={"Authorization": f"Bearer {jwt}"},
        timeout=15.0,
        trust_env=False,
        follow_redirects=False,
    )


def test_openmetadata_observed_join_and_neutral_property_live(
    evidence, acceptance_artifacts: Path
):
    evidence.check(
        "live M14 acceptance enabled", "1", os.getenv("DISCOVERY_ACCEPTANCE")
    )
    evidence.check(
        "native joins enabled for isolated demo only",
        "1",
        os.getenv("M14_DEMO_ENABLED"),
    )

    from discovery.openmetadata import (
        DemoJoinScope,
        ObservedJoin,
        OpenMetadataClient,
        OpenMetadataError,
    )

    origin = _origin()
    publisher_jwt = _setting("OPENMETADATA_TOKEN")
    admin_jwt = _setting("M14_OM_ADMIN_JWT")
    audience_id = _setting("M14_OM_AUDIENCE")
    _setting("M14_OM_VIEWER_EMAIL")
    _setting("M14_OM_VIEWER_PASSWORD")
    evidence.check(
        "publisher and bootstrap identities use separate JWTs",
        True,
        publisher_jwt != admin_jwt,
    )

    trace = _JoinWriteTrace()
    name = f"m14_{uuid4().hex}"
    with (
        _http_client(origin, admin_jwt) as admin,
        _http_client(origin, publisher_jwt) as reader,
        OpenMetadataClient(origin, admin_jwt) as bootstrap,
        OpenMetadataClient(origin, publisher_jwt, transport=trace) as publisher,
    ):
        version = _request(admin, evidence, "GET", "system/version").json()["version"]
        evidence.record(openmetadata_version=version, demo_audience=audience_id)
        evidence.check("OpenMetadata pinned version", "2.0.3", version)
        with _http_client(origin, "m14-invalid-jwt") as unauthorized:
            denied = _request(unauthorized, evidence, "GET", "tables", status=(401,))
            evidence.record(invalid_jwt_status=denied.status_code)

        parent = _parents(admin, evidence, name)
        created = []
        for label in ("source", "target"):
            table = publisher.create_table(label, parent, COLUMNS)
            assert table is not None and table["id"], (
                "publisher must receive the table identity"
            )
            observed = publisher.get_table(table["id"])
            assert observed is not None
            evidence.check(
                f"{label} table FQN",
                f"{parent}.{label}",
                observed["fullyQualifiedName"],
            )
            evidence.check(f"{label} table ID", table["id"], observed["id"])
            evidence.check(
                f"{label} table column names and types",
                [(COLUMN, "INT")],
                [(col["name"], col["dataType"]) for col in observed["columns"]],
            )
            created.append(observed)
        source, target = created
        evidence.check(
            "separate metadata table IDs", True, source["id"] != target["id"]
        )
        evidence.record(
            fixture_identities=[
                {"id": table["id"], "fqn": table["fullyQualifiedName"]}
                for table in created
            ]
        )

        for property_name in (PROPERTY, CONTROL):
            bootstrap.ensure_table_string_property(
                property_name, "M14 isolated demo property"
            )
        definition = _request(
            reader,
            evidence,
            "GET",
            "metadata/types/name/table",
            params={"fields": "customProperties"},
        ).json()
        registered = {
            item["name"]: item["propertyType"]["id"]
            for item in definition["customProperties"]
        }
        evidence.check(
            "both demo fields registered with same type",
            True,
            registered[PROPERTY] == registered[CONTROL],
        )

        publisher.set_table_string_property(source["id"], CONTROL, CONTROL_VALUE)
        publisher.set_table_string_property(source["id"], PROPERTY, SUMMARY)
        publisher.set_table_string_property(source["id"], PROPERTY, SUMMARY)
        original = _table_state(reader, evidence, source, target)
        extension = original[source["id"]]["extension"]
        evidence.check(
            "extension readback and independent property",
            {PROPERTY: SUMMARY, CONTROL: CONTROL_VALUE},
            extension,
        )
        _browser_check(
            evidence,
            origin,
            source["fullyQualifiedName"],
            target["fullyQualifiedName"],
            acceptance_artifacts / "M14" / f"{name}.png",
        )

        query_id, completed_at = _observed_query(evidence, name)
        target_fqn = f"{target['fullyQualifiedName']}.{COLUMN}"
        fields: dict[str, Any] = {
            "query_id": query_id,
            "completed_at": completed_at,
            "source_table_id": source["id"],
            "source_column": COLUMN,
            "target_table_id": target["id"],
            "target_column_fqn": target_fqn,
        }
        observation = ObservedJoin(**fields)
        evidence.record(
            column_mapping={
                f"{CATALOG}.{name}.{label}.{COLUMN}": f"{table['fullyQualifiedName']}.{COLUMN}"
                for label, table in zip(("source", "target"), created, strict=True)
            }
        )
        table_audiences = {table["id"]: audience_id for table in created}
        scope_fields: dict[str, Any] = {
            "enabled": True,
            "origin": origin,
            "audience_id": audience_id,
            "table_audiences": table_audiences,
            "allowed_columns": {table["id"]: {COLUMN} for table in created},
        }
        allowed = DemoJoinScope(**scope_fields)

        with pytest.raises(OpenMetadataError):
            publisher.set_table_string_property(
                source["id"], f"unknown_{name}", SUMMARY
            )
        with pytest.raises(OpenMetadataError):
            publisher.set_table_string_property(source["id"], PROPERTY, 123)  # type: ignore[arg-type]
        expired = ObservedJoin(
            **(fields | {"completed_at": completed_at - timedelta(days=31)})
        )
        with pytest.raises(OpenMetadataError):
            publisher.publish_observed_join(expired, scope=allowed)
        for rejected_scope in (
            None,
            DemoJoinScope(**(scope_fields | {"enabled": False})),
            DemoJoinScope(**(scope_fields | {"retired": True})),
            DemoJoinScope(
                **(scope_fields | {"table_audiences": {source["id"]: audience_id}})
            ),
            DemoJoinScope(
                **(
                    scope_fields
                    | {
                        "table_audiences": table_audiences
                        | {target["id"]: f"{audience_id}-different"},
                    }
                )
            ),
        ):
            with pytest.raises(OpenMetadataError):
                publisher.publish_observed_join(observation, scope=rejected_scope)

        evidence.check(
            "misconfigured scopes and expired observation cause no PUT",
            [],
            trace.statuses,
        )
        baseline = _table_state(reader, evidence, source, target)
        evidence.check("negative cases preserve both tables", original, baseline)
        evidence.check(
            "baseline counts are absent on both sides",
            (None, None),
            _counts(baseline, source, target),
        )

        publisher.publish_observed_join(observation, scope=allowed)
        first = _table_state(reader, evidence, source, target)
        first_counts = _counts(first, source, target)
        evidence.check("first write records one observation", 1, first_counts[0])
        evidence.check("one adapter PUT on first write", 1, len(trace.statuses))

        publisher.publish_observed_join(observation, scope=allowed)
        repeated = _table_state(reader, evidence, source, target)
        evidence.check("client repeat preserves both sides", first, repeated)
        evidence.check("repeat does not send PUT", 1, len(trace.statuses))

        payload = {
            "startDate": completed_at.date().isoformat(),
            "dayCount": 1,
            "columnJoins": [
                {
                    "columnName": COLUMN,
                    "joinedWith": [
                        {"fullyQualifiedName": target_fqn, "joinCount": 1},
                    ],
                }
            ],
        }
        replay = _request(
            reader,
            evidence,
            "PUT",
            f"tables/{source['id']}/joins",
            status=(200, 201, 204),
            body=payload,
        )
        replayed = _table_state(reader, evidence, source, target)
        replay_counts = _counts(replayed, source, target)
        evidence.check(
            "diagnostic replay left a valid count", True, replay_counts[0] in (1, 2)
        )
        for state in (first, repeated, replayed):
            for table in created:
                table_id = table["id"]
                evidence.check(
                    "join writes preserve extension",
                    baseline[table_id]["extension"],
                    state[table_id]["extension"],
                )

        evidence.record(
            join_observation_date=payload["startDate"],
            join_day_count=payload["dayCount"],
            baseline_counts=_counts(baseline, source, target),
            first_counts=first_counts,
            adapter_repeat_counts=_counts(repeated, source, target),
            raw_replay_counts=replay_counts,
            first_write_status=trace.statuses[0],
            raw_replay_status=replay.status_code,
            joins_readback={"first": first, "repeat": repeated, "raw_replay": replayed},
        )
