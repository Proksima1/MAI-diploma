import json
from datetime import UTC, datetime, timedelta, timezone
from email.utils import format_datetime
from typing import Any

import httpx
import pytest

from discovery.openmetadata import (
    DemoJoinScope,
    ObservedJoin,
    OpenMetadataClient,
    OpenMetadataError,
)

ORIGIN = "https://demo.example"
JWT = "m14-private-bearer-marker"
A = "7ce2dc01-4707-4dba-8807-734892819de1"
B = "5c4579ba-cafe-41ca-8d1e-52cea9696c53"
TABLE_TYPE = "c394a3d4-9402-4a01-aef9-00a49f0583e0"
STRING = "573aa54f-127c-46dc-92e5-07936ae96506"
PARENT = "trino.iceberg.demo"
PROPERTY = "relationshipSummary"
SUMMARY = "Связи и результаты проверок доступны по ссылке"
COLUMNS = [{"name": "id", "dataType": "INT"}]


def table(table_id: str, name: str, **fields) -> dict[str, Any]:
    return {
        "id": table_id,
        "name": name,
        "fullyQualifiedName": f"{PARENT}.{name}",
        "columns": COLUMNS,
        **fields,
    }


def make_client(handler):
    return OpenMetadataClient(ORIGIN, JWT, transport=httpx.MockTransport(handler))


def test_table_create_and_read_use_openmetadata_paths_and_bearer():
    created = table(A, "source")
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(201 if request.method == "POST" else 200, json=created)

    with make_client(handler) as client:
        result = client.create_table("source", PARENT, COLUMNS)
        fetched = client.get_table(A)

    assert result == fetched == created
    assert [(request.method, request.url.path) for request in requests] == [
        ("POST", "/api/v1/tables"),
        ("GET", f"/api/v1/tables/{A}"),
    ]
    assert all(
        request.headers["Authorization"] == f"Bearer {JWT}" for request in requests
    )
    assert json.loads(requests[0].content) == {
        "name": "source",
        "databaseSchema": PARENT,
        "columns": COLUMNS,
    }
    assert {"extension", "joins"} <= set(requests[1].url.params["fields"].split(","))


@pytest.mark.parametrize(
    ("status", "kind"),
    [
        (400, "validation"),
        (422, "validation"),
        (401, "unauthorized"),
        (403, "forbidden"),
        (404, "not_found"),
        (409, "conflict"),
        (429, "rate_limited"),
        (503, "server"),
        (302, "protocol"),
    ],
)
def test_http_errors_are_classified_and_never_retried(status, kind, caplog):
    requests: list[httpx.Request] = []
    sensitive_payload = f"SELECT * FROM private_table {JWT}"

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            status,
            json={"message": sensitive_payload},
            headers={"Location": f"{ORIGIN}/redirect", "Retry-After": "12"},
        )

    with make_client(handler) as client, pytest.raises(OpenMetadataError) as failure:
        client.create_table("source", PARENT, COLUMNS)

    error = failure.value
    assert error.kind == kind
    assert error.status_code == status
    assert error.ambiguous is (status == 503)
    if status == 429:
        assert error.retry_after == 12
    assert len(requests) == 1
    serialized = json.dumps(
        {
            "kind": error.kind,
            "message": str(error),
            "status": error.status_code,
            "retry_after": error.retry_after,
            "ambiguous": error.ambiguous,
        },
        default=str,
    )
    assert JWT not in serialized + caplog.text
    assert "private_table" not in serialized + caplog.text


@pytest.mark.parametrize("valid", [True, False])
def test_retry_after_http_date_or_invalid_value(valid):
    retry_date = datetime(2031, 1, 1, tzinfo=UTC)
    header = format_datetime(retry_date, usegmt=True) if valid else "invalid"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": header})

    with make_client(handler) as client, pytest.raises(OpenMetadataError) as failure:
        client.get_table(A)

    assert failure.value.kind == "rate_limited"
    if valid:
        assert failure.value.retry_after in (header, retry_date) or (
            isinstance(failure.value.retry_after, (int, float))
            and failure.value.retry_after > 0
        )
    else:
        assert failure.value.retry_after is None


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, content=b"invalid JSON"),
        httpx.Response(200, json=["not a table"]),
        httpx.Response(204),
    ],
)
def test_table_read_rejects_missing_or_malformed_entity(response):
    with (
        make_client(lambda _: response) as client,
        pytest.raises(OpenMetadataError) as failure,
    ):
        client.get_table(A)

    assert failure.value.kind == "protocol"
    assert failure.value.ambiguous is False


def test_malformed_successful_create_leaves_mutation_outcome_ambiguous():
    response = httpx.Response(201, content=b"invalid JSON")
    with (
        make_client(lambda _: response) as client,
        pytest.raises(OpenMetadataError) as failure,
    ):
        client.create_table("source", PARENT, COLUMNS)

    assert failure.value.kind == "protocol"
    assert failure.value.ambiguous is True


def test_read_transport_timeout_is_classified_without_retry():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        raise httpx.ReadTimeout(JWT, request=request)

    with make_client(handler) as client, pytest.raises(OpenMetadataError) as failure:
        client.get_table(A)

    assert failure.value.kind == "transport"
    assert failure.value.status_code is None
    assert failure.value.ambiguous is False
    assert len(requests) == 1
    assert JWT not in str(failure.value)


class PropertyApi:
    def __init__(self, definitions=(), extension=None):
        self.definitions = dict(definitions)
        self.extension = extension
        self.writes: list[tuple[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        match request.method, path:
            case "GET", "/api/v1/metadata/types/name/table":
                assert "customProperties" in request.url.params["fields"].split(",")
                properties = [
                    {"name": name, "propertyType": {"id": field_type, "type": "type"}}
                    for name, field_type in self.definitions.items()
                ]
                return httpx.Response(
                    200, json={"id": TABLE_TYPE, "customProperties": properties}
                )
            case "GET", "/api/v1/metadata/types/name/string":
                return httpx.Response(200, json=self.string_type())
            case "GET", "/api/v1/metadata/types":
                return httpx.Response(
                    200, json={"data": [self.string_type()], "paging": {"total": 1}}
                )
            case "PUT", _ if path == f"/api/v1/metadata/types/{TABLE_TYPE}":
                definition = json.loads(request.content)
                assert definition["propertyType"] == {"id": STRING, "type": "type"}
                self.writes.append(("PUT", definition))
                self.definitions[definition["name"]] = STRING
                return httpx.Response(200, json={"id": TABLE_TYPE})
            case "GET", _ if path == f"/api/v1/tables/{A}":
                fields = {} if self.extension is None else {"extension": self.extension}
                return httpx.Response(200, json=table(A, "source", **fields))
            case "PATCH", _ if path == f"/api/v1/tables/{A}":
                assert request.headers["Content-Type"] == "application/json-patch+json"
                patch = json.loads(request.content)
                self.writes.append(("PATCH", patch))
                for operation in patch:
                    self.apply_patch(operation)
                return httpx.Response(
                    200, json=table(A, "source", extension=self.extension)
                )
            case _:
                raise AssertionError(f"Unexpected request {request.method} {path}")

    def apply_patch(self, operation):
        path = operation["path"]
        assert operation["op"] in {"add", "replace", "test"}
        if operation["op"] == "test":
            return
        if path == "/extension":
            self.extension = operation["value"]
        else:
            assert self.extension is not None
            assert path.startswith("/extension/")
            key = path.removeprefix("/extension/").replace("~1", "/").replace("~0", "~")
            self.extension[key] = operation["value"]

    @staticmethod
    def string_type():
        return {"id": STRING, "name": "string", "category": "field", "type": "type"}


def test_ensure_string_definition_is_idempotent():
    service = PropertyApi()

    with make_client(service) as client:
        client.ensure_table_string_property(PROPERTY, "Neutral fixture summary")
        client.ensure_table_string_property(PROPERTY, "Neutral fixture summary")

    assert service.writes == [
        (
            "PUT",
            {
                "name": PROPERTY,
                "description": "Neutral fixture summary",
                "propertyType": {"id": STRING, "type": "type"},
            },
        )
    ]


@pytest.mark.parametrize("definitions", [{}, {PROPERTY: TABLE_TYPE}])
def test_patch_rejects_undefined_or_non_string_property(definitions):
    service = PropertyApi(definitions)

    with make_client(service) as client, pytest.raises(OpenMetadataError):
        client.set_table_string_property(A, PROPERTY, SUMMARY)

    assert service.writes == []


def test_ensure_does_not_redefine_existing_non_string_property():
    service = PropertyApi({PROPERTY: TABLE_TYPE})

    with make_client(service) as client, pytest.raises(OpenMetadataError):
        client.ensure_table_string_property(PROPERTY, "Neutral fixture summary")

    assert service.writes == []


def test_patch_initializes_absent_extension_only_once():
    service = PropertyApi({PROPERTY: STRING})

    with make_client(service) as client:
        client.set_table_string_property(A, PROPERTY, SUMMARY)
        client.set_table_string_property(A, PROPERTY, SUMMARY)

    assert service.extension == {PROPERTY: SUMMARY}
    assert len(service.writes) == 1
    assert service.writes[0][0] == "PATCH"
    assert [
        operation for operation in service.writes[0][1] if operation["op"] != "test"
    ] == [{"op": "add", "path": "/extension", "value": {PROPERTY: SUMMARY}}]


def test_patch_escapes_pointer_and_preserves_unrelated_property():
    name = "related~/summary"
    value = "первая строка\nвторая строка"
    service = PropertyApi({name: STRING}, {"control": "unchanged", name: "old"})

    with make_client(service) as client:
        client.set_table_string_property(A, name, value)

    assert service.extension == {"control": "unchanged", name: value}
    assert len(service.writes) == 1
    assert service.writes[0][0] == "PATCH"
    writes = [
        operation for operation in service.writes[0][1] if operation["op"] != "test"
    ]
    assert len(writes) == 1
    assert writes[0]["path"] == "/extension/related~0~1summary"
    assert writes[0]["value"] == value


def observation(**changes):
    fields: dict[str, Any] = {
        "query_id": "20261212_220001_00001_abcde",
        "completed_at": datetime.now(UTC),
        "source_table_id": A,
        "source_column": "id",
        "target_table_id": B,
        "target_column_fqn": f"{PARENT}.target.id",
    }
    return ObservedJoin(**(fields | changes))


def scope(**changes):
    fields: dict[str, Any] = {
        "enabled": True,
        "origin": ORIGIN,
        "audience_id": "demo",
        "table_audiences": {A: "demo", B: "demo"},
        "allowed_columns": {A: {"id"}, B: {"id"}},
    }
    return DemoJoinScope(**(fields | changes))


class JoinApi:
    def __init__(self, failure=None, persist=True):
        self.failure = failure
        self.persist = persist
        self.joins = None
        self.writes: list[dict] = []
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if request.method == "GET" and path == f"/api/v1/tables/{A}":
            joins = {"joins": self.joins} if self.joins else {}
            return httpx.Response(200, json=table(A, "source", **joins))
        if request.method == "GET" and path == f"/api/v1/tables/{B}":
            return httpx.Response(200, json=table(B, "target"))
        assert (request.method, path) == ("PUT", f"/api/v1/tables/{A}/joins")
        body = json.loads(request.content)
        self.writes.append(body)
        if self.persist:
            self.joins = body
        if self.failure:
            raise self.failure(JWT, request=request)
        return httpx.Response(204)


@pytest.mark.parametrize("days_ago", [0, 29])
def test_publish_sends_one_normalized_observation_then_only_reads(days_ago):
    service = JoinApi()
    completed_at = datetime.now(UTC) - timedelta(days=days_ago)
    event = observation(
        completed_at=completed_at.astimezone(timezone(timedelta(hours=8)))
    )

    with make_client(service) as client:
        client.publish_observed_join(event, scope=scope())
        client.publish_observed_join(event, scope=scope())

    assert service.writes == [
        {
            "startDate": completed_at.date().isoformat(),
            "dayCount": 1,
            "columnJoins": [
                {
                    "columnName": "id",
                    "joinedWith": [
                        {
                            "fullyQualifiedName": f"{PARENT}.target.id",
                            "joinCount": 1,
                        }
                    ],
                }
            ],
        }
    ]


@pytest.mark.parametrize(
    "scope_changes",
    [
        None,
        {"enabled": False},
        {"retired": True},
        {"origin": "https://other.example"},
        {"audience_id": ""},
        {"table_audiences": {A: "demo"}},
        {"table_audiences": {A: "demo", B: "other"}},
        {"allowed_columns": {A: {"id"}}},
        {"allowed_columns": {A: {"id"}, B: {"other"}}},
    ],
)
def test_ineligible_scope_is_rejected_before_http(scope_changes):
    service = JoinApi()
    allowed_scope = None if scope_changes is None else scope(**scope_changes)

    with make_client(service) as client, pytest.raises(OpenMetadataError):
        client.publish_observed_join(observation(), scope=allowed_scope)

    assert service.requests == []


@pytest.mark.parametrize("days_ago", [30, -1])
def test_publish_rejects_dates_outside_window(days_ago):
    service = JoinApi()
    event = observation(completed_at=datetime.now(UTC) - timedelta(days=days_ago))

    with make_client(service) as client, pytest.raises(OpenMetadataError):
        client.publish_observed_join(event, scope=scope())

    assert service.writes == []


@pytest.mark.parametrize(
    "changes",
    [
        {"query_id": ""},
        {"target_table_id": A},
        {"source_column": "other"},
        {"target_column_fqn": f"{PARENT}.wrong_table.id"},
    ],
)
def test_invalid_observation_never_writes(changes):
    service = JoinApi()

    with make_client(service) as client, pytest.raises(OpenMetadataError):
        client.publish_observed_join(observation(**changes), scope=scope())

    assert service.writes == []


@pytest.mark.parametrize("persist", [True, False])
def test_timeout_is_ambiguous_and_repeated_observation_never_resends(persist):
    service = JoinApi(failure=httpx.ReadTimeout, persist=persist)
    event = observation()

    with make_client(service) as client:
        with pytest.raises(OpenMetadataError) as first:
            client.publish_observed_join(event, scope=scope())
        assert first.value.kind == "transport"
        assert first.value.ambiguous is True
        assert JWT not in str(first.value)

        if persist:
            try:
                client.publish_observed_join(event, scope=scope())
            except OpenMetadataError as repeat:
                assert repeat.ambiguous is True
        else:
            with pytest.raises(OpenMetadataError) as repeat_failure:
                client.publish_observed_join(event, scope=scope())
            assert repeat_failure.value.ambiguous is True

    assert len(service.writes) == 1


def test_another_query_cannot_claim_occupied_bucket():
    service = JoinApi()
    first = observation()
    another = observation(
        query_id="20261212_220002_00002_abcde", completed_at=first.completed_at
    )

    with make_client(service) as client:
        client.publish_observed_join(first, scope=scope())
        with pytest.raises(OpenMetadataError):
            client.publish_observed_join(another, scope=scope())

    assert len(service.writes) == 1
