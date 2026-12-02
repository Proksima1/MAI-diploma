import logging
from importlib import import_module
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import OperationalError

ADMIN_TOKEN = "m15-test-admin-8cb2"
READER_TOKEN = "m15-test-reader-6725"
UNKNOWN_TOKEN = "m15-test-unknown-1cad"
DB_PASSWORD = "m15-test-db-875a"
DATABASE_URL = f"postgresql+psycopg://discovery:{DB_PASSWORD}@127.0.0.1:1/discovery"
ERROR_DETAIL = "m15-test-driver-error-1d20"
QUERY_VALUE = "m15-test-query-20d2"
ADMIN_PATH = "/v1/_acceptance/admin-check"


@pytest.fixture(autouse=True)
def api_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DISCOVERY_DATABASE_URL", DATABASE_URL)
    monkeypatch.setenv("DISCOVERY_API_ADMIN_TOKEN", ADMIN_TOKEN)
    monkeypatch.setenv("DISCOVERY_API_READER_TOKEN", READER_TOKEN)
    monkeypatch.delenv("DISCOVERY_API_ENABLE_ACCEPTANCE_ROUTE", raising=False)


def _app() -> FastAPI:
    return import_module("discovery.api").create_app()


@pytest.fixture
def connect_to_db(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    connection = MagicMock(spec=Connection)
    connection.__enter__.return_value = connection
    connect_mock = MagicMock(return_value=connection)
    monkeypatch.setattr(Engine, "connect", connect_mock)
    return connect_mock


@pytest.fixture
def enable_admin_route(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DISCOVERY_API_ENABLE_ACCEPTANCE_ROUTE", "true")


def test_liveness_is_independent_of_postgresql(connect_to_db: MagicMock) -> None:
    connect_to_db.side_effect = OperationalError(None, None, OSError(ERROR_DETAIL))

    with TestClient(_app()) as client:
        response = client.get("/health/live")

    assert response.status_code == 200
    assert response.json() == {"status": "live"}
    connect_to_db.assert_not_called()


def test_readiness_probes_postgresql(connect_to_db: MagicMock) -> None:
    connection = connect_to_db.return_value
    connection.exec_driver_sql.return_value.scalar.return_value = 1
    connection.execute.return_value.scalar.return_value = 1

    with TestClient(_app()) as client:
        response = client.get("/health/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}
    connect_to_db.assert_called_once()
    statements = [
        str(call.args[0]).strip().upper()
        for call in connection.mock_calls
        if call[0] in {"execute", "exec_driver_sql"} and call.args
    ]
    assert statements == ["SELECT 1"]


@pytest.mark.parametrize("failure_step", ["connect", "query"])
def test_readiness_hides_database_failure(
    connect_to_db: MagicMock, failure_step: str, caplog: pytest.LogCaptureFixture
) -> None:
    error = OperationalError(None, None, OSError(f"{ERROR_DETAIL} {DATABASE_URL}"))
    if failure_step == "connect":
        connect_to_db.side_effect = error
    else:
        connect_to_db.return_value.execute.side_effect = error
        connect_to_db.return_value.exec_driver_sql.side_effect = error

    with caplog.at_level(logging.INFO), TestClient(_app()) as client:
        response = client.get("/health/ready")

    assert response.status_code == 503
    assert response.json() == {"status": "unavailable"}
    diagnostic = f"{response.text} {response.headers} {_captured_logs(caplog)}"
    for marker in (DATABASE_URL, DB_PASSWORD, ERROR_DETAIL):
        assert marker not in diagnostic


@pytest.mark.usefixtures("enable_admin_route")
@pytest.mark.parametrize(
    ("headers", "status"),
    [
        ({}, 401),
        ({"Authorization": f"Bearer {UNKNOWN_TOKEN}"}, 401),
        ({"Authorization": f"Basic {ADMIN_TOKEN}"}, 401),
        ({"Authorization": "Bearer"}, 401),
        ({"X-Role": "admin"}, 401),
        ({"Authorization": f"Bearer {READER_TOKEN}", "X-Role": "admin"}, 403),
        ({"Authorization": f"Bearer {ADMIN_TOKEN}"}, 204),
    ],
)
def test_admin_route_requires_authenticated_admin(
    headers: dict[str, str], status: int
) -> None:
    with TestClient(_app()) as client:
        response = client.post(ADMIN_PATH, headers=headers)

    assert response.status_code == status
    if status == 401:
        assert response.headers["WWW-Authenticate"] == "Bearer"
    if status == 204:
        assert response.content == b""


def test_admin_route_is_disabled_by_default() -> None:
    with TestClient(_app()) as client:
        response = client.post(
            ADMIN_PATH, headers={"Authorization": f"Bearer {ADMIN_TOKEN}"}
        )

    assert response.status_code == 404


@pytest.mark.usefixtures("enable_admin_route")
@pytest.mark.parametrize("configured_token", [None, ""])
def test_admin_credential_is_disabled_when_unconfigured(
    monkeypatch: pytest.MonkeyPatch, configured_token: str | None
) -> None:
    if configured_token is None:
        monkeypatch.delenv("DISCOVERY_API_ADMIN_TOKEN")
    else:
        monkeypatch.setenv("DISCOVERY_API_ADMIN_TOKEN", configured_token)

    with TestClient(_app()) as client:
        response = client.post(
            ADMIN_PATH, headers={"Authorization": f"Bearer {ADMIN_TOKEN}"}
        )

    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"


def test_api_rejects_duplicate_role_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DISCOVERY_API_READER_TOKEN", ADMIN_TOKEN)

    with pytest.raises(ValueError) as failure, TestClient(_app()):
        pass

    assert ADMIN_TOKEN not in str(failure.value)


def _captured_logs(caplog: pytest.LogCaptureFixture) -> str:
    fields = "\n".join(str(record.__dict__) for record in caplog.records)
    return f"{caplog.text}\n{fields}"


@pytest.mark.usefixtures("enable_admin_route")
def test_request_ids_and_logs_cover_success_and_failures(
    connect_to_db: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    connect_to_db.side_effect = OperationalError(None, None, OSError(ERROR_DETAIL))
    caplog.set_level(logging.WARNING, logger="httpx")
    requests = [
        ("GET", "/health/live", 200),
        ("POST", ADMIN_PATH, 401),
        ("GET", "/health/ready", 503),
    ]

    with caplog.at_level(logging.INFO), TestClient(_app()) as client:
        responses = [
            client.request(
                method,
                path,
                params={"filter": QUERY_VALUE},
                headers={
                    "Authorization": f"Bearer {UNKNOWN_TOKEN}",
                    "X-Request-ID": "external-value",
                },
            )
            for method, path, _ in requests
        ]

    request_ids = [response.headers["X-Request-ID"] for response in responses]
    assert len({UUID(request_id) for request_id in request_ids}) == len(requests)
    log_entries = [
        f"{record.getMessage()} {record.__dict__}" for record in caplog.records
    ]
    for (method, path, status), response, request_id in zip(
        requests, responses, request_ids, strict=True
    ):
        assert response.status_code == status
        assert any(
            all(marker in entry for marker in (request_id, method, path, str(status)))
            for entry in log_entries
        )
        assert UNKNOWN_TOKEN not in response.text

    logs = _captured_logs(caplog)
    for marker in (UNKNOWN_TOKEN, QUERY_VALUE, DATABASE_URL, DB_PASSWORD, ERROR_DETAIL):
        assert marker not in logs
