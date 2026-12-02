import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import UUID, uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
SERVICE = "discovery-db"
ADMIN_PATH = "/v1/_acceptance/admin-check"


def _run(
    args: list[str], env: dict[str, str], action: str, *, timeout: int = 45
) -> str:
    process = subprocess.run(
        args,
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if process.returncode != 0:
        pytest.fail(
            f"{action} failed with exit code {process.returncode}", pytrace=False
        )
    return process.stdout


def _wait_for_status(
    client: httpx.Client,
    process: subprocess.Popen[bytes],
    path: str,
    expected: int,
    journal: Path,
    *,
    timeout: int = 40,
) -> httpx.Response:
    deadline = time.monotonic() + timeout
    status = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            log = journal.read_text(encoding="utf-8")
            if 'Could not import module "discovery.api"' in log or (
                "No module named 'discovery.api'" in log
            ):
                pytest.fail("Uvicorn could not import discovery.api", pytrace=False)
            pytest.fail(f"Uvicorn exited with code {process.returncode}", pytrace=False)
        try:
            response = client.get(path)
        except httpx.TransportError:
            pass
        else:
            status = response.status_code
            if status == expected:
                return response
        time.sleep(0.2)
    pytest.fail(
        f"{path} expected HTTP {expected}, last status was {status}", pytrace=False
    )


def _check_response(
    response: httpx.Response,
    expected_status: int,
    evidence: Any,
    responses: list[httpx.Response],
    *,
    expected_json: dict[str, str] | None = None,
    label: str = "",
) -> None:
    action = label or f"{response.request.method} {response.request.url.path}"
    evidence.check(action, expected_status, response.status_code)
    if expected_json is not None:
        try:
            matches = response.json() == expected_json
        except ValueError:
            matches = False
        evidence.check(f"{action} JSON", True, matches)
    responses.append(response)


def _check_request_journal(
    journal: str, responses: list[httpx.Response], evidence: Any
) -> None:
    request_ids = []
    lines = journal.splitlines()
    for response in responses:
        request_id = response.headers.get("X-Request-ID", "")
        try:
            request_ids.append(UUID(request_id))
        except ValueError:
            pytest.fail("Response did not contain a valid request UUID", pytrace=False)
        method = response.request.method
        path = response.request.url.path
        status = str(response.status_code)
        matched = any(
            request_id in line
            and re.search(rf"\b{method}\b", line)
            and re.search(rf"{re.escape(path)}(?![\w/?.-])", line)
            and re.search(rf"\b{status}\b", line)
            for line in lines
        )
        evidence.check(f"Request journal {method} {path} {status}", True, matched)
    evidence.check("Unique request UUIDs", len(responses), len(set(request_ids)))


def test_api_keeps_serving_through_postgresql_outage(
    tmp_path: Path, evidence: Any
) -> None:
    nonce = uuid4().hex
    password = f"m15@{nonce}:/%"
    encoded_password = quote(password, safe="")
    admin = f"m15-admin-{nonce}"
    reader = f"m15-reader-{nonce}"
    rejected = f"m15-rejected-{nonce}"
    query = f"m15-query-{nonce}"
    project_name = f"m15-{nonce[:12]}"
    env_file = tmp_path / "discovery.env"
    env_file.touch(mode=0o600)
    env_file.write_text(f"DISCOVERY_DB_PASSWORD='{password}'\n", encoding="utf-8")
    # Keep one dynamically selected host port across stop and start.
    with socket.socket() as db_port_reservation:
        db_port_reservation.bind(("127.0.0.1", 0))
        db_port = db_port_reservation.getsockname()[1]
    override = tmp_path / "publish.yaml"
    override.write_text(
        f'services:\n  {SERVICE}:\n    ports: !override\n      - "127.0.0.1:{db_port}:5432"\n',
        encoding="utf-8",
    )
    compose = [
        "docker",
        "compose",
        "--project-name",
        project_name,
        "--env-file",
        str(env_file),
        "-f",
        "compose.discovery.yaml",
        "-f",
        str(override),
    ]
    compose_env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPOSE_", "DISCOVERY_"))
    }
    database_url = f"postgresql+psycopg://discovery:{encoded_password}@127.0.0.1:{db_port}/discovery"
    api_env = {
        **compose_env,
        "DISCOVERY_DATABASE_URL": database_url,
        "DISCOVERY_API_ENABLE_ACCEPTANCE_ROUTE": "true",
        "DISCOVERY_API_ADMIN_TOKEN": admin,
        "DISCOVERY_API_READER_TOKEN": reader,
        "PYTHONUNBUFFERED": "1",
    }
    _run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        compose_env,
        "Docker daemon access",
    )
    start = [*compose, "up", "-d", "--wait", "--wait-timeout", "120", SERVICE]
    process = None
    responses: list[httpx.Response] = []
    journal = tmp_path / "uvicorn.log"
    try:
        _run(start, compose_env, "Starting isolated PostgreSQL", timeout=150)
        assert (
            _run(
                [*compose, "port", SERVICE, "5432"],
                compose_env,
                "Reading PostgreSQL address",
            ).strip()
            == f"127.0.0.1:{db_port}"
        )
        _run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            api_env,
            "Applying migrations",
        )

        with socket.socket() as api_socket, journal.open("wb") as stream:
            api_socket.bind(("127.0.0.1", 0))
            api_socket.listen()
            api_port = api_socket.getsockname()[1]
            fd = api_socket.fileno()
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "discovery.api:create_app",
                    "--factory",
                    "--fd",
                    str(fd),
                    "--workers",
                    "1",
                    "--no-access-log",
                ],
                cwd=ROOT,
                env=api_env,
                stdout=stream,
                stderr=subprocess.STDOUT,
                pass_fds=(fd,),
            )

        with httpx.Client(
            base_url=f"http://127.0.0.1:{api_port}", timeout=10, trust_env=False
        ) as client:
            live = _wait_for_status(client, process, "/health/live", 200, journal)
            _check_response(
                live, 200, evidence, responses, expected_json={"status": "live"}
            )
            ready = client.get("/health/ready")
            _check_response(
                ready, 200, evidence, responses, expected_json={"status": "ready"}
            )

            docs = client.get("/docs")
            _check_response(docs, 200, evidence, responses)
            evidence.check("Swagger UI served", True, "SwaggerUIBundle" in docs.text)
            schema_response = client.get("/openapi.json")
            _check_response(schema_response, 200, evidence, responses)
            schema = schema_response.json()
            schemes = schema["components"]["securitySchemes"]
            security = schema["paths"][ADMIN_PATH]["post"]["security"]
            evidence.check(
                "Admin operation declares HTTP Bearer security",
                True,
                bool(security)
                and all(
                    any(
                        schemes[name].get("type") == "http"
                        and schemes[name].get("scheme", "").lower() == "bearer"
                        for name in requirement
                    )
                    for requirement in security
                ),
            )

            for token, status in (
                (admin, 204),
                (None, 401),
                (rejected, 401),
                (reader, 403),
            ):
                headers = {} if token is None else {"Authorization": f"Bearer {token}"}
                response = client.post(
                    ADMIN_PATH, headers=headers, params={"filter": query}
                )
                _check_response(
                    response, status, evidence, responses, label=f"Admin check {status}"
                )
                if status == 401:
                    evidence.check(
                        "Bearer challenge",
                        "Bearer",
                        response.headers.get("WWW-Authenticate"),
                    )
                if status == 204:
                    evidence.check(
                        "Admin success has no body", True, not response.content
                    )

            _run(
                [*compose, "stop", SERVICE], compose_env, "Stopping isolated PostgreSQL"
            )
            unavailable = _wait_for_status(
                client, process, "/health/ready", 503, journal
            )
            _check_response(
                unavailable,
                503,
                evidence,
                responses,
                expected_json={"status": "unavailable"},
                label="Readiness during outage",
            )
            _check_response(
                client.get("/health/live"),
                200,
                evidence,
                responses,
                expected_json={"status": "live"},
                label="Liveness during outage",
            )

            _run(
                [*compose, "start", SERVICE],
                compose_env,
                "Starting the same PostgreSQL service",
            )
            recovered = _wait_for_status(client, process, "/health/ready", 200, journal)
            _check_response(
                recovered,
                200,
                evidence,
                responses,
                expected_json={"status": "ready"},
                label="Readiness after recovery",
            )
            evidence.check(
                "Original API process survived PostgreSQL outage",
                True,
                process.poll() is None,
            )
    finally:
        try:
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        finally:
            log = journal.read_text(encoding="utf-8") if journal.exists() else ""
            journal.unlink(missing_ok=True)
            _run(
                [*compose, "down", "--volumes", "--remove-orphans"],
                compose_env,
                "Cleaning up isolated PostgreSQL",
            )

    response_data = "\n".join(
        f"{response.headers} {response.text}" for response in responses
    )
    markers = (admin, reader, rejected, password, encoded_password, database_url, query)
    evidence.check(
        "API journal and responses contain no synthetic secrets",
        True,
        not any(marker in log or marker in response_data for marker in markers),
    )
    _check_request_journal(log, responses, evidence)
    evidence.record(
        compose_project=project_name,
        postgres_port=db_port,
        api_port=api_port,
        api_pid=process.pid,
    )
    evidence.check(
        "Recorded observations contain no synthetic secrets",
        True,
        not any(
            marker in str(evidence.observations) or marker in str(evidence.checks)
            for marker in markers
        ),
    )
