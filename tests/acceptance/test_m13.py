import base64
import json
import os
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VERSION = "2.0.3"
DIGESTS = {
    "linux/amd64": "sha256:4cdc3286d7774103c353b1d6b48a48ff5c2495a9a783259617db3ca99a0a2c76",
    "linux/arm64": "sha256:0eb2571af7db61b5e80c8b393023110ef1d0457f24f17ef13fa789b4310034f9",
}
TABLES = "/api/v1/tables?limit=1"
HEALTHY = ("running", "healthy", 0)
MIGRATED = ("exited", "", 0)
PORT_OVERRIDE = """
services:
  openmetadata:
    ports: !override
      - "127.0.0.1::8585"
  search:
    ports: !override
      - "127.0.0.1::9200"
"""


def _docker(*arguments: str, timeout: int = 30, environment=None):
    try:
        return subprocess.run(
            ["docker", *arguments],
            cwd=PROJECT_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        pytest.fail(f"Docker {arguments[0]} command could not complete", pytrace=False)


class MetadataStack:
    def __init__(self, override: Path, evidence) -> None:
        self.project = f"m13-{uuid4().hex}"
        self.override = override
        self.evidence = evidence
        self.environment = os.environ | {
            "METADATA_DB_PASSWORD": uuid4().hex,
            "METADATA_DB_ADMIN_PASSWORD": uuid4().hex,
            "LC_ALL": "C",
        }
        self.environment.pop("OPENMETADATA_TOKEN", None)
        self.evidence.record(compose_project=self.project)

    def run(self, *arguments: str, timeout: int = 30):
        return _docker(
            "compose",
            "--env-file",
            os.devnull,
            "-p",
            self.project,
            "-f",
            "compose.metadata-deps.yaml",
            "-f",
            "compose.metadata.yaml",
            "-f",
            str(self.override),
            *arguments,
            timeout=timeout,
            environment=self.environment,
        )

    def succeed(self, *arguments: str, timeout: int = 30) -> str:
        result = self.run(*arguments, timeout=timeout)
        self.evidence.check(f"Compose {arguments[0]} exit code", 0, result.returncode)
        return result.stdout.strip()

    def up(self, *services: str) -> None:
        try:
            started = self.run(
                "up", "-d", "--wait", "--wait-timeout", "600", *services, timeout=660
            )
        finally:
            # State/health/exit codes provide diagnostics without container env or logs.
            self.evidence.record(startup_service_states=self.states())
        self.evidence.check("Compose up exit code", 0, started.returncode)

    def states(self) -> dict[str, tuple[str, str, int]]:
        output = self.succeed("ps", "--all", "--format", "json")
        rows = (
            json.loads(output)
            if output.startswith("[")
            else [json.loads(line) for line in output.splitlines()]
        )
        return {
            row["Service"]: (row["State"], row.get("Health", ""), row["ExitCode"])
            for row in rows
        }

    def wait_health(self, expected: str, *, timeout: int = 180) -> None:
        deadline = monotonic() + timeout
        while True:
            state = self.states().get("openmetadata")
            if state is not None and state[:2] == ("running", expected):
                break
            if monotonic() >= deadline:
                break
            sleep(2)
        self.evidence.check(
            f"server reaches {expected} readiness",
            ("running", expected),
            state[:2] if state is not None else None,
        )

    def client(self, service: str, target: str) -> httpx.Client:
        binding = self.succeed("port", service, target)
        host, _, port = binding.rpartition(":")
        self.evidence.check(f"{service} host binding", "127.0.0.1", host)
        return httpx.Client(
            base_url=f"http://{host}:{port}",
            timeout=10,
            trust_env=False,
            follow_redirects=True,
        )

    def verify_image(self, service: str) -> None:
        container = self.succeed("ps", "--all", "--quiet", service)
        self.evidence.check(f"{service} container selected", True, bool(container))
        inspected = _docker(
            "inspect", "--format", "{{.Config.Image}} {{.Image}}", container
        )
        self.evidence.check(f"{service} container inspection", 0, inspected.returncode)
        reference, image_id = inspected.stdout.strip().split()
        image = _docker(
            "image",
            "inspect",
            "--format",
            "{{.Os}}/{{.Architecture}} {{json .RepoDigests}}",
            image_id,
        )
        self.evidence.check(f"{service} image inspection", 0, image.returncode)
        platform, repo_digests = image.stdout.strip().split(maxsplit=1)
        self.evidence.check(f"{service} supported platform", True, platform in DIGESTS)
        expected_digest = DIGESTS[platform]
        self.evidence.check(
            f"{service} configured image reference",
            f"openmetadata/server:{VERSION}@{expected_digest}",
            reference.removeprefix("docker.io/"),
        )
        self.evidence.check(
            f"{service} actual local image digest",
            True,
            f"openmetadata/server@{expected_digest}"
            in [entry.removeprefix("docker.io/") for entry in json.loads(repo_digests)],
        )
        self.evidence.record(
            **{f"{service}_image": {"platform": platform, "digest": expected_digest}}
        )

    def verify_migration(self) -> None:
        state = self.states().get("openmetadata-migrate")
        self.evidence.record(migration_exit_code=state[2] if state else None)
        self.evidence.check("migration completed successfully", MIGRATED, state)


@pytest.fixture
def metadata_stack(tmp_path: Path, evidence, request) -> Iterator[MetadataStack]:
    evidence.check(
        "live M13 acceptance enabled", "1", os.getenv("DISCOVERY_ACCEPTANCE")
    )
    daemon = _docker("version", "--format", "{{.Server.Version}}", timeout=20)
    evidence.check(
        "Docker daemon available for live M13",
        True,
        daemon.returncode == 0 and bool(daemon.stdout.strip()),
    )
    evidence.record(docker_server_version=daemon.stdout.strip())
    override = tmp_path / "compose.m13-test.yaml"
    override.write_text(PORT_OVERRIDE + getattr(request, "param", ""), encoding="utf-8")
    stack = MetadataStack(override, evidence)
    stack.succeed("config", "--quiet")
    try:
        yield stack
    finally:
        result = stack.run("down", "--volumes", "--timeout", "15", timeout=90)
        evidence.check("remove isolated M13 project resources", 0, result.returncode)


def _bearer(jwt: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {jwt}"}


def _admin_headers(client: httpx.Client, evidence) -> dict[str, str]:
    email = os.getenv("DISCOVERY_M13_ADMIN_EMAIL", "admin@open-metadata.org")
    password = os.getenv("DISCOVERY_M13_ADMIN_PASSWORD", "admin")
    response = client.post(
        "/api/v1/users/login",
        json={"email": email, "password": base64.b64encode(password.encode()).decode()},
    )
    evidence.check("local administrator Basic Auth login", 200, response.status_code)
    return _bearer(response.json()["accessToken"])


@dataclass(frozen=True, repr=False)
class Publisher:
    bot_id: str
    user_id: str
    name: str
    jwt: str


def _publisher(client: httpx.Client, admin: dict[str, str], evidence) -> Publisher:
    name = f"publisher_{uuid4().hex}"
    role = client.get("/api/v1/roles/name/DataConsumer", headers=admin)
    evidence.check("read publisher DataConsumer role", 200, role.status_code)
    user = client.post(
        "/api/v1/users",
        headers=admin,
        json={
            "name": name,
            "email": f"{name}@example.org",
            "isBot": True,
            "authenticationMechanism": {
                "authType": "JWT",
                "config": {"JWTTokenExpiry": "OneHour"},
            },
            "isAdmin": False,
            "roles": [role.json()["id"]],
        },
    )
    evidence.check("create publisher bot user", 201, user.status_code)
    user_id = user.json()["id"]
    bot = client.post(
        "/api/v1/bots", headers=admin, json={"name": name, "botUser": name}
    )
    evidence.check("create distinct publisher bot", 201, bot.status_code)
    bot_id = str(UUID(bot.json()["id"]))
    evidence.check("bot points to publisher user", user_id, bot.json()["botUser"]["id"])
    response = client.post(
        "/api/v1/users/generateToken",
        headers=admin,
        json={"id": user_id, "JWTTokenExpiry": "OneHour"},
    )
    evidence.check("issue publisher JWT", 200, response.status_code)
    jwt = response.json().get("JWTToken", "")
    evidence.check("issuance returned a signed JWT", True, jwt.count(".") == 2)
    evidence.record(publisher_id=bot_id, publisher_user_id=user_id)
    return Publisher(bot_id, user_id, name, jwt)


def _verify_identity(client: httpx.Client, publisher: Publisher, evidence) -> None:
    response = client.get("/api/v1/users/loggedInUser", headers=_bearer(publisher.jwt))
    evidence.check("publisher identity HTTP status", 200, response.status_code)
    user = response.json()
    evidence.check("publisher user ID", publisher.user_id, user["id"])
    evidence.check("publisher user name", publisher.name, user["name"])
    evidence.check("publisher identity is a bot", True, user.get("isBot"))
    evidence.check(
        "publisher has no administrator flag", False, user.get("isAdmin", False)
    )


def _protected_read(
    client: httpx.Client, publisher: Publisher, evidence, phase: str
) -> None:
    response = client.get(TABLES, headers=_bearer(publisher.jwt))
    evidence.check(f"publisher tables read ({phase})", 200, response.status_code)
    body = response.json()
    evidence.check(
        f"publisher tables response shape ({phase})",
        True,
        isinstance(body.get("data"), list)
        and len(body["data"]) <= 1
        and isinstance(body.get("paging"), dict)
        and isinstance(body["paging"].get("total"), int),
    )


def _verify_catalog(client: httpx.Client, stack: MetadataStack, evidence) -> None:
    ui = client.get("/")
    evidence.check("catalog UI HTTP status", 200, ui.status_code)
    evidence.check(
        "catalog UI content type", True, "text/html" in ui.headers["Content-Type"]
    )
    evidence.check("OpenMetadata UI HTML", True, "openmetadata" in ui.text.lower())
    version = client.get("/api/v1/system/version")
    evidence.check("catalog version HTTP status", 200, version.status_code)
    evidence.check("catalog API version", VERSION, version.json()["version"])
    evidence.record(openmetadata_version=VERSION)
    pipeline_enabled = stack.succeed(
        "exec", "-T", "openmetadata", "printenv", "PIPELINE_SERVICE_CLIENT_ENABLED"
    )
    evidence.check("deployed pipeline client disabled", "false", pipeline_enabled)
    schema = stack.succeed(
        "exec",
        "-T",
        "metadata-db",
        "sh",
        "-c",
        'PGPASSWORD="$METADATA_DB_PASSWORD" exec psql -XAtw -h 127.0.0.1 '
        "-U openmetadata -d openmetadata -v ON_ERROR_STOP=1 "
        "-c 'SELECT to_regclass($$public.table_entity$$) IS NOT NULL "
        "AND to_regclass($$public.user_entity$$) IS NOT NULL'",
    )
    evidence.check("migrations created catalog entities in PostgreSQL", "t", schema)
    with stack.client("search", "9200") as search:
        indices = search.get("/_cat/indices", params={"format": "json", "h": "index"})
        evidence.check("OpenSearch index list HTTP status", 200, indices.status_code)
        evidence.check(
            "catalog created a table search index",
            True,
            any("table_search_index" in row["index"] for row in indices.json()),
        )


def _verify_workflows(client: httpx.Client, admin: dict[str, str], evidence) -> None:
    response = client.get(
        "/api/v1/services/ingestionPipelines", params={"limit": 100}, headers=admin
    )
    evidence.check("ingestion workflows HTTP status", 200, response.status_code)
    workflows = response.json()
    evidence.check(
        "all workflows fit in response", None, workflows["paging"].get("after")
    )
    forbidden = {"profiler", "sampling"}
    evidence.check(
        "clean catalog has no profiler or sampling pipelines",
        [],
        sorted({item["pipelineType"] for item in workflows["data"]} & forbidden),
    )


def test_catalog_initializes_and_preserves_publisher(
    metadata_stack: MetadataStack, evidence
) -> None:
    stack = metadata_stack
    stack.up()
    states = stack.states()
    evidence.check(
        "running catalog project services",
        ["metadata-db", "openmetadata", "openmetadata-migrate", "search"],
        sorted(states),
    )
    for service in ("metadata-db", "search", "openmetadata"):
        evidence.check(f"{service} initial readiness", HEALTHY, states.get(service))
    stack.verify_migration()
    for service in ("openmetadata-migrate", "openmetadata"):
        stack.verify_image(service)

    with stack.client("openmetadata", "8585") as client:
        _verify_catalog(client, stack, evidence)
        admin = _admin_headers(client, evidence)
        _verify_workflows(client, admin, evidence)
        publisher = _publisher(client, admin, evidence)
        _verify_identity(client, publisher, evidence)
        _protected_read(client, publisher, evidence, "initial startup")
        for label, headers in (
            ("invalid Bearer", _bearer("not-a-valid-jwt")),
            ("missing Bearer", {}),
        ):
            response = client.get(TABLES, headers=headers)
            evidence.check(f"tables read rejects {label}", 401, response.status_code)
        port_before_restart = client.base_url.port

    stack.succeed("restart", "openmetadata", timeout=60)
    stack.wait_health("healthy")
    with stack.client("openmetadata", "8585") as client:
        evidence.record(
            metadata_port_before_restart=port_before_restart,
            metadata_port_after_restart=client.base_url.port,
        )
        _protected_read(client, publisher, evidence, "server-only restart")
        _verify_identity(client, publisher, evidence)

    stack.succeed("stop", "openmetadata")
    stack.succeed("rm", "--force", "openmetadata-migrate")
    stack.up()
    stack.verify_migration()
    with stack.client("openmetadata", "8585") as client:
        _protected_read(client, publisher, evidence, "repeated migration")
        _verify_identity(client, publisher, evidence)
        bot = client.get(
            f"/api/v1/bots/name/{publisher.name}",
            headers=_admin_headers(client, evidence),
        )
        evidence.check("publisher bot after repeated migration", 200, bot.status_code)
        evidence.check("persisted publisher bot ID", publisher.bot_id, bot.json()["id"])


def test_catalog_loses_readiness_and_recovers_after_sql_returns(
    metadata_stack: MetadataStack, evidence
) -> None:
    stack = metadata_stack
    stack.up()
    with stack.client("openmetadata", "8585") as client:
        publisher = _publisher(client, _admin_headers(client, evidence), evidence)
        _protected_read(client, publisher, evidence, "before SQL outage")
        stack.succeed("stop", "metadata-db")
        stack.wait_health("unhealthy")
        stack.up("metadata-db")
        stack.wait_health("healthy")
        _protected_read(client, publisher, evidence, "after SQL recovery")


@pytest.mark.parametrize(
    "metadata_stack",
    [
        (
            '  metadata-db:\n    command: ["postgres", "-c", "port=5433"]\n'
            "    healthcheck:\n      start_period: 0s\n"
            "      interval: 1s\n      retries: 3\n"
        )
    ],
    indirect=True,
    ids=["unhealthy-sql"],
)
def test_catalog_waits_for_database_readiness_on_clean_start(
    metadata_stack: MetadataStack, evidence
) -> None:
    result = metadata_stack.run("up", "-d", timeout=300)

    evidence.check(
        "startup rejected unhealthy SQL dependency", True, result.returncode != 0
    )
    states = metadata_stack.states()
    evidence.check(
        "SQL dependency reports unhealthy",
        ("running", "unhealthy", 0),
        states.get("metadata-db"),
    )
    for service in ("openmetadata-migrate", "openmetadata"):
        evidence.check(
            f"{service} startup held while SQL is unhealthy",
            True,
            states.get(service, ("", "", 0))[0] in {"", "created"},
        )


@pytest.mark.parametrize(
    "metadata_stack",
    [
        (
            "  openmetadata-migrate:\n    environment:\n"
            "      DB_USER_PASSWORD: intentionally-wrong-migration-password\n"
        )
    ],
    indirect=True,
    ids=["incorrect-migration-credential"],
)
def test_failed_migration_blocks_catalog_start(
    metadata_stack: MetadataStack, evidence
) -> None:
    stack = metadata_stack
    stack.up("metadata-db", "search")

    result = stack.run("up", "-d", timeout=300)

    evidence.check("startup rejected failed migration", True, result.returncode != 0)
    states = stack.states()
    evidence.check("SQL remained healthy", HEALTHY, states.get("metadata-db"))
    evidence.check("search remained healthy", HEALTHY, states.get("search"))
    state, _, exit_code = states.get("openmetadata-migrate", ("", "", 0))
    evidence.record(migration_exit_code=exit_code)
    evidence.check("migration job exited", "exited", state)
    evidence.check("migration exit code is nonzero", True, exit_code != 0)
    evidence.check(
        "server remained blocked after failed migration",
        True,
        states.get("openmetadata", ("", "", 0))[0] in {"", "created"},
    )
