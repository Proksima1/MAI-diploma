import json
import os
import subprocess
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
AMD64_IMAGE = (
    "openmetadata/server:2.0.3@sha256:"
    "4cdc3286d7774103c353b1d6b48a48ff5c2495a9a783259617db3ca99a0a2c76"
)
APP_PASSWORD = "metadata-config-test-'\"$&\\ password"
ENVIRONMENT = {
    "METADATA_DB_ADMIN_PASSWORD": "metadata-config-admin",
    "METADATA_DB_PASSWORD": APP_PASSWORD,
}
SHARED_SETTINGS = {
    "DB_DRIVER_CLASS": "org.postgresql.Driver",
    "DB_SCHEME": "postgresql",
    "DB_HOST": "metadata-db",
    "DB_PORT": "5432",
    "DB_USER": "openmetadata",
    "OM_DATABASE": "openmetadata",
    "DB_PARAMS": "sslmode=disable",
    "SEARCH_TYPE": "opensearch",
    "ELASTICSEARCH_HOST": "search",
    "ELASTICSEARCH_PORT": "9200",
    "ELASTICSEARCH_SCHEME": "http",
    "PIPELINE_SERVICE_CLIENT_ENABLED": "false",
}


def _config(environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            os.devnull,
            "-f",
            "compose.metadata-deps.yaml",
            "-f",
            "compose.metadata.yaml",
            "config",
            "--format",
            "json",
        ],
        cwd=PROJECT_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def _environment() -> dict[str, str]:
    environment = os.environ | ENVIRONMENT
    environment.pop("OPENMETADATA_TOKEN", None)
    return environment


def test_compose_config_resolves_openmetadata_without_publisher_token(
    evidence,
) -> None:
    result = _config(_environment())

    evidence.check("combined Compose configuration exit code", 0, result.returncode)
    services = json.loads(result.stdout)["services"]
    evidence.check(
        "catalog services",
        ["metadata-db", "openmetadata", "openmetadata-migrate", "search"],
        sorted(services),
    )
    server = services["openmetadata"]
    migration = services["openmetadata-migrate"]
    for name, service in (("server", server), ("migration", migration)):
        evidence.check(
            f"{name} pinned image",
            AMD64_IMAGE,
            service["image"].removeprefix("docker.io/"),
        )
        settings = service["environment"]
        for variable, expected in SHARED_SETTINGS.items():
            evidence.check(f"{name} {variable}", expected, settings.get(variable))
        evidence.check(
            f"{name} SQL credential passes through unchanged",
            True,
            settings.get("DB_USER_PASSWORD", "").replace("$$", "$") == APP_PASSWORD,
        )
        evidence.check(
            f"{name} shared network with SQL and search",
            True,
            bool(
                service["networks"].keys()
                & services["metadata-db"]["networks"].keys()
                & services["search"]["networks"].keys()
            ),
        )
        for dependency in ("metadata-db", "search"):
            evidence.check(
                f"{name} {dependency} startup condition",
                "service_healthy",
                service["depends_on"][dependency]["condition"],
            )

    evidence.check(
        "server starts only after successful migration",
        "service_completed_successfully",
        server["depends_on"]["openmetadata-migrate"]["condition"],
    )
    evidence.check(
        "one-off migration command",
        True,
        "./bootstrap/openmetadata-ops.sh migrate" in " ".join(migration["command"]),
    )
    evidence.check("migration publishes no ports", [], migration.get("ports", []))
    evidence.check(
        "server publishes HTTP UI and REST on loopback",
        [("127.0.0.1", "8585", 8585, "tcp")],
        [
            (port["host_ip"], str(port["published"]), port["target"], port["protocol"])
            for port in server["ports"]
        ],
    )
    health = server["healthcheck"]
    evidence.check(
        "server checks internal admin health",
        True,
        "http://127.0.0.1:8586/healthcheck" in " ".join(health["test"]),
    )
    evidence.check(
        "server health check has timeout and startup grace period",
        True,
        all(
            health.get(field) not in (None, "0s")
            for field in ("timeout", "start_period")
        ),
    )


@pytest.mark.parametrize("value", [None, ""], ids=["absent", "empty"])
def test_compose_config_requires_sql_password(value: str | None, evidence) -> None:
    environment = _environment()
    if value is None:
        environment.pop("METADATA_DB_PASSWORD")
    else:
        environment["METADATA_DB_PASSWORD"] = value

    result = _config(environment)

    evidence.check("invalid SQL credential rejected", True, result.returncode != 0)
    evidence.check(
        "Compose diagnostic names missing input",
        True,
        "METADATA_DB_PASSWORD" in result.stderr,
    )
