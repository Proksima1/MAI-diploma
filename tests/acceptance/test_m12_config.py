import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_IMAGE = "postgres:15.18@sha256:6eb0add3b77c081df18aa518ce43df58fdcc40f2e6d868a6fd08038dc7acd425"
SEARCH_IMAGE = (
    "opensearchproject/opensearch:3.4.0@sha256:"
    "1647ce2e07371f1ac8bbad28890a64ef77c5a694a61f656120f0ace09e66bf48"
)
METADATA_PASSWORDS = {
    "METADATA_DB_PASSWORD": "metadata-test-'\"$&\\ password",
    "METADATA_DB_ADMIN_PASSWORD": "metadata-admin-test-password",
}


def _config(
    environment: dict[str, str], *options: str
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            os.devnull,
            *options,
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


def _data_volume(service: dict[str, Any], destination: str) -> str:
    mounts = [
        mount
        for mount in service["volumes"]
        if mount["type"] == "volume" and mount["target"] == destination
    ]
    (mount,) = mounts
    return str(mount["source"])


class TestMetadataDependenciesCompose:
    def test_standalone_configuration_defines_isolated_dependencies(self) -> None:
        result = _config(
            os.environ | METADATA_PASSWORDS, "-f", "compose.metadata-deps.yaml"
        )

        assert result.returncode == 0, (
            "standalone metadata dependencies failed Compose validation"
        )
        model = json.loads(result.stdout)
        assert set(model["services"]) == {"metadata-db", "search"}
        database = model["services"]["metadata-db"]
        search = model["services"]["search"]
        assert database["image"] == POSTGRES_IMAGE
        assert search["image"] == SEARCH_IMAGE
        assert not database.get("ports", [])
        (port,) = search["ports"]
        assert (port["host_ip"], str(port["published"]), port["target"]) == (
            "127.0.0.1",
            "9200",
            9200,
        )

        postgres_volume = _data_volume(database, "/var/lib/postgresql/data")
        search_volume = _data_volume(search, "/usr/share/opensearch/data")
        assert postgres_volume != search_volume
        assert set(model["volumes"]) == {postgres_volume, search_volume}
        assert all(
            volume["name"] == f"{model['name']}_{alias}"
            for alias, volume in model["volumes"].items()
        )
        for service in (database, search):
            assert "container_name" not in service
            assert set(service["networks"]) == {"default"}

        assert any(
            mount["type"] == "bind"
            and mount["target"].startswith("/docker-entrypoint-initdb.d")
            and Path(mount["source"]).is_relative_to(
                PROJECT_ROOT / "deploy/metadata-deps"
            )
            and Path(mount["source"]).exists()
            for mount in database["volumes"]
        )
        # Compose config doubles dollar signs so the rendered model can be reloaded.
        assert (
            database["environment"]["METADATA_DB_PASSWORD"].replace("$$", "$")
            == METADATA_PASSWORDS["METADATA_DB_PASSWORD"]
        ), "application password was not passed unchanged"
        assert (
            database["environment"]["POSTGRES_PASSWORD"].replace("$$", "$")
            == METADATA_PASSWORDS["METADATA_DB_ADMIN_PASSWORD"]
        ), "administrator password was not passed unchanged"
        postgres_probe = " ".join(database["healthcheck"]["test"])
        assert all(
            piece in postgres_probe for piece in ("psql", "openmetadata", "SELECT 1")
        )
        assert "METADATA_DB_PASSWORD" in postgres_probe
        assert METADATA_PASSWORDS["METADATA_DB_PASSWORD"] not in postgres_probe.replace(
            "$$", "$"
        )

        search_environment = search["environment"]
        assert search_environment["discovery.type"] == "single-node"
        assert search_environment["DISABLE_INSTALL_DEMO_CONFIG"] == "true"
        assert search_environment["DISABLE_SECURITY_PLUGIN"] == "true"
        heap = search_environment["OPENSEARCH_JAVA_OPTS"].split()
        (minimum,) = [
            option.removeprefix("-Xms") for option in heap if option.startswith("-Xms")
        ]
        (maximum,) = [
            option.removeprefix("-Xmx") for option in heap if option.startswith("-Xmx")
        ]
        assert minimum == maximum != ""
        search_probe = " ".join(search["healthcheck"]["test"])
        assert all(
            piece in search_probe
            for piece in ("/_cluster/health", "wait_for_status=yellow", "timeout=")
        )

    @pytest.mark.parametrize("variable", METADATA_PASSWORDS)
    @pytest.mark.parametrize("value", [None, ""], ids=["absent", "empty"])
    def test_config_rejects_invalid_required_password(
        self, variable: str, value: str | None
    ) -> None:
        environment = os.environ | METADATA_PASSWORDS
        if value is None:
            environment.pop(variable)
        else:
            environment[variable] = value

        result = _config(environment, "-f", "compose.metadata-deps.yaml")

        assert result.returncode != 0
        assert variable in result.stderr

    def test_combined_compose_keeps_database_and_search_volumes_independent(
        self,
    ) -> None:
        environment = (
            os.environ
            | METADATA_PASSWORDS
            | {
                "DISCOVERY_DB_PASSWORD": "discovery-test-password",
            }
        )

        result = _config(
            environment,
            "-f",
            "compose.discovery.yaml",
            "-f",
            "compose.metadata-deps.yaml",
        )

        assert result.returncode == 0, (
            "combined Compose configuration failed validation"
        )
        model = json.loads(result.stdout)
        services = model["services"]
        assert {"discovery-db", "metadata-db", "search"} <= services.keys()
        aliases = {
            _data_volume(services[name], "/var/lib/postgresql/data")
            for name in ("discovery-db", "metadata-db")
        }
        aliases.add(_data_volume(services["search"], "/usr/share/opensearch/data"))
        assert len(aliases) == 3
        assert len({model["volumes"][alias]["name"] for alias in aliases}) == 3
        assert all(
            "container_name" not in services[name] for name in ("metadata-db", "search")
        )
