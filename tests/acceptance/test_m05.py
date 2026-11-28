import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
WAREHOUSE_PATH = "/management/v1/warehouse"
CONFIG_PATH = "/catalog/v1/config"
COMPOSE = ("docker", "compose")


def _run(*command, env=None, timeout=150):
    return subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def _require_success(evidence, action, result):
    evidence.check(action, 0, result.returncode)
    return result.stdout


def _service_state(evidence, service, format_string):
    container = _require_success(
        evidence,
        f"find {service} container",
        _run(*COMPOSE, "ps", "--all", "--quiet", service),
    ).strip()
    assert container
    return _require_success(
        evidence,
        f"inspect {service} container",
        _run("docker", "inspect", "--format", format_string, container),
    ).strip()


def _get_json(client, evidence, path, *, params=None):
    response = client.get(path, params=params)
    evidence.check(f"GET {path} status", 200, response.status_code)
    return response.json()


def _warehouse_state(client, evidence, profile):
    warehouses = _get_json(client, evidence, WAREHOUSE_PATH)["warehouses"]
    matches = [
        warehouse
        for warehouse in warehouses
        if warehouse.get("name", warehouse.get("warehouse-name")) == "discovery"
    ]
    evidence.check("discovery warehouse count", 1, len(matches))
    warehouse = matches[0]
    warehouse_id = warehouse.get("id") or warehouse["warehouse-id"]
    assert UUID(warehouse_id).int != 0
    if "storage-profile" not in warehouse:
        warehouse = _get_json(client, evidence, f"{WAREHOUSE_PATH}/{warehouse_id}")
    observed_profile = {key: warehouse["storage-profile"][key] for key in profile}

    def root_endpoint(endpoint):
        parts = urlsplit(endpoint)
        return urlunsplit(parts._replace(path="" if parts.path == "/" else parts.path))

    expected_profile = {**profile, "endpoint": root_endpoint(profile["endpoint"])}
    observed_profile["endpoint"] = root_endpoint(observed_profile["endpoint"])
    evidence.check("warehouse storage profile", expected_profile, observed_profile)

    config = _get_json(client, evidence, CONFIG_PATH, params={"warehouse": "discovery"})
    prefix = (config.get("defaults", {}) | config.get("overrides", {}))["prefix"]
    assert prefix
    namespaces = _get_json(client, evidence, f"/catalog/v1/{prefix}/namespaces")
    evidence.check("namespace demo present", True, ["demo"] in namespaces["namespaces"])
    return warehouse_id


def _wait_for_catalog(client, httpx):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            response = client.get(CONFIG_PATH, params={"warehouse": "discovery"})
            if response.status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    pytest.fail("Lakekeeper did not return catalog configuration after restart")


def test_catalog_bootstrap_persists_across_restart_and_rejects_wrong_profile(evidence):
    if os.getenv("DISCOVERY_ACCEPTANCE") != "1":
        pytest.fail(
            "M05 live acceptance requires DISCOVERY_ACCEPTANCE=1 and a Docker daemon"
        )

    import httpx

    environment = os.environ.copy()
    base_url = environment.get("LAKEKEEPER_URL", "http://localhost:8181")
    profile = {
        "bucket": environment.get("S3_BUCKET", "discovery-test"),
        "region": environment.get("S3_REGION", "us-east-1"),
        "endpoint": environment.get(
            "LAKEKEEPER_STORAGE_ENDPOINT", "http://storage:8333"
        ),
    }
    cli = (sys.executable, "-m", "discovery.catalog_bootstrap")

    _require_success(
        evidence, "validate compose config", _run(*COMPOSE, "config", "--quiet")
    )
    _require_success(
        evidence,
        "start storage and Lakekeeper",
        _run(
            *COMPOSE,
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "120",
            "storage",
            "lakekeeper",
        ),
    )
    for service in ("catalog-db", "lakekeeper"):
        health = _service_state(evidence, service, "{{.State.Health.Status}}")
        evidence.check(f"{service} is healthy", "healthy", health)
    migration = _service_state(
        evidence, "catalog-migrate", "{{.State.Status}} {{.State.ExitCode}}"
    )
    evidence.check("catalog migration finished successfully", "exited 0", migration)
    image = _service_state(evidence, "lakekeeper", "{{.Config.Image}}")
    evidence.check(
        "pinned Lakekeeper image", "quay.io/lakekeeper/catalog:v0.13.3", image
    )

    with httpx.Client(base_url=base_url, timeout=5) as client:
        _require_success(
            evidence, "first catalog bootstrap exit code", _run(*cli, env=environment)
        )
        initial_id = _warehouse_state(client, evidence, profile)

        _require_success(
            evidence,
            "repeated catalog bootstrap exit code",
            _run(*cli, env=environment),
        )
        repeated_id = _warehouse_state(client, evidence, profile)
        evidence.check("warehouse ID after repeated bootstrap", initial_id, repeated_id)

        _require_success(
            evidence, "restart Lakekeeper", _run(*COMPOSE, "restart", "lakekeeper")
        )
        _wait_for_catalog(client, httpx)
        restarted_id = _warehouse_state(client, evidence, profile)
        evidence.check(
            "warehouse ID after Lakekeeper restart", initial_id, restarted_id
        )

        bad_environment = environment | {
            "LAKEKEEPER_STORAGE_ENDPOINT": "http://storage:1"
        }
        failure = _run(*cli, env=bad_environment)
        evidence.check("wrong storage profile rejected", True, failure.returncode != 0)
        diagnostic = (failure.stdout + failure.stderr).lower()
        evidence.check("failure names warehouse stage", True, "warehouse" in diagnostic)
        for variable in ("S3_ACCESS_KEY", "S3_SECRET_KEY"):
            credential = environment.get(variable)
            if credential:
                evidence.check(
                    f"diagnostic redacts {variable}",
                    True,
                    credential.lower() not in diagnostic,
                )
        unchanged_id = _warehouse_state(client, evidence, profile)
        evidence.check(
            "warehouse ID preserved after failed bootstrap", initial_id, unchanged_id
        )

    evidence.record(
        lakekeeper_image=image,
        warehouse_name="discovery",
        warehouse_id=initial_id,
        warehouse_id_after_restart=restarted_id,
        namespace=["demo"],
        storage_profile=profile,
        failed_bootstrap_exit_code=failure.returncode,
    )
