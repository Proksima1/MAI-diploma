import json
import runpy
import sys
from functools import partial
from math import isfinite

import httpx
import pytest

INFO = "/management/v1/info"
BOOTSTRAP = "/management/v1/bootstrap"
WAREHOUSE = "/management/v1/warehouse"
CONFIG = "/catalog/v1/config"
NAMESPACES = "/catalog/v1/catalog-route/namespaces"
PROJECT_ID = "00000000-0000-0000-0000-000000000000"
WAREHOUSE_ID = "12345678-1234-4123-8123-123456789abc"
ACCESS_KEY = "catalog-test-access-key"
SECRET_KEY = "catalog-test-secret-key"
PROFILE = {
    "type": "s3",
    "bucket": "discovery-test",
    "region": "us-east-1",
    "endpoint": "http://storage:8333",
    "flavor": "s3-compat",
    "path-style-access": True,
    "sts-enabled": False,
    "remote-signing-enabled": False,
}


class Catalog:
    def __init__(self):
        self.bootstrapped = False
        self.warehouses = []
        self.namespaces = []
        self.requests = []
        self.conflicts = set()
        self.failures = {}

    def __call__(self, request):
        route = (request.method, request.url.path)
        self.requests.append(request)
        if route in self.failures:
            failure = self.failures[route]
            if failure == "timeout":
                raise httpx.ReadTimeout("simulated read timeout", request=request)
            return failure
        if route == ("GET", INFO):
            return httpx.Response(
                200,
                json={
                    "bootstrapped": self.bootstrapped,
                    "default-project-id": PROJECT_ID,
                },
            )
        if route == ("POST", BOOTSTRAP):
            self.bootstrapped = True
            return httpx.Response(409 if route in self.conflicts else 204)
        if route == ("GET", WAREHOUSE):
            return httpx.Response(200, json={"warehouses": self.warehouses})
        if route == ("POST", WAREHOUSE):
            self.add_warehouse()
            status = 409 if route in self.conflicts else 201
            return httpx.Response(status, json={"warehouse-id": WAREHOUSE_ID})
        if route == ("GET", f"{WAREHOUSE}/{WAREHOUSE_ID}"):
            return httpx.Response(200, json=self.warehouses[0])
        if route == ("GET", CONFIG):
            return httpx.Response(
                200,
                json={
                    "defaults": {"prefix": "wrong-route"},
                    "overrides": {"prefix": "catalog-route"},
                },
            )
        if route == ("GET", NAMESPACES):
            return httpx.Response(200, json={"namespaces": self.namespaces})
        if route == ("POST", NAMESPACES):
            self.namespaces.append(["demo"])
            return httpx.Response(
                409 if route in self.conflicts else 200, json={"namespace": ["demo"]}
            )
        raise AssertionError(f"unexpected route: {route}")

    def add_warehouse(self, **profile_overrides):
        self.warehouses.append(
            {
                "id": WAREHOUSE_ID,
                "warehouse-id": WAREHOUSE_ID,
                "name": "discovery",
                "warehouse-name": "discovery",
                "project-id": PROJECT_ID,
                "status": "active",
                "storage-profile": PROFILE | profile_overrides,
            }
        )

    @property
    def methods_and_paths(self):
        return [(request.method, request.url.path) for request in self.requests]

    @property
    def posts(self):
        return {
            request.url.path: json.loads(request.content)
            for request in self.requests
            if request.method == "POST"
        }


@pytest.fixture
def catalog(monkeypatch):
    catalog = Catalog()
    transport = httpx.MockTransport(catalog)
    monkeypatch.setattr(httpx, "Client", partial(httpx.Client, transport=transport))
    monkeypatch.setattr(sys, "argv", ["discovery.catalog_bootstrap"])
    monkeypatch.setenv("S3_ACCESS_KEY", ACCESS_KEY)
    monkeypatch.setenv("S3_SECRET_KEY", SECRET_KEY)
    monkeypatch.setenv("S3_ENDPOINT", "http://localhost:8333")
    for variable in (
        "LAKEKEEPER_URL",
        "LAKEKEEPER_STORAGE_ENDPOINT",
        "S3_BUCKET",
        "S3_REGION",
    ):
        monkeypatch.delenv(variable, raising=False)
    return catalog


def run_bootstrap():
    try:
        runpy.run_module("discovery.catalog_bootstrap", run_name="__main__")
    except SystemExit as exit_status:
        return exit_status.code or 0
    return 0


class TestCatalogBootstrap:
    def test_creates_warehouse_and_namespace_from_empty_catalog(self, catalog):
        expected_posts: dict[str, dict[str, object]] = {
            BOOTSTRAP: {"accept-terms-of-use": True},
            WAREHOUSE: {
                "warehouse-name": "discovery",
                "storage-profile": PROFILE,
                "storage-credential": {
                    "type": "s3",
                    "credential-type": "access-key",
                    "aws-access-key-id": ACCESS_KEY,
                    "aws-secret-access-key": SECRET_KEY,
                },
            },
            NAMESPACES: {"namespace": ["demo"]},
        }

        exit_status = run_bootstrap()

        assert exit_status == 0
        assert [
            path for method, path in catalog.methods_and_paths if method == "POST"
        ] == list(expected_posts)
        assert catalog.posts[BOOTSTRAP] == expected_posts[BOOTSTRAP]
        assert catalog.posts[NAMESPACES] == expected_posts[NAMESPACES]
        warehouse_post = catalog.posts[WAREHOUSE]
        assert warehouse_post["warehouse-name"] == "discovery"
        assert (
            warehouse_post["storage-credential"]
            == expected_posts[WAREHOUSE]["storage-credential"]
        )
        assert {
            key: warehouse_post["storage-profile"][key] for key in PROFILE
        } == PROFILE
        assert catalog.methods_and_paths[-1] == ("GET", NAMESPACES)
        [config_request] = [
            request for request in catalog.requests if request.url.path == CONFIG
        ]
        assert config_request.url.params["warehouse"] == "discovery"
        for request in catalog.requests:
            assert request.url.host == "localhost"
            assert request.url.port == 8181
            assert all(
                timeout is not None and isfinite(timeout) and timeout > 0
                for timeout in request.extensions["timeout"].values()
            )

    @pytest.mark.parametrize("namespaces", [[], [["demo"]]], ids=["partial", "ready"])
    def test_resumes_only_unfinished_stages(self, catalog, namespaces):
        catalog.bootstrapped = True
        catalog.add_warehouse()
        catalog.namespaces = namespaces.copy()

        exit_status = run_bootstrap()

        assert exit_status == 0
        assert set(catalog.posts) == (set() if namespaces else {NAMESPACES})
        assert catalog.namespaces == [["demo"]]
        assert catalog.methods_and_paths[-1] == ("GET", NAMESPACES)

    def test_conflicts_continue_after_reads_confirm_state(self, catalog):
        catalog.conflicts = {
            ("POST", path) for path in (BOOTSTRAP, WAREHOUSE, NAMESPACES)
        }

        exit_status = run_bootstrap()

        assert exit_status == 0
        routes = catalog.methods_and_paths
        for creation, confirmation in (
            (BOOTSTRAP, INFO),
            (WAREHOUSE, WAREHOUSE),
            (NAMESPACES, NAMESPACES),
        ):
            assert ("GET", confirmation) in routes[
                routes.index(("POST", creation)) + 1 :
            ]

    def test_unconfirmed_namespace_conflict_fails(self, catalog, capsys):
        catalog.bootstrapped = True
        catalog.add_warehouse()
        catalog.failures["POST", NAMESPACES] = httpx.Response(409)

        exit_status = run_bootstrap()

        assert exit_status != 0
        assert catalog.methods_and_paths[-1] == ("GET", NAMESPACES)
        captured = capsys.readouterr()
        assert "namespace" in (captured.out + captured.err).lower()

    @pytest.mark.parametrize(
        ("response", "status"),
        [
            (httpx.Response(403, text=SECRET_KEY), "403"),
            (httpx.Response(503, text=ACCESS_KEY), "503"),
            (httpx.Response(200, text="unexpected content"), "200"),
            ("timeout", None),
        ],
        ids=["forbidden", "unavailable", "non-json", "timeout"],
    )
    def test_warehouse_read_failure_stops_bootstrap(
        self, catalog, capsys, response, status
    ):
        catalog.bootstrapped = True
        catalog.failures["GET", WAREHOUSE] = response

        exit_status = run_bootstrap()

        assert exit_status != 0
        assert catalog.methods_and_paths[-1] == ("GET", WAREHOUSE)
        assert not catalog.posts
        captured = capsys.readouterr()
        diagnostic = captured.out + captured.err
        assert "warehouse" in diagnostic.lower()
        if status:
            assert status in diagnostic
        assert ACCESS_KEY not in diagnostic
        assert SECRET_KEY not in diagnostic

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("bucket", "different"),
            ("region", "different"),
            ("endpoint", "http://different:8333"),
        ],
    )
    def test_mismatched_storage_profile_stops_before_namespace(
        self, catalog, capsys, field, value
    ):
        catalog.bootstrapped = True
        catalog.add_warehouse(**{field: value})

        exit_status = run_bootstrap()

        assert exit_status != 0
        assert not catalog.posts
        assert ("GET", CONFIG) not in catalog.methods_and_paths
        captured = capsys.readouterr()
        assert "warehouse" in (captured.out + captured.err).lower()

    def test_duplicate_warehouse_names_rejected(self, catalog):
        catalog.bootstrapped = True
        catalog.add_warehouse()
        catalog.add_warehouse()
        other_id = "abcdef01-1234-4123-8123-123456789abc"
        catalog.warehouses[1].update({"id": other_id, "warehouse-id": other_id})

        exit_status = run_bootstrap()

        assert exit_status != 0
        assert not catalog.posts
        assert ("GET", CONFIG) not in catalog.methods_and_paths

    @pytest.mark.parametrize("variable", ["S3_ACCESS_KEY", "S3_SECRET_KEY"])
    def test_missing_storage_credential_prevents_creation(
        self, catalog, monkeypatch, capsys, variable
    ):
        monkeypatch.delenv(variable)

        exit_status = run_bootstrap()

        assert exit_status != 0
        assert ("POST", WAREHOUSE) not in catalog.methods_and_paths
        captured = capsys.readouterr()
        diagnostic = captured.out + captured.err
        assert variable in diagnostic
        assert ACCESS_KEY not in diagnostic
        assert SECRET_KEY not in diagnostic
