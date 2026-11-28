"""Prepare the local Lakekeeper catalog and verify the resulting REST routes."""

import os
import sys
from dataclasses import dataclass, field
from urllib.parse import quote

import httpx

MANAGEMENT_PATH = "/management/v1"
CATALOG_PATH = "/catalog/v1"
REQUEST_TIMEOUT = 30.0
CONFLICT = httpx.codes.CONFLICT


class CatalogBootstrapError(RuntimeError):
    """A catalog preparation step failed."""


@dataclass(frozen=True)
class CatalogSettings:
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    url: str = "http://localhost:8181"
    warehouse: str = "discovery"
    namespace: str = "demo"
    storage_endpoint: str = "http://storage:8333"
    bucket: str = "discovery-test"
    region: str = "us-east-1"

    @classmethod
    def from_env(cls) -> "CatalogSettings":
        return cls(
            access_key=os.getenv("S3_ACCESS_KEY", ""),
            secret_key=os.getenv("S3_SECRET_KEY", ""),
            url=os.getenv("LAKEKEEPER_URL", cls.url),
            warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", cls.warehouse),
            namespace=os.getenv("LAKEKEEPER_NAMESPACE", cls.namespace),
            storage_endpoint=os.getenv(
                "LAKEKEEPER_STORAGE_ENDPOINT", cls.storage_endpoint
            ),
            bucket=os.getenv("S3_BUCKET", cls.bucket),
            region=os.getenv("S3_REGION", cls.region),
        )

    def storage_profile(self) -> dict[str, str | bool]:
        return {
            "type": "s3",
            "bucket": self.bucket,
            "region": self.region,
            "endpoint": self.storage_endpoint,
            "flavor": "s3-compat",
            "path-style-access": True,
            "sts-enabled": False,
            "remote-signing-enabled": False,
        }


def _error(stage: str, detail: str, status: int | None = None) -> CatalogBootstrapError:
    http_status = f" (HTTP {status})" if status is not None else ""
    return CatalogBootstrapError(f"{stage}{http_status}: {detail}")


def _request(
    client: httpx.Client,
    stage: str,
    method: str,
    path: str,
    *,
    payload: dict[str, object] | None = None,
    params: dict[str, str] | None = None,
) -> httpx.Response:
    try:
        response = client.request(
            method, path, json=payload, params=params, timeout=REQUEST_TIMEOUT
        )
    except httpx.TimeoutException:
        raise _error(stage, "request timed out") from None
    except (httpx.RequestError, httpx.InvalidURL):
        raise _error(stage, "request failed") from None
    if response.is_success or (method == "POST" and response.status_code == CONFLICT):
        return response
    raise _error(stage, "request failed", response.status_code)


def _read_object(response: httpx.Response, stage: str) -> dict[str, object]:
    try:
        body = response.json()
    except ValueError:
        raise _error(stage, "invalid JSON response", response.status_code) from None
    if not isinstance(body, dict):
        raise _error(stage, "expected a JSON object", response.status_code)
    return body


def _is_bootstrapped(client: httpx.Client) -> bool:
    stage = "bootstrap info"
    response = _request(client, stage, "GET", f"{MANAGEMENT_PATH}/info")
    status = _read_object(response, stage).get("bootstrapped")
    if not isinstance(status, bool):
        raise _error(
            stage, "expected a boolean bootstrapped field", response.status_code
        )
    return status


def _ensure_bootstrapped(client: httpx.Client) -> None:
    if _is_bootstrapped(client):
        return
    stage = "bootstrap"
    response = _request(
        client,
        stage,
        "POST",
        f"{MANAGEMENT_PATH}/bootstrap",
        payload={"accept-terms-of-use": True},
    )
    if response.status_code == CONFLICT and not _is_bootstrapped(client):
        raise _error(stage, "catalog initialization could not be confirmed", CONFLICT)


def _find_warehouse(
    client: httpx.Client, name: str
) -> tuple[dict[str, object] | None, int]:
    stage = "warehouse list"
    response = _request(client, stage, "GET", f"{MANAGEMENT_PATH}/warehouse")
    warehouses = _read_object(response, stage).get("warehouses")
    if not isinstance(warehouses, list):
        raise _error(stage, "expected a warehouses array", response.status_code)

    matches = []
    for warehouse in warehouses:
        if not isinstance(warehouse, dict):
            raise _error(stage, "expected a warehouse object", response.status_code)
        warehouse_name = warehouse.get("name", warehouse.get("warehouse-name"))
        if not isinstance(warehouse_name, str) or not warehouse_name:
            raise _error(stage, "expected a warehouse name", response.status_code)
        if warehouse_name == name:
            matches.append(warehouse)

    if len(matches) > 1:
        raise _error(
            stage, "multiple warehouses match the configured name", response.status_code
        )
    return (matches[0] if matches else None), response.status_code


def _verify_warehouse(
    client: httpx.Client,
    settings: CatalogSettings,
    warehouse: dict[str, object],
    status: int,
) -> str:
    stage = "warehouse profile"
    warehouse_id = warehouse.get("warehouse-id", warehouse.get("id"))
    if not isinstance(warehouse_id, str) or not warehouse_id:
        raise _error(stage, "expected a warehouse ID", status)

    profile = warehouse.get("storage-profile")
    if "storage-profile" not in warehouse:
        path = f"{MANAGEMENT_PATH}/warehouse/{quote(warehouse_id, safe='')}"
        response = _request(client, stage, "GET", path)
        profile = _read_object(response, stage).get("storage-profile")
        status = response.status_code
    if not isinstance(profile, dict):
        raise _error(stage, "expected a storage-profile object", status)

    expected_values = {
        "bucket": settings.bucket,
        "region": settings.region,
        "endpoint": settings.storage_endpoint,
    }
    for key, expected in expected_values.items():
        actual = profile.get(key)
        if key == "endpoint" and isinstance(actual, str):
            actual = actual.rstrip("/")
            expected = expected.rstrip("/")
        if actual != expected:
            raise _error(
                stage, f"stored storage-profile {key} differs from settings", status
            )

    return warehouse_id


def _ensure_warehouse(client: httpx.Client, settings: CatalogSettings) -> str:
    warehouse, status = _find_warehouse(client, settings.warehouse)
    if warehouse is None:
        response = _request(
            client,
            "warehouse create",
            "POST",
            f"{MANAGEMENT_PATH}/warehouse",
            payload={
                "warehouse-name": settings.warehouse,
                "storage-profile": settings.storage_profile(),
                "storage-credential": {
                    "type": "s3",
                    "credential-type": "access-key",
                    "aws-access-key-id": settings.access_key,
                    "aws-secret-access-key": settings.secret_key,
                },
            },
        )
        warehouse, status = _find_warehouse(client, settings.warehouse)
        if warehouse is None:
            raise _error(
                "warehouse create",
                "warehouse could not be confirmed",
                response.status_code,
            )
    return _verify_warehouse(client, settings, warehouse, status)


def _namespaces_path(client: httpx.Client, warehouse: str) -> str:
    stage = "catalog config"
    response = _request(
        client, stage, "GET", f"{CATALOG_PATH}/config", params={"warehouse": warehouse}
    )
    config = _read_object(response, stage)
    defaults = config.get("defaults", {})
    overrides = config.get("overrides", {})
    if not isinstance(defaults, dict) or not isinstance(overrides, dict):
        raise _error(
            stage, "expected defaults and overrides objects", response.status_code
        )
    prefix = overrides.get("prefix", defaults.get("prefix"))
    if not isinstance(prefix, str) or not prefix.strip():
        raise _error(stage, "expected a nonempty catalog prefix", response.status_code)
    return f"{CATALOG_PATH}/{quote(prefix, safe='')}/namespaces"


def _namespace_exists(client: httpx.Client, path: str, namespace: list[str]) -> bool:
    stage = "namespace list"
    response = _request(client, stage, "GET", path)
    namespaces = _read_object(response, stage).get("namespaces")
    if not isinstance(namespaces, list) or any(
        not isinstance(entry, list) or not all(isinstance(part, str) for part in entry)
        for entry in namespaces
    ):
        raise _error(
            stage, "expected an array of namespace identifiers", response.status_code
        )
    return namespace in namespaces


def _ensure_namespace(client: httpx.Client, settings: CatalogSettings) -> None:
    path = _namespaces_path(client, settings.warehouse)
    namespace = [settings.namespace]
    if _namespace_exists(client, path, namespace):
        return
    stage = "namespace create"
    response = _request(client, stage, "POST", path, payload={"namespace": namespace})
    if not _namespace_exists(client, path, namespace):
        raise _error(stage, "namespace could not be confirmed", response.status_code)


def bootstrap_catalog(client: httpx.Client, settings: CatalogSettings) -> str:
    """Verify catalog readiness and return the persistent warehouse ID."""
    required = {
        "LAKEKEEPER_URL": settings.url,
        "LAKEKEEPER_WAREHOUSE": settings.warehouse,
        "LAKEKEEPER_NAMESPACE": settings.namespace,
        "LAKEKEEPER_STORAGE_ENDPOINT": settings.storage_endpoint,
        "S3_BUCKET": settings.bucket,
        "S3_REGION": settings.region,
        "S3_ACCESS_KEY": settings.access_key,
        "S3_SECRET_KEY": settings.secret_key,
    }
    missing = [name for name, value in required.items() if not value.strip()]
    if missing:
        raise _error("settings", f"missing {', '.join(missing)}")

    _ensure_bootstrapped(client)
    warehouse_id = _ensure_warehouse(client, settings)
    _ensure_namespace(client, settings)
    return warehouse_id


def main() -> int:
    settings = CatalogSettings.from_env()
    try:
        with httpx.Client(base_url=settings.url, trust_env=False) as client:
            warehouse_id = bootstrap_catalog(client, settings)
    except CatalogBootstrapError as error:
        print(error, file=sys.stderr)
        return 1
    except (httpx.InvalidURL, ValueError):
        print("settings: invalid Lakekeeper URL", file=sys.stderr)
        return 1
    print(
        f"Lakekeeper ready: warehouse={settings.warehouse} "
        f"id={warehouse_id} namespace={settings.namespace} bucket={settings.bucket}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
