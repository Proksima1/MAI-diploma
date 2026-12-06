"""Read Iceberg v2 metadata through the catalog without opening table files."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from http import HTTPStatus
from importlib import import_module
from typing import Any, Protocol

type Identifier = tuple[str, ...]
type JsonValue = (
    None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
)
type JsonObject = dict[str, JsonValue]

_ICEBERG_FORMAT_VERSION = 2
_NO_CURRENT_SNAPSHOT = -1
_PYARROW_FILE_IO = "pyiceberg.io.pyarrow.PyArrowFileIO"


class _Catalog(Protocol):
    def list_tables(self, namespace: Identifier, /) -> Iterable[Identifier]: ...

    def load_table(self, identifier: Identifier, /) -> Any: ...


class UnsupportedIcebergCapability(RuntimeError):
    """The Iceberg catalog or table cannot provide the requested capability."""


class IcebergCatalogUnavailable(RuntimeError):
    """The catalog could not be reached or failed to serve the request."""


class IcebergObjectNotFound(LookupError):
    """The requested Iceberg namespace or table does not exist."""


def _validate_identifier(
    identifier: Identifier, *, minimum_parts: int, label: str
) -> None:
    if (
        not isinstance(identifier, tuple)
        or len(identifier) < minimum_parts
        or any(not isinstance(part, str) or part == "" for part in identifier)
    ):
        raise ValueError(
            f"{label} must be a tuple with at least {minimum_parts} nonempty components"
        )


def _call_catalog[T](operation: str, request: Callable[[], T]) -> T:
    try:
        return request()
    except NotImplementedError as error:
        raise UnsupportedIcebergCapability(
            f"Iceberg catalog does not support {operation}"
        ) from error
    except (ConnectionError, TimeoutError) as error:
        raise IcebergCatalogUnavailable(
            f"Iceberg catalog unavailable during {operation}"
        ) from error
    except Exception as error:
        # Inspect the originating classes without importing either optional client.
        error_classes = {(cls.__module__, cls.__name__) for cls in type(error).__mro__}
        if error_classes & {
            ("pyiceberg.exceptions", "NoSuchNamespaceError"),
            ("pyiceberg.exceptions", "NoSuchTableError"),
        }:
            raise IcebergObjectNotFound(
                f"Iceberg object not found during {operation}"
            ) from error
        if error_classes & {
            ("pyiceberg.exceptions", "ServerError"),
            ("pyiceberg.exceptions", "ServiceUnavailableError"),
            ("requests.exceptions", "ConnectionError"),
            ("requests.exceptions", "Timeout"),
        }:
            raise IcebergCatalogUnavailable(
                f"Iceberg catalog unavailable during {operation}"
            ) from error
        if ("requests.exceptions", "HTTPError") in error_classes:
            response = getattr(error, "response", None)
            if (
                response is not None
                and HTTPStatus.INTERNAL_SERVER_ERROR <= response.status_code < 600
            ):
                raise IcebergCatalogUnavailable(
                    f"Iceberg catalog unavailable during {operation}"
                ) from error
        raise


def _serialize_refs(metadata: Any) -> JsonObject:
    return {
        name: {"type": str(ref.snapshot_ref_type), "snapshot_id": ref.snapshot_id}
        for name, ref in metadata.refs.items()
    }


def _serialize_snapshots(metadata: Any) -> list[JsonValue]:
    return [
        {
            "snapshot_id": snapshot.snapshot_id,
            "parent_snapshot_id": snapshot.parent_snapshot_id,
            "timestamp_ms": snapshot.timestamp_ms,
            "schema_id": snapshot.schema_id,
            "manifest_list": snapshot.manifest_list,
        }
        for snapshot in metadata.snapshots
    ]


class IcebergMetadataAdapter:
    """Expose the catalog's table identities and version metadata as JSON values."""

    CAPABILITIES = frozenset(
        {"list_tables", "load_table", "list_refs", "list_snapshots"}
    )

    def __init__(self, catalog: _Catalog, *, catalog_id: str) -> None:
        self._validate_catalog_id(catalog_id)
        self._catalog = catalog
        self._catalog_id = catalog_id

    @classmethod
    def connect_rest(
        cls,
        catalog_id: str,
        *,
        uri: str,
        warehouse: str,
        s3_endpoint: str,
        s3_region: str,
        s3_access_key: str,
        s3_secret_key: str,
    ) -> IcebergMetadataAdapter:
        """Connect using the PyIceberg REST catalog and reader credentials."""
        cls._validate_catalog_id(catalog_id)
        load_catalog = import_module("pyiceberg.catalog").load_catalog
        properties = {
            "type": "rest",
            "uri": uri,
            "warehouse": warehouse,
            "py-io-impl": _PYARROW_FILE_IO,
            "s3.endpoint": s3_endpoint,
            "s3.region": s3_region,
            "s3.access-key-id": s3_access_key,
            "s3.secret-access-key": s3_secret_key,
        }
        catalog = _call_catalog(
            "connect_rest", lambda: load_catalog(catalog_id, **properties)
        )
        return cls(catalog, catalog_id=catalog_id)

    def list_tables(self, namespace: Identifier) -> list[list[str]]:
        _validate_identifier(namespace, minimum_parts=1, label="Namespace")
        identifiers = _call_catalog(
            "list_tables", lambda: sorted(self._catalog.list_tables(namespace))
        )
        return [list(identifier) for identifier in identifiers]

    def load_table(self, identifier: Identifier) -> JsonObject:
        table = self._load_table(identifier, operation="load_table")
        metadata = table.metadata
        current_snapshot_id = metadata.current_snapshot_id
        if current_snapshot_id == _NO_CURRENT_SNAPSHOT:
            current_snapshot_id = None
        result: JsonObject = {
            "catalog_id": self._catalog_id,
            "identifier": list(identifier),
            "table_uuid": str(metadata.table_uuid),
            "format_version": metadata.format_version,
            "metadata_location": table.metadata_location,
            "schema_id": metadata.current_schema_id,
            "partition_spec_id": metadata.default_spec_id,
            "schema": table.schema().model_dump(mode="json", by_alias=True),
            "current_snapshot_id": current_snapshot_id,
            "refs": _serialize_refs(metadata),
            "snapshots": _serialize_snapshots(metadata),
        }
        comment = getattr(metadata, "properties", {}).get("comment")
        if isinstance(comment, str) and comment.strip():
            result["table_comment"] = comment
        return result

    def list_refs(self, identifier: Identifier) -> JsonObject:
        table = self._load_table(identifier, operation="list_refs")
        return _serialize_refs(table.metadata)

    def list_snapshots(self, identifier: Identifier) -> list[JsonValue]:
        table = self._load_table(identifier, operation="list_snapshots")
        return _serialize_snapshots(table.metadata)

    def _load_table(self, identifier: Identifier, *, operation: str) -> Any:
        _validate_identifier(identifier, minimum_parts=2, label="Table identifier")

        table = _call_catalog(operation, lambda: self._catalog.load_table(identifier))
        if table.metadata.format_version != _ICEBERG_FORMAT_VERSION:
            raise UnsupportedIcebergCapability(
                f"{operation} requires Iceberg format v{_ICEBERG_FORMAT_VERSION}"
            )
        return table

    @staticmethod
    def _validate_catalog_id(catalog_id: str) -> None:
        if not isinstance(catalog_id, str) or catalog_id.strip() == "":
            raise ValueError("catalog_id must be a nonempty string")
