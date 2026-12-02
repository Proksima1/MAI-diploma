"""Collect and publish Iceberg file metrics using only pinned metadata objects."""

from __future__ import annotations

import base64
import gzip
import math
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from functools import partial
from io import BytesIO
from struct import error as StructError
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, ValidationError
from pyiceberg.avro.file import MAGIC, AvroFile
from pyiceberg.conversions import from_bytes
from pyiceberg.io import FileIO, InputFile, OutputFile
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    ManifestContent,
    ManifestEntryStatus,
    ManifestFile,
    read_manifest_list,
)
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import TableMetadata, TableMetadataUtil
from pyiceberg.table.snapshots import Snapshot
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    FixedType,
    LongType,
    PrimitiveType,
    UUIDType,
)

from discovery.contracts import ColumnIdentity, TableIdentity, TableVersion
from discovery.db.budgets import BudgetRepository, DeferredReason, ExecutionAccounting
from discovery.db.jobs import JobLease, JsonValue
from discovery.db.profiles import ProfileRepository
from discovery.db.schema import BUDGET_DIMENSIONS
from discovery.direct_read import (
    MAX_METADATA_BYTES,
    S3_READ_DEADLINE_S,
    AccountedS3Reader,
)

type _ObjectKind = Literal["metadata", "manifest_list", "manifest"]
type _DeleteKind = Literal["position", "equality"]
type _RawBound = bool | int | float | str | bytes | Decimal

_CONTENT = {
    DataFileContent.DATA: "data",
    DataFileContent.POSITION_DELETES: "position",
    DataFileContent.EQUALITY_DELETES: "equality",
}
_COUNT_FIELDS = (
    "column_sizes",
    "value_counts",
    "null_value_counts",
    "nan_value_counts",
)
_BOUND_FIELDS = ("lower_bounds", "upper_bounds")


class ProfileError(RuntimeError):
    """Pinned metadata cannot be profiled consistently."""


class ProfileResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    table_identity: TableIdentity
    table_version: TableVersion
    scope: Literal["snapshot"] = "snapshot"
    status: Literal["complete", "deferred"]
    reason: DeferredReason | None = None
    data_file_count: int | None = None
    physical_row_count: int | None = None
    live_row_count: int | None = None
    delete_kinds: tuple[_DeleteKind, ...] = ()
    cache_hits: int
    cache_misses: int


@dataclass(frozen=True)
class _CacheKey:
    reader: AccountedS3Reader
    warehouse: str
    identity: TableIdentity
    uri: str
    kind: _ObjectKind


class ProfileCache:
    """Process-local LRU of validated immutable object bytes."""

    def __init__(
        self, *, max_bytes: int = 128 * 1024 * 1024, max_entries: int = 1024
    ) -> None:
        if max_bytes <= 0 or max_entries <= 0:
            raise ValueError("Cache limits must be positive")
        self._max_bytes = max_bytes
        self._max_entries = max_entries
        self._bytes = 0
        self._entries: OrderedDict[_CacheKey, bytes] = OrderedDict()

    def get(self, key: _CacheKey) -> bytes | None:
        body = self._entries.get(key)
        if body is not None:
            self._entries.move_to_end(key)
        return body

    def put(self, key: _CacheKey, body: bytes) -> None:
        if len(body) > self._max_bytes:
            return
        previous = self._entries.pop(key, None)
        if previous is not None:
            self._bytes -= len(previous)
        self._entries[key] = body
        self._bytes += len(body)
        while self._bytes > self._max_bytes or len(self._entries) > self._max_entries:
            _, evicted = self._entries.popitem(last=False)
            self._bytes -= len(evicted)


class _MemoryInput(InputFile):
    def __init__(self, location: str, body: bytes) -> None:
        super().__init__(location)
        self._body = body

    def __len__(self) -> int:
        return len(self._body)

    def exists(self) -> bool:
        return True

    def open(self, seekable: bool = True) -> BytesIO:
        return BytesIO(self._body)


class _MemoryFileIO(FileIO):
    def __init__(self, input_file: _MemoryInput) -> None:
        super().__init__()
        self._input = input_file

    def new_input(self, location: str) -> InputFile:
        if location != self._input.location:
            raise FileNotFoundError(location)
        return self._input

    def new_output(self, location: str) -> OutputFile:
        raise PermissionError("Metadata decoding is read-only")

    def delete(self, location: str | InputFile | OutputFile) -> None:
        raise PermissionError("Metadata decoding is read-only")


@dataclass(frozen=True)
class _ActiveFile:
    data_file: DataFile
    manifest_path: str
    manifest_schema: Schema | None
    added_schema: Schema | None


class _Deferred(Exception):
    def __init__(self, reason: DeferredReason) -> None:
        self.reason = reason


@dataclass
class _Collection:
    lease: JobLease
    warehouse: str
    domain: str
    identity: TableIdentity
    version: TableVersion
    cache_hits: int = 0
    cache_misses: int = 0


class ProfileCollector:
    def __init__(
        self,
        *,
        budget: BudgetRepository,
        reader: AccountedS3Reader,
        repository: ProfileRepository,
        cache: ProfileCache,
    ) -> None:
        self._budget_repository = budget
        self._reader = reader
        self._profile_repository = repository
        self._cache = cache

    async def collect(
        self, *, lease: JobLease, warehouse: str, domain: str
    ) -> ProfileResult:
        self._budget_repository.require_active_lease(lease)
        if lease.job.job_type != "collect_table_profile":
            raise ProfileError("Expected a collect_table_profile job")
        try:
            identity = TableIdentity.model_validate(
                lease.job.payload.get("table_identity")
            )
            version = TableVersion.model_validate(lease.job.target_version)
        except ValidationError as error:
            raise ProfileError("Invalid table pin") from error

        collection = _Collection(lease, warehouse, domain, identity, version)
        try:
            metadata, schema, snapshot = await self._read_object(
                collection,
                version.metadata_location,
                "metadata",
                lambda source: _decode_metadata(source, identity, version),
            )
            active_files = (
                await self._collect_files(collection, metadata, snapshot)
                if snapshot is not None
                else []
            )
        except _Deferred as deferred:
            result = ProfileResult(
                table_identity=identity,
                table_version=version,
                status="deferred",
                reason=deferred.reason,
                cache_hits=collection.cache_hits,
                cache_misses=collection.cache_misses,
            )
            self._profile_repository.publish(
                lease,
                table_identity=identity,
                table_version=version,
                result=result.model_dump(mode="json"),
            )
            return result

        data_files = [
            entry
            for entry in active_files
            if entry.data_file.content == DataFileContent.DATA
        ]
        delete_kinds: tuple[_DeleteKind, ...] = tuple(
            kind
            for content, kind in _DELETE_CONTENT
            if any(entry.data_file.content == content for entry in active_files)
        )
        physical_rows = sum(entry.data_file.record_count for entry in data_files)
        result = ProfileResult(
            table_identity=identity,
            table_version=version,
            status="complete",
            data_file_count=len(data_files),
            physical_row_count=physical_rows,
            live_row_count=physical_rows if len(delete_kinds) == 0 else None,
            delete_kinds=delete_kinds,
            cache_hits=collection.cache_hits,
            cache_misses=collection.cache_misses,
        )
        self._profile_repository.publish(
            lease,
            table_identity=identity,
            table_version=version,
            result=result.model_dump(mode="json"),
            files=[_file_metrics(entry) for entry in active_files],
            columns=[
                _column_profile(
                    identity, schema, field_id, metadata.schemas, data_files
                )
                for field_id in sorted(schema.field_ids)
            ],
        )
        return result

    async def _collect_files(
        self, collection: _Collection, metadata: TableMetadata, snapshot: Snapshot
    ) -> list[_ActiveFile]:
        manifests = await self._read_object(
            collection,
            snapshot.manifest_list,
            "manifest_list",
            lambda source: _decode_manifest_list(source, metadata),
        )
        files: dict[str, _ActiveFile] = {}
        for manifest in manifests:
            entries = await self._read_object(
                collection,
                manifest.manifest_path,
                "manifest",
                partial(_decode_manifest, manifest=manifest, metadata=metadata),
                estimated_bytes=manifest.manifest_length,
            )
            for entry in entries:
                path = entry.data_file.file_path
                if path in files:
                    raise ProfileError("Duplicate active file in selected snapshot")
                files[path] = entry
        return list(files.values())

    async def _read_object[T](
        self,
        collection: _Collection,
        uri: str,
        kind: _ObjectKind,
        decode: Callable[[_MemoryInput], T],
        *,
        estimated_bytes: int = MAX_METADATA_BYTES,
    ) -> T:
        _validate_metadata_uri(uri)
        key = _CacheKey(
            self._reader, collection.warehouse, collection.identity, uri, kind
        )
        body = self._cache.get(key)
        cache_hit = body is not None
        if body is None:
            collection.cache_misses += 1
            lease = collection.lease
            self._budget_repository.require_active_lease(lease)
            estimate: dict[str, int | None] = dict.fromkeys(BUDGET_DIMENSIONS, 0)
            estimate.update(
                metadata_requests=1,
                metadata_bytes=estimated_bytes,
                wall_ms=int(S3_READ_DEADLINE_S * 1000),
                concurrency=1,
            )
            admission = self._budget_repository.reserve(
                f"profile:{lease.job.id}:{lease.attempt_no}:{kind}:{uri}",
                collection.warehouse,
                collection.domain,
                "direct",
                estimate,
            )
            if admission.reservation_id is None:
                if admission.reason is None:
                    raise ProfileError(
                        "Metadata admission returned no reservation or reason"
                    )
                raise _Deferred(admission.reason)
            body = await self._reader.get(
                uri,
                accounting=ExecutionAccounting(
                    self._budget_repository,
                    admission.reservation_id,
                    lease.job.id,
                    lease.attempt_no,
                ),
            )
        try:
            decoded = decode(_MemoryInput(uri, body))
        except ProfileError:
            raise
        except Exception as error:
            raise ProfileError(f"Unable to decode Iceberg {kind}") from error
        if cache_hit:
            collection.cache_hits += 1
        else:
            self._cache.put(key, body)
        return decoded


_DELETE_CONTENT: tuple[tuple[DataFileContent, _DeleteKind], ...] = (
    (DataFileContent.EQUALITY_DELETES, "equality"),
    (DataFileContent.POSITION_DELETES, "position"),
)


def _validate_metadata_uri(uri: str) -> None:
    try:
        location = urlsplit(uri)
    except ValueError as error:
        raise ProfileError("Invalid Iceberg metadata URI") from error
    if (
        location.scheme != "s3"
        or location.hostname != location.netloc
        or len(location.netloc) == 0
        or len(location.path) < 2
        or "?" in uri
        or "#" in uri
        or any(ord(char) < 32 or ord(char) == 127 for char in uri)
    ):
        raise ProfileError("Expected an uncredentialed s3://bucket/key metadata URI")


def _decode_metadata(
    source: _MemoryInput, identity: TableIdentity, version: TableVersion
) -> tuple[TableMetadata, Schema, Snapshot | None]:
    with source.open() as stream:
        if stream.read(2) == b"\x1f\x8b":
            stream.seek(0)
            with gzip.GzipFile(fileobj=stream) as compressed:
                body = compressed.read(MAX_METADATA_BYTES + 1)
        else:
            stream.seek(0)
            body = stream.read(MAX_METADATA_BYTES + 1)
    if len(body) > MAX_METADATA_BYTES:
        raise ProfileError("Decoded Iceberg metadata exceeds the read limit")
    metadata = TableMetadataUtil.parse_raw(body.decode("utf-8"))
    if metadata.format_version not in (1, 2):
        raise ProfileError("Unsupported Iceberg format version")
    if metadata.table_uuid != identity.table_uuid:
        raise ProfileError("Pinned table UUID differs from metadata")
    schema = metadata.schema_by_id(version.schema_id)
    if schema is None or version.partition_spec_id not in metadata.specs():
        raise ProfileError("Pinned schema or partition spec is unavailable")
    if version.ref != "main" and version.ref not in metadata.refs:
        raise ProfileError("Pinned ref is unavailable")
    ref_snapshot = metadata.snapshot_by_name(version.ref)
    if version.snapshot_id is None:
        if ref_snapshot is not None or (
            version.ref == "main" and metadata.current_snapshot_id is not None
        ):
            raise ProfileError("Pinned ref is not empty")
        return metadata, schema, None
    snapshot = metadata.snapshot_by_id(version.snapshot_id)
    if snapshot is None:
        raise ProfileError("Pinned snapshot is unavailable")
    _validate_metadata_uri(snapshot.manifest_list)
    return metadata, schema, snapshot


def _decode_manifest_list(
    source: _MemoryInput, metadata: TableMetadata
) -> list[ManifestFile]:
    _manifest_header(source)
    manifests = list(read_manifest_list(source))
    specs = metadata.specs()
    paths: set[str] = set()
    for manifest in manifests:
        _validate_metadata_uri(manifest.manifest_path)
        if (
            manifest.manifest_path in paths
            or manifest.partition_spec_id not in specs
            or not 0 < manifest.manifest_length <= MAX_METADATA_BYTES
            or manifest.content not in (ManifestContent.DATA, ManifestContent.DELETES)
            or (
                metadata.format_version == 1
                and manifest.content != ManifestContent.DATA
            )
        ):
            raise ProfileError("Invalid manifest entry in the manifest list")
        paths.add(manifest.manifest_path)
    return manifests


def _decode_manifest(
    source: _MemoryInput,
    manifest: ManifestFile,
    metadata: TableMetadata,
) -> list[_ActiveFile]:
    if len(source) != manifest.manifest_length:
        raise ProfileError("Manifest byte length differs from its manifest list entry")
    header = _manifest_header(source)
    if header.get("format-version", "1") not in {"1", "2"}:
        raise ProfileError("Unsupported Iceberg manifest format")
    spec_id = header.get("partition-spec-id")
    if spec_id is not None and int(spec_id) != manifest.partition_spec_id:
        raise ProfileError(
            "Manifest partition spec differs from its manifest list entry"
        )
    schema_json = header.get("schema")
    manifest_schema = (
        Schema.model_validate_json(schema_json) if schema_json is not None else None
    )
    files: list[_ActiveFile] = []
    counts = dict.fromkeys(ManifestEntryStatus, 0)
    for entry in manifest.fetch_manifest_entry(
        _MemoryFileIO(source), discard_deleted=False
    ):
        counts[entry.status] += 1
        if entry.status == ManifestEntryStatus.DELETED:
            continue
        data_file = entry.data_file
        content = data_file.content
        if (
            content not in _CONTENT
            or (manifest.content == ManifestContent.DATA)
            != (content == DataFileContent.DATA)
            or data_file.record_count < 0
            or data_file.file_size_in_bytes < 0
            or data_file.file_path == ""
        ):
            raise ProfileError("Invalid active file in Iceberg manifest")
        snapshot = (
            metadata.snapshot_by_id(entry.snapshot_id)
            if entry.snapshot_id is not None
            else None
        )
        added_schema = (
            metadata.schema_by_id(snapshot.schema_id)
            if snapshot is not None and snapshot.schema_id is not None
            else None
        )
        files.append(
            _ActiveFile(
                data_file, manifest.manifest_path, manifest_schema, added_schema
            )
        )
    for status, expected in (
        (ManifestEntryStatus.ADDED, manifest.added_files_count),
        (ManifestEntryStatus.EXISTING, manifest.existing_files_count),
        (ManifestEntryStatus.DELETED, manifest.deleted_files_count),
    ):
        if expected is not None and counts[status] != expected:
            raise ProfileError(
                "Manifest file counts differ from its manifest list entry"
            )
    if len({entry.data_file.file_path for entry in files}) != len(files):
        raise ProfileError("Duplicate active file in Iceberg manifest")
    return files


def _manifest_header(source: _MemoryInput) -> dict[str, str]:
    with AvroFile[Record](source) as avro, source.open() as stream:
        stream.seek(-len(avro.header.sync), 2)
        if avro.header.magic != MAGIC or stream.read() != avro.header.sync:
            raise ProfileError("Invalid Iceberg Avro container")
        return avro.header.meta


def _file_metrics(entry: _ActiveFile) -> dict[str, JsonValue]:
    file = entry.data_file
    return {
        "file_path": file.file_path,
        "manifest_path": entry.manifest_path,
        "partition_spec_id": file.spec_id,
        "record_count": file.record_count,
        "file_size_in_bytes": file.file_size_in_bytes,
        "content": _CONTENT[file.content],
        **{
            name: {
                str(key): value for key, value in (getattr(file, name) or {}).items()
            }
            for name in _COUNT_FIELDS
        },
        **{
            name: {
                str(key): _encode_bytes(value)
                for key, value in (getattr(file, name) or {}).items()
            }
            for name in _BOUND_FIELDS
        },
    }


def _encode_bytes(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _metric(
    value: JsonValue,
    quality: str,
    covered: int,
    applicable: int,
    *,
    scope: str = "physical_data_files",
) -> dict[str, JsonValue]:
    return {
        "value": value,
        "quality": quality,
        "scope": scope,
        "covered_files": covered,
        "applicable_files": applicable,
    }


def _column_profile(
    identity: TableIdentity,
    schema: Schema,
    field_id: int,
    schemas: list[Schema],
    files: list[_ActiveFile],
) -> dict[str, JsonValue]:
    field_type = schema.find_type(field_id)
    applicable = [
        entry
        for entry in files
        if entry.added_schema is None
        or field_id in entry.added_schema.field_ids
        or any(
            field_id in (getattr(entry.data_file, name) or {})
            for name in (*_COUNT_FIELDS, *_BOUND_FIELDS)
        )
    ]
    total = len(applicable)
    metrics: dict[str, JsonValue] = {}
    for name in _COUNT_FIELDS:
        counts = [
            value
            for entry in applicable
            if type(value := (getattr(entry.data_file, name) or {}).get(field_id))
            is int
            and value >= 0
        ]
        complete = len(counts) == total
        metrics[name] = _metric(
            sum(counts) if complete else None,
            "exact" if complete else "unknown",
            len(counts),
            total,
        )

    stable_type = isinstance(field_type, PrimitiveType) and all(
        candidate.find_type(field_id) == field_type
        for candidate in schemas
        if field_id in candidate.field_ids
    )
    for name in _BOUND_FIELDS:
        bounds: list[_RawBound] = []
        if stable_type and isinstance(field_type, PrimitiveType):
            for entry in applicable:
                raw = (getattr(entry.data_file, name) or {}).get(field_id)
                file_schema = entry.added_schema or entry.manifest_schema
                if (
                    raw is not None
                    and file_schema is not None
                    and field_id in file_schema.field_ids
                    and file_schema.find_type(field_id) == field_type
                ):
                    value = _decode_bound(field_type, raw)
                    if value is not None:
                        bounds.append(value)
        aggregate = None
        if len(bounds) == total and total > 0:
            extremum = min if name == "lower_bounds" else max
            aggregate = _json_bound(extremum(bounds))
        metrics[name] = _metric(
            aggregate,
            "conservative" if aggregate is not None else "unknown",
            len(bounds),
            total,
        )
    metrics["ndv"] = _metric(None, "unknown", 0, len(files), scope="live_snapshot")
    return {
        "field_id": field_id,
        "column_identity": ColumnIdentity(
            table_uuid=identity.table_uuid, field_id=field_id
        ).model_dump(mode="json"),
        "metrics": metrics,
    }


def _decode_bound(field_type: PrimitiveType, raw: bytes) -> _RawBound | None:
    if (
        (isinstance(field_type, BooleanType) and raw not in {b"\x00", b"\x01"})
        or (isinstance(field_type, (LongType, DoubleType)) and len(raw) != 8)
        or (isinstance(field_type, FixedType) and len(raw) != len(field_type))
        or (isinstance(field_type, UUIDType) and len(raw) != 16)
    ):
        return None
    try:
        value = from_bytes(field_type, raw)
    except (ValueError, TypeError, StructError, ArithmeticError):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, str) and "\x00" in value:
        return None
    if isinstance(value, (bool, int, float, str, bytes, Decimal)):
        return value
    return None


def _json_bound(value: _RawBound) -> bool | int | float | str:
    if isinstance(value, bytes):
        return _encode_bytes(value)
    if isinstance(value, Decimal):
        return str(value)
    return value
