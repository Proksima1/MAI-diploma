"""Check whether a pinned Iceberg snapshot permits direct Parquet reads."""

import asyncio
import re
import time
from dataclasses import dataclass
from enum import IntEnum
from types import TracebackType
from typing import TYPE_CHECKING, Literal, Self
from urllib.parse import quote, unquote, urlsplit

import httpx
from botocore.auth import S3SigV4Auth  # type: ignore[import-untyped]
from botocore.awsrequest import AWSRequest  # type: ignore[import-untyped]
from botocore.credentials import Credentials  # type: ignore[import-untyped]

from discovery.db.budgets import BudgetOutcome, CostObservation, ExecutionAccounting
from discovery.db.schema import BUDGET_DIMENSIONS

if TYPE_CHECKING:
    from pyiceberg.table import Table


TABLE_CHANGES_SUPPORTED = False


# Iceberg v1/v2 manifest entries serialize these status and content codes as integers.
class _ManifestEntryStatus(IntEnum):
    EXISTING = 0
    ADDED = 1
    DELETED = 2


class _DataFileContent(IntEnum):
    DATA = 0
    POSITION_DELETES = 1
    EQUALITY_DELETES = 2


_DELETE_KINDS: dict[int, str] = {
    _DataFileContent.POSITION_DELETES: "position",
    _DataFileContent.EQUALITY_DELETES: "equality",
}


@dataclass(frozen=True)
class DirectReadDecision:
    snapshot_id: int
    allowed: bool
    reason: str
    delete_kinds: tuple[str, ...]


def check_direct_read(table: "Table", snapshot_id: int) -> DirectReadDecision:
    """Inspect every manifest of the selected snapshot, failing closed on metadata errors."""
    delete_kinds: set[str] = set()
    unsupported_format = False

    try:
        snapshot = table.snapshot_by_id(snapshot_id)
        if snapshot is None:
            return DirectReadDecision(snapshot_id, False, "snapshot_unavailable", ())
        if table.metadata.format_version not in (1, 2):
            return DirectReadDecision(snapshot_id, False, "unsupported_format", ())

        file_io = table.io
        for manifest in snapshot.manifests(file_io):
            for entry in manifest.fetch_manifest_entry(file_io, discard_deleted=True):
                if entry.status == _ManifestEntryStatus.DELETED:
                    continue
                content = entry.data_file.content
                if entry.status not in (
                    _ManifestEntryStatus.ADDED,
                    _ManifestEntryStatus.EXISTING,
                ) or (
                    content != _DataFileContent.DATA and content not in _DELETE_KINDS
                ):
                    unsupported_format = True
                elif content in _DELETE_KINDS:
                    delete_kinds.add(_DELETE_KINDS[content])
    # FileIO backends and Avro decoders can raise different exceptions. Fail closed for all.
    except Exception:  # noqa: BLE001
        return DirectReadDecision(snapshot_id, False, "metadata_unavailable", ())

    if unsupported_format:
        return DirectReadDecision(snapshot_id, False, "unsupported_format", ())
    if delete_kinds:
        return DirectReadDecision(
            snapshot_id, False, "delete_files_present", tuple(sorted(delete_kinds))
        )
    return DirectReadDecision(snapshot_id, True, "no_delete_files", ())


_S3_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
MAX_METADATA_BYTES = 64 * 1024 * 1024
S3_READ_DEADLINE_S = 30.0


@dataclass
class _MetadataCost:
    sent: bool = False
    received_headers: bool = False
    body_complete: bool = False
    object_bytes: int = 0

    def observation(self, outcome: BudgetOutcome, elapsed_ms: int) -> CostObservation:
        known_request_count = self.received_headers or not self.sent
        terminal = known_request_count
        actual: dict[str, int | None] = dict.fromkeys(BUDGET_DIMENSIONS, 0)
        actual["wall_ms"] = elapsed_ms if self.sent else 0
        actual["metadata_requests"] = int(self.sent) if known_request_count else None
        actual["metadata_bytes"] = (
            self.object_bytes if self.body_complete or not self.sent else None
        )
        reason = None
        if not known_request_count:
            reason = "s3_request_unconfirmed"
        elif not self.body_complete and self.sent:
            reason = "s3_body_incomplete"
        return CostObservation(
            revision=1,
            actual=actual,
            outcome=outcome if self.sent else "not_started",
            terminal=terminal,
            incomplete_reason=reason,
            lower_bound={"metadata_bytes": self.object_bytes},
        )


class AccountedS3Reader:
    """Read one Iceberg metadata object per admitted S3 request."""

    def __init__(
        self,
        *,
        endpoint: str,
        access_key_id: str,
        secret_access_key: str,
        region: str = "us-east-1",
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        url = httpx.URL(endpoint)
        if (
            not url.is_absolute_url
            or url.scheme not in ("http", "https")
            or "@" in urlsplit(endpoint).netloc
            or url.path != "/"
            or "?" in endpoint
            or "#" in endpoint
        ):
            raise ValueError("Expected an S3 HTTP(S) endpoint origin")
        if not access_key_id or not secret_access_key or not region:
            raise ValueError("S3 credentials and region are required")
        self._endpoint = url
        self._signer = S3SigV4Auth(
            Credentials(access_key_id, secret_access_key), "s3", region
        )
        self._client = httpx.AsyncClient(
            transport=transport,
            follow_redirects=False,
            timeout=10.0,
            trust_env=False,
        )

    async def __aenter__(self) -> Self:
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._client.__aexit__(exc_type, exc, traceback)

    async def get(self, uri: str, *, accounting: ExecutionAccounting) -> bytes:
        body = bytearray()
        await self._read(uri, "GET", accounting, body)
        return bytes(body)

    async def head(self, uri: str, *, accounting: ExecutionAccounting) -> int:
        return await self._read(uri, "HEAD", accounting, bytearray())

    def _request(self, method: str, uri: str) -> httpx.Request:
        location = urlsplit(uri)
        if (
            location.scheme != "s3"
            or _S3_BUCKET.fullmatch(location.netloc) is None
            or len(location.path) < 2
            or "?" in uri
            or "#" in uri
            or any(ord(char) < 32 or ord(char) == 127 for char in uri)
        ):
            raise ValueError("Expected an s3://bucket/key metadata URI")
        key = unquote(location.path[1:], errors="strict")
        # Protect S3's literal key segments from HTTP URL dot-segment normalization.
        encoded_key = "/".join(
            part.replace(".", "%2E") if part in {".", ".."} else quote(part, safe="")
            for part in key.split("/")
        )
        url = self._endpoint.copy_with(
            raw_path=f"/{location.netloc}/{encoded_key}".encode("ascii")
        )
        signed = AWSRequest(
            method=method, url=str(url), headers={"Accept-Encoding": "identity"}
        )
        self._signer.add_auth(signed)
        return self._client.build_request(
            method, url, headers=dict(signed.headers.items())
        )

    async def _read(
        self,
        uri: str,
        method: Literal["GET", "HEAD"],
        accounting: ExecutionAccounting,
        body: bytearray,
    ) -> int:
        accounting.begin("direct", method)
        cost = _MetadataCost()
        outcome: BudgetOutcome = "failed"
        started = time.monotonic_ns()
        try:
            request = self._request(method, uri)
            async with asyncio.timeout(S3_READ_DEADLINE_S):
                cost.sent = True
                response = await self._client.send(request, stream=True)
                cost.received_headers = True
                try:
                    if method == "HEAD" or not response.is_success:
                        cost.body_complete = True
                    response.raise_for_status()
                    if method == "HEAD":
                        length = response.headers.get("Content-Length", "")
                        if not length.isascii() or not length.isdecimal():
                            raise ValueError(
                                "S3 HEAD did not return a valid object length"
                            )
                        size = int(length)
                    else:
                        await self._read_body(response, body, cost)
                        size = cost.object_bytes
                finally:
                    await response.aclose()
            outcome = "success"
            return size
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            if not cost.received_headers:
                cost.sent = False
            raise
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except (TimeoutError, httpx.TimeoutException):
            outcome = "timed_out"
            raise
        finally:
            accounting.record(
                cost.observation(outcome, (time.monotonic_ns() - started) // 1_000_000)
            )

    @staticmethod
    async def _read_body(
        response: httpx.Response, body: bytearray, cost: _MetadataCost
    ) -> None:
        if response.is_stream_consumed:
            # Eager transports may supply a fully buffered response.
            cost.object_bytes = len(response.content)
            cost.body_complete = True
            if cost.object_bytes > MAX_METADATA_BYTES:
                raise ValueError("S3 metadata object exceeds the read limit")
            body.extend(response.content)
            return
        async for chunk in response.aiter_raw():
            cost.object_bytes += len(chunk)
            if cost.object_bytes > MAX_METADATA_BYTES:
                raise ValueError("S3 metadata object exceeds the read limit")
            body.extend(chunk)
        cost.body_complete = True
