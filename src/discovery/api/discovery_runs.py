"""Public asynchronous discovery and permission-aware result routes."""

from base64 import b64decode, urlsafe_b64encode
from binascii import Error as Base64Error
from collections.abc import Callable, Iterator
from datetime import UTC
from http import HTTPStatus
from itertools import islice
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from pydantic import AfterValidator, TypeAdapter, ValidationError
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from discovery.api.auth import Role, require_roles
from discovery.api.config import ApiSettings
from discovery.api.discovery_models import (
    AssetId,
    AssetView,
    DiscoveryCommand,
    EvidenceView,
    JobCreated,
    JobStatusView,
    Page,
    RelationDetails,
)
from discovery.api.evidence import EvidenceHistory
from discovery.contracts import Freshness, RelationType
from discovery.db.discovery_runs import (
    DiscoveryAccess,
    DiscoveryNotFoundError,
    DiscoveryRepository,
    asset_id,
    parse_asset_id,
)
from discovery.db.jobs import IdempotencyConflictError

router = APIRouter(prefix="/v1", tags=["discovery"])
_role = require_roles(Role.READER, Role.ADMIN)
_MAX_TRANSACTION_ATTEMPTS = 3

type Limit = Annotated[int, Query(ge=1, le=100)]
type Cursor = Annotated[str | None, Query(min_length=1)]
type AssetBoundary = tuple[str, UUID]
type EvidenceBoundary = tuple[int, UUID]

_asset_boundary: TypeAdapter[AssetBoundary] = TypeAdapter(AssetBoundary)
_relation_boundary = TypeAdapter(UUID)
_evidence_boundary: TypeAdapter[EvidenceBoundary] = TypeAdapter(EvidenceBoundary)


def _trim_key(value: str) -> str:
    value = value.strip()
    if not 1 <= len(value) <= 128:
        raise ValueError("Idempotency-Key must have 1–128 characters after trimming")
    return value


type IdempotencyKey = Annotated[str, AfterValidator(_trim_key)]


def _access(request: Request, role: Annotated[Role, Depends(_role)]) -> DiscoveryAccess:
    settings: ApiSettings = request.app.state.settings
    if role == Role.READER:
        return DiscoveryAccess(role, settings.reader_domains, settings.reader_tables)
    return DiscoveryAccess(role)


def _execute[T](
    request: Request,
    access: DiscoveryAccess,
    operation: Callable[[DiscoveryRepository], T],
    *,
    retry_write: bool = False,
) -> T:
    engine: Engine = request.app.state.engine
    snapshot_engine = engine.execution_options(isolation_level="REPEATABLE READ")
    attempts = _MAX_TRANSACTION_ATTEMPTS if retry_write else 1
    try:
        for attempt in range(attempts):
            try:
                with snapshot_engine.begin() as connection:
                    repository = DiscoveryRepository(engine, connection, access)
                    return operation(repository)
            except DBAPIError as error:
                # A concurrent enqueue using the same unique key may win after
                # this snapshot. A new snapshot can now read and check that job.
                if (
                    getattr(error.orig, "sqlstate", None) != "40001"
                    or attempt == attempts - 1
                ):
                    raise
    except DiscoveryNotFoundError as error:
        raise HTTPException(HTTPStatus.NOT_FOUND, str(error)) from None
    except IdempotencyConflictError:
        raise HTTPException(
            HTTPStatus.CONFLICT, "Idempotency key already used"
        ) from None
    except SQLAlchemyError:
        raise HTTPException(
            HTTPStatus.SERVICE_UNAVAILABLE, "Discovery database unavailable"
        ) from None
    raise AssertionError("Transaction retry loop exhausted")


def _make_cursor[T](value: T, adapter: TypeAdapter[T]) -> str:
    return urlsafe_b64encode(adapter.dump_json(value)).decode("ascii").rstrip("=")


def _read_cursor[T](cursor: str | None, adapter: TypeAdapter[T]) -> T | None:
    if cursor is None:
        return None
    try:
        encoded = cursor.encode("ascii")
        raw = b64decode(
            encoded + b"=" * (-len(encoded) % 4), altchars=b"-_", validate=True
        )
        boundary = adapter.validate_json(raw, strict=True)
        if _make_cursor(boundary, adapter) == cursor:
            return boundary
    except (ValidationError, Base64Error, UnicodeError):
        pass
    raise HTTPException(HTTPStatus.UNPROCESSABLE_CONTENT, "Invalid cursor")


def _page[T](values: Iterator[T], limit: int, encode: Callable[[T], str]) -> Page[T]:
    items = list(islice(values, limit + 1))
    return Page[T](
        items=items[:limit],
        next_cursor=encode(items[limit - 1]) if len(items) > limit else None,
    )


Access = Annotated[DiscoveryAccess, Depends(_access)]


@router.post("/discovery-runs", status_code=HTTPStatus.ACCEPTED)
def create_discovery_run(
    request: Request,
    response: Response,
    command: DiscoveryCommand,
    access: Access,
    idempotency_key: Annotated[IdempotencyKey, Header(alias="Idempotency-Key")],
) -> JobCreated:
    job = _execute(
        request,
        access,
        lambda repository: repository.submit(
            parse_asset_id(command.asset_id), command, idempotency_key
        ),
        retry_write=True,
    )
    response.headers["Location"] = f"/v1/jobs/{job.id}"
    return JobCreated(job_id=job.id)


@router.get("/jobs/{id}")
def get_job(request: Request, id: UUID, access: Access) -> JobStatusView:
    job, identity = _execute(request, access, lambda repository: repository.get_job(id))
    return JobStatusView(
        id=job.id,
        status=job.status,
        asset_id=asset_id(identity),
        attempt_count=job.attempt_count,
        created_at=job.created_at.astimezone(UTC),
    )


@router.get("/assets")
def list_assets(
    request: Request,
    access: Access,
    domain: Annotated[str | None, Query(min_length=1, pattern=r"[^\s\x00]")] = None,
    catalog_id: Annotated[str | None, Query(min_length=1, pattern=r"[^\s\x00]")] = None,
    limit: Limit = 50,
    cursor: Cursor = None,
) -> Page[AssetView]:
    after = _read_cursor(cursor, _asset_boundary)

    def read(repository: DiscoveryRepository) -> Page[AssetView]:
        items = (
            AssetView.from_scoped_table(table)
            for table in repository.assets()
            if (domain is None or table.domain == domain)
            and (
                catalog_id is None
                or table.metadata.pin.identity.catalog_id == catalog_id
            )
            and (
                after is None
                or (
                    table.metadata.pin.identity.catalog_id,
                    table.metadata.pin.identity.table_uuid,
                )
                > after
            )
        )
        return _page(
            items,
            limit,
            lambda item: _make_cursor(
                (item.catalog_id, item.table_uuid), _asset_boundary
            ),
        )

    return _execute(request, access, read)


@router.get("/assets/{id}/relations")
def list_relations(
    request: Request,
    id: AssetId,
    access: Access,
    domain: Annotated[str | None, Query(min_length=1, pattern=r"[^\s\x00]")] = None,
    type: RelationType | None = None,
    freshness: Freshness | None = None,
    min_score: Annotated[float | None, Query(ge=0, le=1, allow_inf_nan=False)] = None,
    limit: Limit = 50,
    cursor: Cursor = None,
) -> Page[RelationDetails]:
    after = _read_cursor(cursor, _relation_boundary)
    identity = parse_asset_id(id)

    def read(repository: DiscoveryRepository) -> Page[RelationDetails]:
        items = (
            RelationDetails.from_view(view)
            for view in repository.relations(identity, after, type)
            if (
                domain is None
                or domain
                == (
                    view.right_current_domain
                    if view.left.pin.identity == identity
                    else view.left_current_domain
                )
            )
            and (freshness is None or view.freshness == freshness)
            and (
                min_score is None
                or (
                    view.revision.score is not None and view.revision.score >= min_score
                )
            )
        )
        return _page(
            items, limit, lambda item: _make_cursor(item.id, _relation_boundary)
        )

    return _execute(request, access, read)


@router.get("/relations/{id}")
def get_relation(request: Request, id: UUID, access: Access) -> RelationDetails:
    return RelationDetails.from_view(
        _execute(request, access, lambda repository: repository.relation(id))
    )


@router.get("/relations/{id}/evidence")
def list_evidence(
    request: Request,
    id: UUID,
    access: Access,
    revision: Annotated[int | None, Query(gt=0)] = None,
    limit: Limit = 50,
    cursor: Cursor = None,
) -> Page[EvidenceView]:
    after = _read_cursor(cursor, _evidence_boundary)
    if after is not None and after[0] <= 0:
        raise HTTPException(HTTPStatus.UNPROCESSABLE_CONTENT, "Invalid cursor")

    def read(repository: DiscoveryRepository) -> Page[EvidenceView]:
        history = EvidenceHistory(repository, id)
        items = (
            view
            for item in history.items
            if (revision is None or item.revision == revision)
            and (after is None or (item.revision, item.id) > after)
            and (view := history.project(item)) is not None
        )
        return _page(
            items,
            limit,
            lambda item: _make_cursor((item.revision, item.id), _evidence_boundary),
        )

    return _execute(request, access, read)
