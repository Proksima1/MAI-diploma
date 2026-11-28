"""Shared contracts for asset identity, Iceberg versions, and relation state."""

from enum import StrEnum
from typing import Annotated, Generic, TypeVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StringConstraints

_NonBlankString = Annotated[str, StringConstraints(strict=True, pattern=r"\S")]
CatalogId = _NonBlankString

_SnapshotId = TypeVar("_SnapshotId", bound=int | None, default=StrictInt | None)


class TableIdentity(BaseModel):
    model_config = ConfigDict(frozen=True)

    catalog_id: CatalogId
    table_uuid: UUID


class ColumnIdentity(BaseModel):
    model_config = ConfigDict(frozen=True)

    table_uuid: UUID
    field_id: Annotated[StrictInt, Field(gt=0)]


class TableVersion(BaseModel, Generic[_SnapshotId]):
    """Iceberg metadata and the snapshot, if any, selected by its ref."""

    model_config = ConfigDict(frozen=True)

    metadata_location: _NonBlankString
    schema_id: Annotated[StrictInt, Field(ge=0)]
    partition_spec_id: Annotated[StrictInt, Field(ge=0)]
    ref: _NonBlankString
    snapshot_id: _SnapshotId


class ValidationVersionPair(BaseModel):
    """Ordered table versions with snapshots used to validate a relation."""

    model_config = ConfigDict(frozen=True)

    left: TableVersion[StrictInt]
    right: TableVersion[StrictInt]


class QueryVersionPair(BaseModel):
    """Snapshots known from an observed query, with null for unknown values."""

    model_config = ConfigDict(frozen=True)

    left_snapshot_id: StrictInt | None = None
    right_snapshot_id: StrictInt | None = None


class RelationType(StrEnum):
    JOIN_CANDIDATE = "join_candidate"
    INCLUSION_DEPENDENCY = "inclusion_dependency"
    FOREIGN_KEY_CANDIDATE = "foreign_key_candidate"


class Scope(StrEnum):
    METADATA = "metadata"
    SAMPLE = "sample"
    FULL = "full"


class VerificationState(StrEnum):
    PROPOSED = "proposed"
    VALIDATING = "validating"
    SUPPORTED = "supported"
    REFUTED = "refuted"
    INCONCLUSIVE = "inconclusive"


class Freshness(StrEnum):
    FRESH = "fresh"
    STALE = "stale"
    ORPHANED = "orphaned"


class ReviewState(StrEnum):
    UNREVIEWED = "unreviewed"
    APPROVED = "approved"
    REJECTED = "rejected"


class RelationState(BaseModel):
    model_config = ConfigDict(validate_assignment=True)

    verification_state: VerificationState
    freshness: Freshness
    review_state: ReviewState
