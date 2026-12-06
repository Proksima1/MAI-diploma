"""Public HTTP models and relation evidence projections."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict

from discovery.contracts import (
    Freshness,
    RelationType,
    ReviewState,
    Scope,
    TableVersion,
    VerificationState,
)
from discovery.db.discovery_runs import (
    RelationSide,
    RelationView,
    ScopedTable,
    asset_id,
    parse_asset_id,
)
from discovery.db.jobs import JobStatus
from discovery.structural_metadata import (
    DEFAULT_TOP_K,
    DomainRelation,
    GroupLimit,
    SearchOptions,
    SearchScope,
)


def normalize_asset_id(value: str) -> str:
    return asset_id(parse_asset_id(value))


type AssetId = Annotated[str, AfterValidator(normalize_asset_id)]


class DiscoveryCommand(SearchOptions):
    model_config = ConfigDict(extra="forbid")

    asset_id: AssetId
    top_k: GroupLimit = DEFAULT_TOP_K


class JobCreated(BaseModel):
    job_id: UUID


class JobStatusView(BaseModel):
    id: UUID
    status: JobStatus
    asset_id: str
    attempt_count: int
    created_at: datetime


class AssetVersion(BaseModel):
    snapshot_id: int | None
    schema_id: int
    partition_spec_id: int
    ref: str

    @classmethod
    def from_pin(cls, version: TableVersion) -> "AssetVersion":
        return cls(
            snapshot_id=version.snapshot_id,
            schema_id=version.schema_id,
            partition_spec_id=version.partition_spec_id,
            ref=version.ref,
        )


class AssetView(BaseModel):
    id: str
    catalog_id: str
    table_uuid: UUID
    namespace: tuple[str, ...]
    table_name: str
    domain: str
    version: AssetVersion

    @classmethod
    def from_scoped_table(cls, table: ScopedTable) -> "AssetView":
        metadata = table.metadata
        identity = metadata.pin.identity
        return cls(
            id=asset_id(identity),
            catalog_id=identity.catalog_id,
            table_uuid=identity.table_uuid,
            namespace=metadata.namespace,
            table_name=metadata.table_name,
            domain=table.domain,
            version=AssetVersion.from_pin(metadata.pin.version),
        )


class SideView(BaseModel):
    asset_id: str
    field_id: int
    column_name: str
    domain: str
    version: AssetVersion

    @classmethod
    def from_side(cls, side: RelationSide) -> "SideView":
        return cls(
            asset_id=asset_id(side.pin.identity),
            field_id=side.field_id,
            column_name=side.column_name,
            domain=side.domain,
            version=AssetVersion.from_pin(side.pin.version),
        )


class RelationDetails(BaseModel):
    id: UUID
    type: RelationType
    direction: Literal["undirected", "left_to_right"]
    left: SideView
    right: SideView
    revision: int
    verification_state: VerificationState
    verification_level: int
    review_state: ReviewState
    freshness: Freshness
    scope: Scope
    score: float | None
    domain_config_revision: int
    model_version: str | None
    feature_schema_version: str | None

    @classmethod
    def from_view(cls, view: RelationView) -> "RelationDetails":
        revision = view.revision
        relation_type = view.hypothesis.relation_type
        return cls(
            id=view.hypothesis.id,
            type=relation_type,
            direction="undirected"
            if relation_type == RelationType.JOIN_CANDIDATE
            else "left_to_right",
            left=SideView.from_side(view.left),
            right=SideView.from_side(view.right),
            revision=revision.revision,
            verification_state=revision.verification_state,
            verification_level=revision.verification_level,
            review_state=revision.review_state,
            freshness=view.freshness,
            scope=revision.scope,
            score=revision.score,
            domain_config_revision=revision.domain_config_revision,
            model_version=revision.model_version,
            feature_schema_version=revision.feature_schema_version,
        )


type Side = Literal["left", "right"]
type FeatureValue = bool | str


class EvidenceView(BaseModel):
    id: UUID
    revision: int
    kind: Literal["structural", "metadata_l1"]
    method: Literal["structural_l0", "metadata_l1"]
    created_at: datetime
    scope: Scope
    verification_level: int
    score: float | None
    domain_config_revision: int
    config_version: str | None
    search_scope: SearchScope | None = None
    top_k: int | None = None
    top_k_intra: int | None = None
    top_k_inter: int | None = None
    domain_relation: DomainRelation | None = None
    model_version: str | None
    feature_schema_version: str | None
    left: SideView
    right: SideView
    source_side: Side | None
    reasons: list[str]
    limitations: list[str]
    features: dict[str, FeatureValue]
    contributions: dict[str, float]


class Page[T](BaseModel):
    items: list[T]
    next_cursor: str | None
