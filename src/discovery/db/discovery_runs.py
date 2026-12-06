"""Consistent, permission-aware reads and submission of public discovery runs."""

from collections.abc import Iterator
from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import or_, select
from sqlalchemy.engine import Connection, Engine

from discovery.contracts import Freshness, RelationType, TableIdentity
from discovery.db.domains import DomainRegistryRepository
from discovery.db.jobs import IdempotencyConflictError, Job, JobRepository
from discovery.db.relations import (
    DependencyInput,
    Evidence,
    Hypothesis,
    HypothesisRevision,
    RelationEndpoint,
    RelationRepository,
)
from discovery.db.schema import hypotheses
from discovery.db.table_metadata import TableMetadataRepository
from discovery.structural_metadata import (
    DEFAULT_CONFIG_VERSION,
    LEGACY_CONFIG_VERSION,
    SCOPE_FIELDS,
    SearchOptions,
    StructuralJobPayload,
    TableMetadata,
    TablePin,
    domain_relation,
)

_API_JOB_NAMESPACE = "discovery-api:v1:"


def asset_id(identity: TableIdentity) -> str:
    return f"{identity.catalog_id}:{identity.table_uuid}"


def parse_asset_id(value: str) -> TableIdentity:
    catalog, separator, identifier = value.rpartition(":")
    if not separator or "\x00" in catalog:
        raise ValueError("Invalid asset ID")
    # UUID() accepts braces and several alternate spellings. Public IDs use the
    # standard hyphenated representation.
    table_uuid = UUID(identifier)
    if str(table_uuid) != identifier.lower():
        raise ValueError("Invalid asset ID")
    return TableIdentity(catalog_id=catalog, table_uuid=table_uuid)


@dataclass(frozen=True)
class DiscoveryAccess:
    role: str
    domains: frozenset[str] | None = None
    tables: frozenset[str] | None = None

    def allows(self, identity: TableIdentity, domain: str) -> bool:
        return (self.domains is None or domain in self.domains) and (
            self.tables is None or asset_id(identity) in self.tables
        )

    @property
    def job_prefix(self) -> str:
        return f"{_API_JOB_NAMESPACE}{self.role}:"


@dataclass(frozen=True)
class ScopedTable:
    metadata: TableMetadata
    domain: str


@dataclass(frozen=True)
class RelationSide:
    pin: TablePin
    field_id: int
    column_name: str
    domain: str


@dataclass(frozen=True)
class RelationView:
    hypothesis: Hypothesis
    revision: HypothesisRevision
    left: RelationSide
    right: RelationSide
    freshness: Freshness
    left_current_domain: str
    right_current_domain: str


class DiscoveryNotFoundError(LookupError):
    """Requested discovery data is unavailable to the caller."""


class DiscoveryRepository:
    """Use one transaction snapshot for scope, metadata, history and jobs."""

    def __init__(
        self, engine: Engine, connection: Connection, access: DiscoveryAccess
    ) -> None:
        self.connection = connection
        self._access = access
        self._domains = DomainRegistryRepository(engine)
        self._metadata = TableMetadataRepository(engine)
        self._relations = RelationRepository(engine)
        self._jobs = JobRepository(engine)
        snapshot = self._domains.get_snapshot(connection=connection)
        self._domain_revision = snapshot.revision
        self._in_scope = {key.identity for key in snapshot.scope}
        self._domain_by_namespace = {
            mapping.identity: mapping.domain_id for mapping in snapshot.mappings
        }
        self._current: dict[TableIdentity, ScopedTable | None] = {}
        self._pins: dict[TablePin, TableMetadata | None] = {}

    def _remember_current(self, metadata: TableMetadata) -> ScopedTable | None:
        self._pins[metadata.pin] = metadata
        domain = self._visible_domain(metadata)
        table = ScopedTable(metadata, domain) if domain is not None else None
        self._current[metadata.pin.identity] = table
        return table

    def _current_table(self, identity: TableIdentity) -> ScopedTable | None:
        if identity not in self._current:
            metadata = self._metadata.get_current(self.connection, identity)
            if metadata is None:
                self._current[identity] = None
                return None
            return self._remember_current(metadata)
        return self._current[identity]

    def _visible_domain(self, metadata: TableMetadata) -> str | None:
        identity = metadata.pin.identity
        key = identity.catalog_id, metadata.namespace
        domain = self._domain_by_namespace.get(key)
        if (
            key in self._in_scope
            and domain is not None
            and self._access.allows(identity, domain)
        ):
            return domain
        return None

    def _get_pin(self, pin: TablePin) -> TableMetadata | None:
        if pin not in self._pins:
            self._pins[pin] = self._metadata.get(pin, connection=self.connection)
        return self._pins[pin]

    def _require_asset(self, identity: TableIdentity) -> ScopedTable:
        asset = self._current_table(identity)
        if asset is None:
            raise DiscoveryNotFoundError("Asset not found")
        return asset

    def assets(self) -> Iterator[ScopedTable]:
        tables = self._metadata.list_current(self.connection)
        for metadata in sorted(
            tables,
            key=lambda table: (
                table.pin.identity.catalog_id,
                table.pin.identity.table_uuid,
            ),
        ):
            table = self._remember_current(metadata)
            if table is not None:
                yield table

    def submit(self, identity: TableIdentity, options: SearchOptions, key: str) -> Job:
        server_key = self._access.job_prefix + sha256(key.encode()).hexdigest()
        existing = self._jobs.get_by_key(server_key, connection=self.connection)
        if existing is not None:
            original = self._require_job_access(existing)
            self._require_asset(identity)
            version = original.config_version
            explicit_scope = bool(options.model_fields_set & SCOPE_FIELDS)
            if (
                identity != original.source.identity
                or (version == LEGACY_CONFIG_VERSION and explicit_scope)
                or options.parameters(version) != original.parameters(version)
            ):
                raise IdempotencyConflictError("Idempotency key already used")
            return existing

        source = self._require_asset(identity)
        payload = StructuralJobPayload(
            source=source.metadata.pin,
            allowed=[
                asset.metadata.pin
                for asset in self.assets()
                if asset.metadata.pin.identity != identity
                and options.includes(domain_relation(source.domain, asset.domain))
            ],
            top_k=options.top_k,
            search_scope=options.search_scope,
            top_k_intra=options.limit("intra_domain"),
            top_k_inter=options.limit("inter_domain"),
            domain_revision=self._domain_revision,
            config_version=DEFAULT_CONFIG_VERSION,
        )
        return self._jobs.enqueue(
            job_type="generate_l1",
            idempotency_key=server_key,
            payload=payload.model_dump(mode="json"),
            connection=self.connection,
        )

    def get_job(self, job_id: UUID) -> tuple[Job, TableIdentity]:
        job = self._jobs.get(job_id, connection=self.connection)
        if job is None:
            raise DiscoveryNotFoundError("Job not found")
        return job, self._require_job_access(job).source.identity

    def _require_job_access(self, job: Job) -> StructuralJobPayload:
        if job.job_type != "generate_l1" or not job.idempotency_key.startswith(
            self._access.job_prefix
        ):
            raise DiscoveryNotFoundError("Job not found")
        payload = StructuralJobPayload.model_validate(job.payload)
        submitted_domains = self._domain_by_namespace
        if payload.domain_revision != self._domain_revision:
            submitted = self._domains.get_snapshot(
                payload.domain_revision, connection=self.connection
            )
            submitted_domains = {
                mapping.identity: mapping.domain_id for mapping in submitted.mappings
            }
        for pin in (payload.source, *payload.allowed):
            stored = self._get_pin(pin)
            if (
                self._current_table(pin.identity) is None
                or stored is None
                or self._visible_domain(stored) is None
            ):
                raise DiscoveryNotFoundError("Job not found")
            original_domain = submitted_domains.get(
                (pin.identity.catalog_id, stored.namespace)
            )
            if original_domain is None or not self._access.allows(
                pin.identity, original_domain
            ):
                raise DiscoveryNotFoundError("Job not found")
        return payload

    def relations(
        self,
        identity: TableIdentity,
        after: UUID | None,
        relation_type: RelationType | None,
    ) -> Iterator[RelationView]:
        self._require_asset(identity)
        columns = hypotheses.c
        statement = select(columns.id).where(
            or_(
                (columns.left_catalog_id == identity.catalog_id)
                & (columns.left_table_uuid == identity.table_uuid),
                (columns.right_catalog_id == identity.catalog_id)
                & (columns.right_table_uuid == identity.table_uuid),
            )
        )
        if after is not None:
            statement = statement.where(columns.id > after)
        if relation_type is not None:
            statement = statement.where(columns.relation_type == relation_type)
        for relation_id in self.connection.scalars(statement.order_by(columns.id)):
            hypothesis = self._relations.get_hypothesis(
                relation_id, connection=self.connection
            )
            if hypothesis is not None and hypothesis.current is not None:
                view = self._relation_view(hypothesis, hypothesis.current)
                if view is not None:
                    yield view

    def relation(self, relation_id: UUID) -> RelationView:
        hypothesis = self._relations.get_hypothesis(
            relation_id, connection=self.connection
        )
        if hypothesis is not None and hypothesis.current is not None:
            view = self._relation_view(hypothesis, hypothesis.current)
            if view is not None:
                return view
        raise DiscoveryNotFoundError("Relation not found")

    def _relation_view(
        self, hypothesis: Hypothesis, revision: HypothesisRevision
    ) -> RelationView | None:
        if revision.freshness == Freshness.ORPHANED:
            return None
        left_current = self._current_table(hypothesis.left.table_identity)
        right_current = self._current_table(hypothesis.right.table_identity)
        if left_current is None or right_current is None:
            return None
        left = self._side(hypothesis.left, revision.left_dependency, left_current)
        right = self._side(hypothesis.right, revision.right_dependency, right_current)
        if left is None or right is None:
            return None
        freshness = revision.freshness
        if (
            left.pin != left_current.metadata.pin
            or left.domain != left_current.domain
            or right.pin != right_current.metadata.pin
            or right.domain != right_current.domain
        ):
            freshness = Freshness.STALE
        return RelationView(
            hypothesis,
            revision,
            left,
            right,
            freshness,
            left_current.domain,
            right_current.domain,
        )

    def _side(
        self,
        endpoint: RelationEndpoint,
        dependency: DependencyInput,
        current: ScopedTable,
    ) -> RelationSide | None:
        pin = TablePin(endpoint.table_identity, dependency.table_version)
        stored = self._get_pin(pin)
        domain = dependency.domain_id
        if (
            stored is None
            or self._visible_domain(stored) is None
            or domain is None
            or not self._access.allows(pin.identity, domain)
            or not any(
                field.field_id == endpoint.field_id for field in current.metadata.fields
            )
        ):
            return None
        for field in stored.fields:
            if field.field_id == endpoint.field_id:
                return RelationSide(pin, field.field_id, field.name, domain)
        return None

    def history(
        self, relation_id: UUID
    ) -> tuple[dict[int, HypothesisRevision], dict[int, RelationView], list[Evidence]]:
        current = self.relation(relation_id)
        revisions = {
            revision.revision: revision
            for revision in self._relations.list_revisions(
                relation_id, connection=self.connection
            )
        }
        views = {
            number: view
            for number, revision in revisions.items()
            if (view := self._relation_view(current.hypothesis, revision)) is not None
        }
        return (
            revisions,
            views,
            self._relations.list_evidence(relation_id, connection=self.connection),
        )

    def job_source(self, job_id: UUID) -> TableIdentity | None:
        job = self._jobs.get(job_id, connection=self.connection)
        if job is None:
            return None
        try:
            return StructuralJobPayload.model_validate(job.payload).source.identity
        except ValidationError:
            return None
