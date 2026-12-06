"""Generate and publish structural join candidates for pinned Iceberg tables."""

import logging
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Literal, cast
from uuid import UUID, uuid5

from pydantic import ValidationError
from pyiceberg.schema import Schema
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine

from discovery.contracts import (
    Freshness,
    RelationType,
    ReviewState,
    Scope,
    TableIdentity,
    TableVersion,
    VerificationState,
)
from discovery.db.domains import DomainRegistryRepository, DomainRevisionNotFoundError
from discovery.db.jobs import (
    InvalidJobError,
    Job,
    JobLease,
    JobPublication,
    JobRepository,
    JsonObject,
    JsonValue,
)
from discovery.db.relations import (
    DependencyInput,
    EvidenceInput,
    RelationEndpoint,
    RelationOperationConflictError,
    RelationRepository,
    RevisionInput,
    ValidationRunInput,
)
from discovery.db.schema import column_profiles, l0_operations
from discovery.db.table_metadata import TableMetadataRepository
from discovery.iceberg import IcebergMetadataAdapter, Identifier
from discovery.structural_metadata import (
    DEFAULT_CONFIG_VERSION,
    DEFAULT_TOP_K,
    LEGACY_CONFIG_VERSION,
    DomainRelation,
    SearchOptions,
    SearchScope,
    StructuralField,
    StructuralJobPayload,
    TableMetadata,
    TablePin,
    domain_relation,
)

__all__ = [
    "StructuralField",
    "TablePin",
    "compatible_types",
    "compute_l0",
    "compute_structural_job",
    "generate_l0",
    "handle_l0",
    "prepare_l0_job",
    "prepare_tables",
    "publish_l0",
    "tokenize",
]

logger = logging.getLogger(__name__)

JOB_TYPE = "generate_l0"
_FEATURE_SCHEMA = "l0-features-v1"
_SYNONYMS = {"client": "customer"}
_GENERIC_TERMS = frozenset(
    {
        "a",
        "an",
        "and",
        "by",
        "for",
        "id",
        "identifier",
        "key",
        "of",
        "the",
        "to",
        "value",
    }
)
_SCALAR_TYPES = frozenset(
    {
        "int",
        "long",
        "float",
        "double",
        "date",
        "time",
        "timestamp",
        "timestamptz",
        "timestamp_ns",
        "timestamptz_ns",
        "string",
        "uuid",
        "binary",
    }
)
_WIDENING = {"int": "long", "float": "double"}
_DECIMAL = re.compile(r"decimal\(([1-9]\d*),(\d+)\)")
_FIXED = re.compile(r"fixed\[[1-9]\d*\]")
_LIMITATIONS: tuple[str, ...] = (
    "structural_evidence_only",
    "no_value_scan",
    "blocked_by_informative_keys_and_compatible_types",
)

type EndpointKey = tuple[bytes, UUID, int]
type BlockKey = tuple[str, str, str]
type Cardinality = Literal["unknown", "low", "other"]


def prepare_tables(
    engine: Engine,
    adapter: IcebergMetadataAdapter,
    identifiers: Iterable[Identifier],
) -> tuple[TablePin, ...]:
    """Read each explicitly supplied identifier and register the metadata it returns."""
    repository = TableMetadataRepository(engine)
    pins: list[TablePin] = []
    for identifier in identifiers:
        metadata = adapter.load_table(identifier)
        pin = TablePin(
            TableIdentity.model_validate(
                {
                    "catalog_id": metadata["catalog_id"],
                    "table_uuid": metadata["table_uuid"],
                }
            ),
            TableVersion.model_validate(
                {
                    "metadata_location": metadata["metadata_location"],
                    "schema_id": metadata["schema_id"],
                    "partition_spec_id": metadata["partition_spec_id"],
                    "ref": "main",
                    "snapshot_id": metadata["current_snapshot_id"],
                }
            ),
        )
        schema = Schema.model_validate(metadata["schema"])
        description = metadata.get("table_comment")
        repository.register(
            pin,
            namespace=identifier[:-1],
            table_name=identifier[-1],
            description=description if isinstance(description, str) else None,
            confirm_current=True,
            fields=tuple(
                StructuralField(
                    field.field_id, field.name, str(field.field_type), field.doc
                )
                for field in schema.fields
            ),
        )
        pins.append(pin)
    return tuple(pins)


def tokenize(text: str) -> tuple[str, ...]:
    """Split on separators, lower-to-upper and acronym-to-word boundaries."""
    tokens: list[str] = []
    start = 0
    for index, char in enumerate(text):
        if not char.isalnum():
            if start < index:
                tokens.append(text[start:index])
            start = index + 1
        elif index > start and char.isupper():
            previous = text[index - 1]
            next_lower = index + 1 < len(text) and text[index + 1].islower()
            if (
                previous.islower()
                or previous.isdigit()
                or (previous.isupper() and next_lower)
            ):
                tokens.append(text[start:index])
                start = index
    if start < len(text):
        tokens.append(text[start:])
    normalized = (token.casefold() for token in tokens)
    return tuple(_SYNONYMS.get(token, token) for token in normalized)


def _type_family(field_type: str) -> str | None:
    name = re.sub(r"\s+", "", field_type)
    if name in _SCALAR_TYPES:
        return _WIDENING.get(name, name)
    decimal = _DECIMAL.fullmatch(name)
    if decimal is not None and 0 <= int(decimal[2]) <= int(decimal[1]) <= 38:
        return name
    if _FIXED.fullmatch(name) is not None:
        return name
    return None


def compatible_types(left: str, right: str) -> bool:
    family = _type_family(left)
    return family is not None and family == _type_family(right)


@dataclass(frozen=True)
class _Profile:
    field_id: int | None = None
    cardinality: Cardinality = "unknown"


def _cardinality(metrics: JsonObject) -> Cardinality:
    ndv = metrics.get("ndv")
    if isinstance(ndv, dict):
        value = ndv.get("value")
        covered_files = ndv.get("covered_files")
        if (
            ndv.get("quality") == "exact"
            and ndv.get("scope") == "live_snapshot"
            and type(covered_files) is int
            and covered_files >= 0
            and covered_files == ndv.get("applicable_files")
            and type(value) is int
            and value >= 0
        ):
            return "low" if value <= 2 else "other"
    return "unknown"


def _profiles(connection: Connection, pin: TablePin) -> dict[int, _Profile]:
    statement = select(column_profiles.c.field_id, column_profiles.c.metrics).filter_by(
        table_identity=pin.identity.model_dump(mode="json"),
        table_version=pin.version.model_dump(mode="json"),
    )
    return {
        field_id: _Profile(field_id, _cardinality(metrics))
        for field_id, metrics in connection.execute(statement)
    }


@dataclass(frozen=True)
class _Field:
    pin: TablePin
    domain: str
    field: StructuralField
    family: str
    name: tuple[str, ...]
    name_tokens: frozenset[str]
    doc_tokens: frozenset[str]
    profile: _Profile

    @property
    def endpoint_key(self) -> EndpointKey:
        return (
            self.pin.identity.catalog_id.encode("utf-8"),
            self.pin.identity.table_uuid,
            self.field.field_id,
        )

    @property
    def keys(self) -> tuple[BlockKey, ...]:
        signature = (
            ((self.family, "name", "_".join(self.name)),) if self.name_tokens else ()
        )
        return signature + tuple(
            (self.family, "token", token)
            for token in sorted(self.name_tokens | self.doc_tokens)
        )

    @property
    def dependency(self) -> DependencyInput:
        return DependencyInput(self.pin.version, self.domain, self.profile.field_id)


@dataclass(frozen=True)
class StructuralMatch:
    source: _Field
    target: _Field
    block_signature: tuple[BlockKey, ...]
    features: JsonObject
    reasons: tuple[str, ...]
    priority: tuple[int, int, int, int, int]
    domain_relation: DomainRelation | None = None

    @property
    def ordered_endpoints(self) -> tuple[_Field, _Field]:
        if self.source.endpoint_key < self.target.endpoint_key:
            return self.source, self.target
        return self.target, self.source

    def domain_evidence(self) -> JsonObject:
        if self.domain_relation is None:
            return {}
        return {"domain_relation": self.domain_relation}

    def result(self) -> JsonObject:
        return {
            **self.domain_evidence(),
            "source_field_id": self.source.field.field_id,
            "target_identity": self.target.pin.identity.model_dump(mode="json"),
            "target_version": self.target.pin.version.model_dump(mode="json"),
            "target_field_id": self.target.field.field_id,
        }

    def evidence(self) -> JsonObject:
        return {
            **self.domain_evidence(),
            "source_identity": self.source.pin.identity.model_dump(mode="json"),
            "source_field_id": self.source.field.field_id,
            "block_signature": [":".join(key) for key in self.block_signature],
            "features": self.features,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class StructuralSearch:
    inputs: JsonObject
    candidates: tuple[StructuralMatch, ...]
    considered_pairs: tuple[JsonObject, ...]
    pair_exclusions: tuple[JsonObject, ...]
    blocking: JsonObject
    domain_revision: int
    config_version: str

    def validation_parameters(self) -> JsonObject:
        return {
            name: self.inputs[name]
            for name in (
                "config_version",
                "top_k",
                "search_scope",
                "top_k_intra",
                "top_k_inter",
            )
            if name in self.inputs
        }

    def result(self, candidates: list[JsonValue]) -> JsonObject:
        return {
            **self.inputs,
            "candidates": candidates,
            "blocking": self.blocking,
            "pair_exclusions": list(self.pair_exclusions),
            "considered_pairs": list(self.considered_pairs),
            "feature_schema_version": _FEATURE_SCHEMA,
        }


def _eligible_fields(
    connection: Connection,
    table: TableMetadata,
    domain: str,
    exclusions: Counter[str],
) -> Iterable[_Field]:
    profiles = _profiles(connection, table.pin)
    for field in table.fields:
        family = _type_family(field.field_type)
        if family is None:
            reason = "boolean" if field.field_type == "boolean" else "unsupported_type"
            exclusions[reason] += 1
            continue
        name = tokenize(field.name)
        yield _Field(
            table.pin,
            domain,
            field,
            family,
            name,
            frozenset(name) - _GENERIC_TERMS,
            frozenset(tokenize(field.doc or "")) - _GENERIC_TERMS,
            profiles.get(field.field_id, _Profile()),
        )


def _match(
    source: _Field,
    target: _Field,
    block_signature: tuple[BlockKey, ...],
    relation: DomainRelation | None = None,
) -> StructuralMatch:
    exact_name = bool(source.name_tokens) and source.name == target.name
    shared_name: list[JsonValue] = [*sorted(source.name_tokens & target.name_tokens)]
    shared_description: list[JsonValue] = [
        *sorted(
            (source.doc_tokens & (target.name_tokens | target.doc_tokens))
            | (source.name_tokens & target.doc_tokens)
        )
    ]
    exact_type = source.field.field_type == target.field.field_type
    low_cardinality = "low" in (source.profile.cardinality, target.profile.cardinality)
    reasons = ["compatible_type"]
    if exact_name:
        reasons.append("normalized_name_match")
    if shared_name:
        reasons.append("shared_name_token")
    if shared_description:
        reasons.append("shared_description_token")
    if low_cardinality:
        reasons.append("low_cardinality")
    if "unknown" in (source.profile.cardinality, target.profile.cardinality):
        reasons.append("unknown_cardinality")
    return StructuralMatch(
        source,
        target,
        block_signature,
        {
            "normalized_name_match": exact_name,
            "shared_name_tokens": shared_name,
            "shared_description_tokens": shared_description,
            "exact_type": exact_type,
            "source_cardinality": source.profile.cardinality,
            "target_cardinality": target.profile.cardinality,
        },
        tuple(reasons),
        (
            int(low_cardinality),
            -int(exact_name),
            -len(shared_name),
            -len(shared_description),
            -int(exact_type),
        ),
        relation,
    )


def _pin_key(pin: TablePin) -> tuple[str, UUID, str]:
    return (
        pin.identity.catalog_id,
        pin.identity.table_uuid,
        pin.version.model_dump_json(),
    )


def _pin_json(pin: TablePin) -> JsonObject:
    return {
        "identity": pin.identity.model_dump(mode="json"),
        "version": pin.version.model_dump(mode="json"),
    }


def _registered(repository: TableMetadataRepository, pin: TablePin) -> TableMetadata:
    table = repository.get(pin)
    if table is None:
        raise LookupError(f"Unknown table pin for {pin.identity.table_uuid}")
    return table


def compute_l0(
    engine: Engine,
    *,
    source: TablePin,
    allowed: Sequence[TablePin],
    domain_revision: int,
    top_k: int = DEFAULT_TOP_K,
    search_scope: SearchScope = "all",
    top_k_intra: int | None = None,
    top_k_inter: int | None = None,
    config_version: str = DEFAULT_CONFIG_VERSION,
) -> StructuralSearch:
    """Compute the pinned shortlist without publishing relation revisions."""
    if config_version not in (LEGACY_CONFIG_VERSION, DEFAULT_CONFIG_VERSION):
        raise ValueError("unknown L0 configuration version")
    options = SearchOptions(
        top_k=top_k,
        search_scope=search_scope,
        top_k_intra=top_k_intra,
        top_k_inter=top_k_inter,
    )
    legacy = config_version == LEGACY_CONFIG_VERSION
    if legacy and (
        search_scope != "all" or top_k_intra is not None or top_k_inter is not None
    ):
        raise ValueError("search settings require l0-v2")
    if type(domain_revision) is not int or domain_revision < 0:
        raise ValueError("domain_revision must be a nonnegative integer")
    try:
        snapshot = DomainRegistryRepository(engine).get_snapshot(domain_revision)
    except DomainRevisionNotFoundError as error:
        raise LookupError(f"Unknown domain revision {domain_revision}") from error
    scope = {entry.identity for entry in snapshot.scope}
    domains = {entry.identity: entry.domain_id for entry in snapshot.mappings}
    metadata = TableMetadataRepository(engine)
    source_metadata = _registered(metadata, source)
    source_namespace = source.identity.catalog_id, source_metadata.namespace
    if source_namespace not in scope:
        raise ValueError("source namespace is out of scope")
    source_domain = domains.get(source_namespace)
    allowed_pins = sorted(set(allowed), key=_pin_key)
    targets = [_registered(metadata, pin) for pin in allowed_pins]
    excluded: Counter[str] = Counter()
    postings: dict[BlockKey, list[int]] = defaultdict(list)
    target_fields: list[_Field] = []
    with engine.connect() as connection:
        source_fields = []
        if source_domain is None:
            excluded["unknown_domain"] += 1
        else:
            source_fields = list(
                _eligible_fields(connection, source_metadata, source_domain, excluded)
            )
            for table in targets:
                key = table.pin.identity.catalog_id, table.namespace
                domain = domains.get(key)
                if table.pin.identity == source.identity:
                    excluded["same_table"] += 1
                elif key not in scope:
                    excluded["out_of_scope"] += 1
                elif domain is None:
                    excluded["unknown_domain"] += 1
                elif not options.includes(
                    domain_relation(source_domain, domain), legacy=legacy
                ):
                    reason = (
                        "same_domain" if domain == source_domain else "different_domain"
                    )
                    excluded[reason] += 1
                else:
                    for field in _eligible_fields(connection, table, domain, excluded):
                        for block_key in field.keys:
                            postings[block_key].append(len(target_fields))
                        target_fields.append(field)

    counts = Counter(field.family for field in target_fields)
    candidates: list[StructuralMatch] = []
    pair_exclusions: list[JsonObject] = []
    considered_pairs: list[JsonObject] = []
    for field in sorted(source_fields, key=lambda field: field.field.field_id):
        blocks: dict[int, list[BlockKey]] = defaultdict(list)
        for block_key in field.keys:
            for target_index in postings.get(block_key, ()):
                blocks[target_index].append(block_key)
        excluded["incompatible_type"] += len(target_fields) - counts[field.family]
        excluded["no_shared_key"] += counts[field.family] - len(blocks)
        matches = [
            _match(
                field,
                target_fields[index],
                tuple(sorted(keys)),
                None
                if legacy
                else domain_relation(field.domain, target_fields[index].domain),
            )
            for index, keys in blocks.items()
        ]
        seen: set[EndpointKey] = set()
        accepted: Counter[DomainRelation] = Counter()
        for match in sorted(
            matches,
            key=lambda item: (
                item.priority,
                item.target.endpoint_key,
                _pin_key(item.target.pin),
            ),
        ):
            endpoint = match.target.endpoint_key
            relation = match.domain_relation or "inter_domain"
            if endpoint in seen:
                decision = "duplicate_endpoint"
            elif accepted[relation] >= options.limit(relation):
                decision = "top_k"
            else:
                decision = "included"
                candidates.append(match)
                accepted[relation] += 1
            seen.add(endpoint)
            if decision != "included":
                pair_exclusions.append({**match.result(), "reason": decision})
            considered_pairs.append(
                {**match.result(), **match.evidence(), "decision": decision}
            )

    return StructuralSearch(
        {
            "source": _pin_json(source),
            "allowed": [_pin_json(pin) for pin in allowed_pins],
            "domain_revision": domain_revision,
            **options.parameters(config_version),
            "config_version": config_version,
        },
        tuple(candidates),
        tuple(considered_pairs),
        tuple(pair_exclusions),
        {
            "comparisons": len(considered_pairs),
            "exclusions": {
                reason: count for reason, count in excluded.items() if count > 0
            },
        },
        domain_revision,
        config_version,
    )


def publication_order(
    search: StructuralSearch,
) -> list[tuple[int, StructuralMatch]]:
    # Every transaction takes relation locks in canonical endpoint-pair order.
    return sorted(
        enumerate(search.candidates),
        key=lambda pair: tuple(
            field.endpoint_key for field in pair[1].ordered_endpoints
        ),
    )


def _publication_limitations(search: StructuralSearch) -> list[JsonValue]:
    limitations: list[JsonValue] = list(_LIMITATIONS)
    if (
        search.config_version == LEGACY_CONFIG_VERSION
        or search.inputs.get("search_scope") == "inter_domain"
    ):
        limitations.insert(2, "restricted_to_pinned_inter_domain_scope")
    else:
        limitations.insert(2, "restricted_to_pinned_scope")
    if search.inputs.get("search_scope") == "all":
        limitations.append("top_k_per_source_field_and_domain_relation")
    else:
        limitations.append("top_k_per_source_field")
    return limitations


def publish_l0(
    engine: Engine,
    connection: Connection,
    search: StructuralSearch,
    *,
    operation_id: UUID,
    lease: JobLease | None = None,
) -> JsonObject:
    """Publish the shortlist and its report using the caller's transaction."""
    inserted = connection.scalar(
        insert(l0_operations)
        .values(id=operation_id, inputs=search.inputs)
        .on_conflict_do_nothing()
        .returning(l0_operations.c.id)
    )
    if inserted is None:
        previous_inputs, previous_result = connection.execute(
            select(l0_operations.c.inputs, l0_operations.c.result).filter_by(
                id=operation_id
            )
        ).one()
        if previous_inputs != search.inputs:
            raise RelationOperationConflictError(
                f"operation {operation_id} has different L0 inputs"
            )
        return cast(JsonObject, previous_result)

    repository = RelationRepository(engine)
    revision = RevisionInput(
        domain_config_revision=search.domain_revision,
        verification_state=VerificationState.PROPOSED,
        freshness=Freshness.FRESH,
        review_state=ReviewState.UNREVIEWED,
        scope=Scope.METADATA,
        verification_level=0,
        model_version=search.config_version,
        feature_schema_version=_FEATURE_SCHEMA,
    )
    published: dict[int, JsonObject] = {}
    for index, candidate in publication_order(search):
        left, right = candidate.ordered_endpoints
        hypothesis_id = repository.ensure_hypothesis(
            RelationType.JOIN_CANDIDATE,
            RelationEndpoint(left.pin.identity, left.field.field_id),
            RelationEndpoint(right.pin.identity, right.field.field_id),
            connection=connection,
        )
        run_id = uuid5(operation_id, f"l0:{hypothesis_id}:run")
        revision_number = repository.append_revision(
            hypothesis_id,
            expected_revision=None,
            operation_id=operation_id,
            revision_input=revision,
            left_dependency=left.dependency,
            right_dependency=right.dependency,
            run=ValidationRunInput(
                id=run_id,
                method="structural_l0",
                parameters={
                    **search.validation_parameters(),
                    "feature_schema_version": _FEATURE_SCHEMA,
                },
                measurements={"comparisons": search.blocking["comparisons"]},
                limitations=_publication_limitations(search),
                actual_cost={},
                job_id=lease.job.id if lease else None,
                attempt_no=lease.attempt_no if lease else None,
            ),
            evidence=[
                EvidenceInput(
                    uuid5(run_id, "structural"), "structural", candidate.evidence()
                )
            ],
            connection=connection,
        )
        published[index] = {
            **candidate.result(),
            "hypothesis_id": str(hypothesis_id),
            "revision": revision_number,
        }
    result = search.result([published[index] for index in range(len(published))])
    connection.execute(
        update(l0_operations)
        .where(l0_operations.c.id == operation_id)
        .values(result=result)
    )
    return result


def generate_l0(
    engine: Engine,
    *,
    source: TablePin,
    allowed: Sequence[TablePin],
    domain_revision: int,
    top_k: int = DEFAULT_TOP_K,
    search_scope: SearchScope = "all",
    top_k_intra: int | None = None,
    top_k_inter: int | None = None,
    config_version: str = DEFAULT_CONFIG_VERSION,
    operation_id: UUID,
) -> JsonObject:
    search = compute_l0(
        engine,
        source=source,
        allowed=allowed,
        domain_revision=domain_revision,
        top_k=top_k,
        search_scope=search_scope,
        top_k_intra=top_k_intra,
        top_k_inter=top_k_inter,
        config_version=config_version,
    )
    with engine.begin() as connection:
        return publish_l0(engine, connection, search, operation_id=operation_id)


def compute_structural_job(engine: Engine, job: Job) -> StructuralSearch:
    """Validate the shared L0/L1 payload and compute the pinned shortlist."""
    try:
        payload = StructuralJobPayload.model_validate(job.payload)
    except ValidationError:
        raise InvalidJobError("invalid_payload") from None
    return compute_l0(
        engine,
        source=payload.source,
        allowed=payload.allowed,
        domain_revision=payload.domain_revision,
        top_k=payload.top_k,
        search_scope=payload.search_scope,
        top_k_intra=payload.top_k_intra,
        top_k_inter=payload.top_k_inter,
        config_version=payload.config_version,
    )


def prepare_l0_job(engine: Engine, job: Job) -> JobPublication:
    if job.job_type != JOB_TYPE:
        raise InvalidJobError("unknown_job_type")
    search = compute_structural_job(engine, job)

    def publish(connection: Connection, lease: JobLease) -> JsonObject:
        return publish_l0(
            engine, connection, search, operation_id=lease.job.id, lease=lease
        )

    return publish


def handle_l0(engine: Engine, lease: JobLease) -> JsonObject:
    """Compute and complete an L0 job with publication protected by the lease."""
    publication = prepare_l0_job(engine, lease.job)
    result = JobRepository(engine).complete_publication(lease, publication)
    logger.info(
        "lzero.generation.completed",
        extra={"job_id": str(lease.job.id), "attempt_no": lease.attempt_no},
    )
    return result
