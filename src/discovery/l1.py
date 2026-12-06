"""Score pinned structural candidates using stored Iceberg metadata."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import cast
from uuid import UUID, uuid5

from sqlalchemy import Integer, bindparam, column, func, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import Connection, Engine

from discovery.contracts import (
    Freshness,
    ReviewState,
    Scope,
    TableIdentity,
    TableVersion,
    VerificationState,
)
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
    RelationRepository,
    RevisionInput,
    ValidationRunInput,
)
from discovery.db.schema import column_profiles, file_metrics
from discovery.l0 import (
    StructuralMatch,
    StructuralSearch,
    compatible_types,
    compute_structural_job,
    publication_order,
    publish_l0,
)
from discovery.structural_metadata import TablePin

MODEL_VERSION = "l1-v1"
FEATURE_SCHEMA_VERSION = "l1-features-v1"
JOB_TYPE = "generate_l1"

_LIMITATIONS = (
    "metadata_only",
    "physical_data_files",
    "values_not_checked",
    "uniqueness_not_checked",
    "inclusion_not_checked",
    "intersection_not_checked",
)
_INTEGER_BITS = {"int": 32, "long": 64}
_RANGE_CONTRIBUTIONS = {"compatible": 0.15, "disjoint": -0.15, "unknown": 0.0}

type _FieldPin = tuple[TablePin, int]


@dataclass(frozen=True)
class ScoredMatch:
    score: float
    features: JsonObject
    contributions: dict[str, float]
    limitations: tuple[str, ...]

    def evidence(self) -> JsonObject:
        return {
            "score": self.score,
            "features": self.features,
            "contributions": dict[str, JsonValue](self.contributions),
            "limitations": list(self.limitations),
            "model_version": MODEL_VERSION,
            "feature_schema_version": FEATURE_SCHEMA_VERSION,
        }


@dataclass(frozen=True)
class _Profile:
    metrics: JsonObject | None
    data_files: int
    has_deletes: bool

    def _read_pair(
        self, names: tuple[str, str], qualities: tuple[str, ...]
    ) -> tuple[tuple[int, int] | None, str]:
        if self.metrics is None:
            return None, "missing_profile"
        if self.has_deletes:
            return None, "delete_files"
        if self.data_files == 0:
            return None, "insufficient_coverage"

        metrics = [self.metrics.get(name) for name in names]
        values: list[int] = []
        has_insufficient_coverage = False
        has_invalid_metric = False
        for metric in metrics:
            if not isinstance(metric, dict):
                has_invalid_metric = True
                continue
            covered = metric.get("covered_files")
            applicable = metric.get("applicable_files")
            if (
                type(covered) is int
                and type(applicable) is int
                and 0 <= covered <= applicable <= self.data_files
                and covered < self.data_files
            ):
                has_insufficient_coverage = True
            value = metric.get("value")
            if (
                type(covered) is not int
                or type(applicable) is not int
                or covered != self.data_files
                or applicable != self.data_files
                or metric.get("scope") != "physical_data_files"
                or metric.get("quality") not in qualities
                or type(value) is not int
            ):
                has_invalid_metric = True
            else:
                values.append(value)

        if has_insufficient_coverage:
            return None, "insufficient_coverage"
        if has_invalid_metric:
            return None, "invalid_metric"
        return (values[0], values[1]), "usable"

    def range_bounds(self, field_type: str) -> tuple[tuple[int, int] | None, str]:
        bits = _INTEGER_BITS.get(field_type)
        if self.metrics is not None and not self.has_deletes and bits is None:
            return None, "unsupported_type"
        bounds, reason = self._read_pair(
            ("lower_bounds", "upper_bounds"), ("conservative", "exact")
        )
        if bounds is None or bits is None:
            return None, reason
        limit = 1 << (bits - 1)
        if not -limit <= bounds[0] <= bounds[1] < limit:
            return None, "invalid_metric"
        return bounds, reason

    def null_fraction(self, field_type: str) -> tuple[float | None, str]:
        if (
            self.metrics is not None
            and not self.has_deletes
            and not compatible_types(field_type, field_type)
        ):
            return None, "unsupported_type"
        counts, reason = self._read_pair(
            ("null_value_counts", "value_counts"), ("exact",)
        )
        if counts is None:
            return None, reason
        null_count, value_count = counts
        if value_count <= 0 or not 0 <= null_count <= value_count:
            return None, "invalid_metric"
        return null_count / value_count, reason


def score_match(
    match: StructuralMatch,
    *,
    source_metrics: JsonObject | None,
    target_metrics: JsonObject | None,
    source_data_files: int,
    target_data_files: int,
    source_has_deletes: bool,
    target_has_deletes: bool,
) -> ScoredMatch:
    """Rank one candidate and expose only derived features."""
    source = _Profile(source_metrics, source_data_files, source_has_deletes)
    target = _Profile(target_metrics, target_data_files, target_has_deletes)
    source_type = match.source.field.field_type
    target_type = match.target.field.field_type
    source_bounds, source_range_reason = source.range_bounds(source_type)
    target_bounds, target_range_reason = target.range_bounds(target_type)
    range_state = "unknown"
    if source_bounds is not None and target_bounds is not None:
        overlaps = (
            source_bounds[0] <= target_bounds[1]
            and target_bounds[0] <= source_bounds[1]
        )
        range_state = "compatible" if overlaps else "disjoint"
    source_null, source_null_reason = source.null_fraction(source_type)
    target_null, target_null_reason = target.null_fraction(target_type)

    normalized_name_match = match.features["normalized_name_match"] is True
    shared_name = bool(match.features["shared_name_tokens"])
    shared_description = bool(match.features["shared_description_tokens"])
    exact_type = match.features["exact_type"] is True
    features: JsonObject = {
        "normalized_name_match": normalized_name_match,
        "shared_name": shared_name,
        "shared_description": shared_description,
        "exact_type": exact_type,
        "range_state": range_state,
        "range_missing": range_state == "unknown",
        "source_null_fraction": source_null,
        "target_null_fraction": target_null,
        "source_null_missing": source_null is None,
        "target_null_missing": target_null is None,
        "source_has_deletes": source_has_deletes,
        "target_has_deletes": target_has_deletes,
        "source_range_reason": source_range_reason,
        "target_range_reason": target_range_reason,
        "source_null_reason": source_null_reason,
        "target_null_reason": target_null_reason,
        "source_data_files": source_data_files,
        "target_data_files": target_data_files,
    }
    contributions = {
        "base": 0.25,
        "normalized_name_match": 0.20 * normalized_name_match,
        "shared_name": 0.10 * shared_name,
        "shared_description": 0.10 * shared_description,
        "exact_type": 0.10 * exact_type,
        "range": _RANGE_CONTRIBUTIONS[range_state],
        "source_null": 0.05 * (1 - source_null) if source_null is not None else 0.0,
        "target_null": 0.05 * (1 - target_null) if target_null is not None else 0.0,
    }
    return ScoredMatch(
        round(sum(contributions.values()), 6), features, contributions, _LIMITATIONS
    )


def _read_profiles(
    engine: Engine, field_pins: Sequence[_FieldPin]
) -> dict[_FieldPin, _Profile]:
    requests = [
        {
            "table_identity": pin.identity.model_dump(mode="json"),
            "table_version": pin.version.model_dump(mode="json"),
            "field_id": field_id,
        }
        for pin, field_id in field_pins
    ]
    requested_fields = (
        func.jsonb_to_recordset(bindparam("requests", requests, type_=JSONB))
        .table_valued(
            column("table_identity", JSONB),
            column("table_version", JSONB),
            column("field_id", Integer),
        )
        .render_derived(name="requested_fields", with_types=True)
    )
    requested_pins = (
        select(requested_fields.c.table_identity, requested_fields.c.table_version)
        .distinct()
        .subquery()
    )
    coverage = (
        select(
            file_metrics.c.table_identity,
            file_metrics.c.table_version,
            func.count().filter(file_metrics.c.content == "data").label("data_files"),
            func.bool_or(file_metrics.c.content.in_(("position", "equality"))).label(
                "has_deletes"
            ),
        )
        .join(
            requested_pins,
            (requested_pins.c.table_identity == file_metrics.c.table_identity)
            & (requested_pins.c.table_version == file_metrics.c.table_version),
        )
        .group_by(file_metrics.c.table_identity, file_metrics.c.table_version)
        .subquery()
    )
    statement = (
        select(
            requested_fields.c.table_identity,
            requested_fields.c.table_version,
            requested_fields.c.field_id,
            column_profiles.c.metrics,
            func.coalesce(coverage.c.data_files, 0),
            func.coalesce(coverage.c.has_deletes, False),
        )
        .select_from(requested_fields)
        .outerjoin(
            column_profiles,
            (requested_fields.c.table_identity == column_profiles.c.table_identity)
            & (requested_fields.c.table_version == column_profiles.c.table_version)
            & (requested_fields.c.field_id == column_profiles.c.field_id),
        )
        .outerjoin(
            coverage,
            (requested_fields.c.table_identity == coverage.c.table_identity)
            & (requested_fields.c.table_version == coverage.c.table_version),
        )
    )
    # Both sides of the profile publication are read in one PostgreSQL snapshot.
    with engine.connect() as connection:
        return {
            (
                TablePin(
                    TableIdentity.model_validate(identity),
                    TableVersion.model_validate(version),
                ),
                field_id,
            ): _Profile(metrics, data_files, has_deletes)
            for identity, version, field_id, metrics, data_files, has_deletes in connection.execute(
                statement
            )
        }


def compute_l1(engine: Engine, search: StructuralSearch) -> tuple[ScoredMatch, ...]:
    """Read metrics for all shortlisted fields and calculate the L1 scores."""
    if len(search.candidates) == 0:
        return ()
    field_pins = tuple(
        dict.fromkeys(
            (field.pin, field.field.field_id)
            for match in search.candidates
            for field in (match.source, match.target)
        )
    )
    profiles = _read_profiles(engine, field_pins)
    scores = []
    for match in search.candidates:
        source = profiles[match.source.pin, match.source.field.field_id]
        target = profiles[match.target.pin, match.target.field.field_id]
        scores.append(
            score_match(
                match,
                source_metrics=source.metrics,
                target_metrics=target.metrics,
                source_data_files=source.data_files,
                target_data_files=target.data_files,
                source_has_deletes=source.has_deletes,
                target_has_deletes=target.has_deletes,
            )
        )
    return tuple(scores)


def publish_l1(
    engine: Engine,
    connection: Connection,
    search: StructuralSearch,
    scores: Sequence[ScoredMatch],
    *,
    lease: JobLease,
) -> JsonObject:
    """Publish both stages in the transaction owned by the job completion."""
    if len(scores) != len(search.candidates):
        raise ValueError("scores must correspond to the L0 shortlist")

    result = publish_l0(
        engine, connection, search, operation_id=lease.job.id, lease=lease
    )
    l0_candidates = cast(list[JsonObject], result["candidates"])
    repository = RelationRepository(engine)
    operation_id = uuid5(lease.job.id, "l1")
    candidates: list[JsonValue] = [None] * len(scores)
    for index, match in publication_order(search):
        l0_candidate = l0_candidates[index]
        hypothesis_id = UUID(cast(str, l0_candidate["hypothesis_id"]))
        l0_revision = cast(int, l0_candidate["revision"])
        scored = scores[index]
        left, right = match.ordered_endpoints
        dependencies = []
        for field in (left, right):
            side = "source" if field is match.source else "target"
            profile_exists = scored.features[f"{side}_null_reason"] != "missing_profile"
            dependencies.append(
                DependencyInput(
                    field.pin.version,
                    field.domain,
                    field.field.field_id if profile_exists else None,
                )
            )

        run_id = uuid5(operation_id, f"{hypothesis_id}:run")
        evidence = {**scored.evidence(), **match.domain_evidence()}
        revision = repository.append_revision(
            hypothesis_id,
            expected_revision=l0_revision,
            operation_id=operation_id,
            revision_input=RevisionInput(
                domain_config_revision=search.domain_revision,
                verification_state=VerificationState.PROPOSED,
                freshness=Freshness.FRESH,
                review_state=ReviewState.UNREVIEWED,
                scope=Scope.METADATA,
                verification_level=1,
                score=scored.score,
                model_version=MODEL_VERSION,
                feature_schema_version=FEATURE_SCHEMA_VERSION,
            ),
            left_dependency=dependencies[0],
            right_dependency=dependencies[1],
            run=ValidationRunInput(
                id=run_id,
                method="metadata_l1",
                parameters={
                    **search.validation_parameters(),
                    "model_version": MODEL_VERSION,
                    "feature_schema_version": FEATURE_SCHEMA_VERSION,
                },
                measurements={"score": scored.score},
                limitations=list(scored.limitations),
                actual_cost={},
                job_id=lease.job.id,
                attempt_no=lease.attempt_no,
            ),
            evidence=[
                EvidenceInput(uuid5(run_id, "metadata_l1"), "metadata_l1", evidence)
            ],
            connection=connection,
        )
        candidates[index] = {
            **l0_candidate,
            "l0_revision": l0_revision,
            "revision": revision,
            "score": evidence["score"],
            "features": evidence["features"],
            "contributions": evidence["contributions"],
            "limitations": evidence["limitations"],
        }
    return {
        **result,
        "candidates": candidates,
        "model_version": MODEL_VERSION,
        "l1_feature_schema_version": FEATURE_SCHEMA_VERSION,
    }


def prepare_l1_job(engine: Engine, job: Job) -> JobPublication:
    if job.job_type != JOB_TYPE:
        raise InvalidJobError("unknown_job_type")
    search = compute_structural_job(engine, job)
    scores = compute_l1(engine, search)

    def publish(connection: Connection, lease: JobLease) -> JsonObject:
        return publish_l1(engine, connection, search, scores, lease=lease)

    return publish


def handle_l1(engine: Engine, lease: JobLease) -> JsonObject:
    """Compute and complete an L1 job with its L0 history in one transaction."""
    publication = prepare_l1_job(engine, lease.job)
    return JobRepository(engine).complete_publication(lease, publication)
