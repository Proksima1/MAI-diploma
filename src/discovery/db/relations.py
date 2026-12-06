"""Transactional storage for relation hypotheses and their immutable history."""

from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import asdict, dataclass
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine, RowMapping

from discovery.contracts import (
    Freshness,
    RelationType,
    ReviewState,
    Scope,
    TableIdentity,
    TableVersion,
    VerificationState,
)
from discovery.db.jobs import JsonValue
from discovery.db.schema import (
    evidence as evidence_table,
)
from discovery.db.schema import (
    hypotheses,
    hypothesis_dependencies,
    hypothesis_revisions,
    validation_runs,
)


class RelationRevisionConflictError(Exception):
    """The expected revision is no longer current."""


class RelationOperationConflictError(Exception):
    """An operation ID was already used with different data."""


class RelationNotFoundError(LookupError):
    """The requested relation hypothesis does not exist."""


@dataclass(frozen=True)
class RelationEndpoint:
    table_identity: TableIdentity
    field_id: int

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or self.field_id <= 0:
            raise ValueError("field_id must be a positive integer")


@dataclass(frozen=True, kw_only=True)
class RevisionInput:
    domain_config_revision: int
    verification_state: VerificationState
    freshness: Freshness
    review_state: ReviewState
    scope: Scope
    verification_level: int
    score: float | None = None
    model_version: str | None = None
    feature_schema_version: str | None = None


@dataclass(frozen=True)
class DependencyInput:
    table_version: TableVersion
    domain_id: str | None = None
    profile_field_id: int | None = None


@dataclass(frozen=True, kw_only=True)
class ValidationRunInput:
    id: UUID
    method: str
    parameters: dict[str, JsonValue]
    measurements: dict[str, JsonValue]
    limitations: list[JsonValue]
    actual_cost: dict[str, JsonValue]
    query_id: str | None = None
    job_id: UUID | None = None
    attempt_no: int | None = None


@dataclass(frozen=True)
class EvidenceInput:
    id: UUID
    kind: str
    payload: dict[str, JsonValue]


@dataclass(frozen=True, kw_only=True)
class ValidationRun(ValidationRunInput):
    created_at: datetime


@dataclass(frozen=True, kw_only=True)
class Evidence(EvidenceInput):
    run_id: UUID
    revision: int
    created_at: datetime


@dataclass(frozen=True, kw_only=True)
class HypothesisRevision(RevisionInput):
    hypothesis_id: UUID
    revision: int
    operation_id: UUID
    left_dependency: DependencyInput
    right_dependency: DependencyInput
    run: ValidationRun | None
    created_at: datetime


@dataclass(frozen=True)
class Hypothesis:
    id: UUID
    relation_type: RelationType
    left: RelationEndpoint
    right: RelationEndpoint
    created_at: datetime
    current: HypothesisRevision | None

    @property
    def current_revision(self) -> int:
        return self.current.revision if self.current is not None else 0


def _endpoint_key(endpoint: RelationEndpoint) -> tuple[bytes, UUID, int]:
    return (
        endpoint.table_identity.catalog_id.encode("utf-8"),
        endpoint.table_identity.table_uuid,
        endpoint.field_id,
    )


def _endpoint(row: RowMapping, side: str) -> RelationEndpoint:
    return RelationEndpoint(
        TableIdentity(
            catalog_id=row[f"{side}_catalog_id"],
            table_uuid=row[f"{side}_table_uuid"],
        ),
        row[f"{side}_field_id"],
    )


def _dependency(row: RowMapping) -> DependencyInput:
    return DependencyInput(
        table_version=TableVersion.model_validate(row["table_version"]),
        domain_id=row["domain_id"],
        profile_field_id=row["profile_field_id"],
    )


def _dependency_row(
    hypothesis: RowMapping,
    revision_row: Mapping[str, object],
    *,
    side: str,
    dependency: DependencyInput,
) -> dict[str, object]:
    endpoint = _endpoint(hypothesis, side)
    return {
        "hypothesis_id": hypothesis["id"],
        "revision": revision_row["revision"],
        "side": side,
        "table_identity": endpoint.table_identity.model_dump(mode="json"),
        "table_version": dependency.table_version.model_dump(mode="json"),
        "field_id": endpoint.field_id,
        "domain_config_revision": revision_row["domain_config_revision"],
        "domain_id": dependency.domain_id,
        "profile_field_id": dependency.profile_field_id,
    }


class RelationRepository:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def ensure_hypothesis(
        self,
        relation_type: RelationType,
        left: RelationEndpoint,
        right: RelationEndpoint,
        *,
        connection: Connection | None = None,
    ) -> UUID:
        left_key, right_key = _endpoint_key(left), _endpoint_key(right)
        if left_key == right_key:
            raise ValueError("a relation requires two distinct endpoints")
        if relation_type == RelationType.JOIN_CANDIDATE and right_key < left_key:
            left, right = right, left

        key = {
            "relation_type": relation_type,
            "left_catalog_id": left.table_identity.catalog_id,
            "left_table_uuid": left.table_identity.table_uuid,
            "left_field_id": left.field_id,
            "right_catalog_id": right.table_identity.catalog_id,
            "right_table_uuid": right.table_identity.table_uuid,
            "right_field_id": right.field_id,
        }
        candidate_id = uuid4()
        statement = (
            insert(hypotheses)
            .values(id=candidate_id, **key)
            .on_conflict_do_nothing(constraint="uq_hypotheses_relation")
            .returning(hypotheses.c.id)
        )
        with (
            self._engine.begin()
            if connection is None
            else nullcontext(connection) as conn
        ):
            inserted = conn.execute(statement).scalar_one_or_none()
            if inserted is not None:
                return inserted
            # A fresh READ COMMITTED statement sees the winner of a concurrent insert.
            found: UUID = conn.execute(
                select(hypotheses.c.id).filter_by(**key)
            ).scalar_one()
            return found

    def append_revision(
        self,
        hypothesis_id: UUID,
        *,
        expected_revision: int | None,
        operation_id: UUID,
        revision_input: RevisionInput,
        left_dependency: DependencyInput,
        right_dependency: DependencyInput,
        run: ValidationRunInput | None = None,
        evidence: Sequence[EvidenceInput] = (),
        connection: Connection | None = None,
    ) -> int:
        """Append in endpoint order, using the locked current revision if unspecified."""
        if len(evidence) > 0 and run is None:
            raise ValueError("evidence requires a validation run")
        if len({item.id for item in evidence}) != len(evidence):
            raise ValueError("evidence IDs must be unique within a run")

        with (
            self._engine.begin()
            if connection is None
            else nullcontext(connection) as conn
        ):
            hypothesis = (
                conn.execute(
                    select(hypotheses)
                    .where(hypotheses.c.id == hypothesis_id)
                    .with_for_update()
                )
                .mappings()
                .one_or_none()
            )
            if hypothesis is None:
                raise RelationNotFoundError(
                    f"hypothesis {hypothesis_id} does not exist"
                )

            prior = conn.execute(
                select(hypothesis_revisions.c.revision).filter_by(
                    hypothesis_id=hypothesis_id, operation_id=operation_id
                )
            ).scalar_one_or_none()
            if prior is None:
                current = self._current_revision(conn, hypothesis_id)
                if expected_revision is not None and expected_revision != current:
                    raise RelationRevisionConflictError(
                        f"hypothesis {hypothesis_id} has revision {current}, expected {expected_revision}"
                    )

                revision = current + 1
            else:
                revision = prior
            revision_row = dict(
                asdict(revision_input),
                hypothesis_id=hypothesis_id,
                revision=revision,
                operation_id=operation_id,
            )
            dependency_rows = [
                _dependency_row(
                    hypothesis, revision_row, side=side, dependency=dependency
                )
                for side, dependency in (
                    ("left", left_dependency),
                    ("right", right_dependency),
                )
            ]
            run_row = (
                dict(asdict(run), hypothesis_id=hypothesis_id, revision=revision)
                if run is not None
                else None
            )
            evidence_rows = (
                [dict(asdict(item), run_id=run.id) for item in evidence]
                if run is not None
                else []
            )

            if prior is not None:
                self._check_retry(
                    conn, revision_row, dependency_rows, run_row, evidence_rows
                )
            else:
                conn.execute(insert(hypothesis_revisions).values(revision_row))
                conn.execute(insert(hypothesis_dependencies), dependency_rows)
                if run_row is not None:
                    conn.execute(insert(validation_runs).values(run_row))
                if len(evidence_rows) > 0:
                    conn.execute(insert(evidence_table), evidence_rows)
            return revision

    @staticmethod
    def _current_revision(connection: Connection, hypothesis_id: UUID) -> int:
        latest = connection.execute(
            select(hypothesis_revisions.c.revision)
            .filter_by(hypothesis_id=hypothesis_id)
            .order_by(hypothesis_revisions.c.revision.desc())
            .limit(1)
        ).scalar_one_or_none()
        return int(latest) if latest is not None else 0

    @staticmethod
    def _check_retry(
        connection: Connection,
        revision_row: Mapping[str, object],
        dependency_rows: Sequence[Mapping[str, object]],
        run_row: Mapping[str, object] | None,
        evidence_rows: Sequence[Mapping[str, object]],
    ) -> None:
        identity = {
            "hypothesis_id": revision_row["hypothesis_id"],
            "revision": revision_row["revision"],
        }
        for table, expected, key in (
            (hypothesis_revisions, [revision_row], "revision"),
            (hypothesis_dependencies, dependency_rows, "side"),
            (validation_runs, [run_row] if run_row is not None else [], "id"),
            (evidence_table, evidence_rows, "id"),
        ):
            if table is evidence_table:
                run_ids = select(validation_runs.c.id).filter_by(**identity)
                query = select(table).where(table.c.run_id.in_(run_ids))
            else:
                query = select(table).filter_by(**identity)

            stored = {row[key]: row for row in connection.execute(query).mappings()}
            if len(stored) != len(expected):
                raise RelationOperationConflictError(
                    f"operation {revision_row['operation_id']} has different data in {table.name}"
                )
            for row in expected:
                actual = stored.get(row[key])
                if actual is None or any(
                    not _same_value(value, actual[column])
                    for column, value in row.items()
                ):
                    raise RelationOperationConflictError(
                        f"operation {revision_row['operation_id']} has different data in {table.name}"
                    )

    def get_hypothesis(
        self, hypothesis_id: UUID, *, connection: Connection | None = None
    ) -> Hypothesis | None:
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            row = (
                active_connection.execute(
                    select(hypotheses).filter_by(id=hypothesis_id)
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None

            latest = (
                active_connection.execute(
                    select(hypothesis_revisions)
                    .filter_by(hypothesis_id=hypothesis_id)
                    .order_by(hypothesis_revisions.c.revision.desc())
                    .limit(1)
                )
                .mappings()
                .one_or_none()
            )
            current = (
                self._read_revisions(active_connection, hypothesis_id, [latest])[0]
                if latest is not None
                else None
            )
            return Hypothesis(
                id=row["id"],
                relation_type=RelationType(row["relation_type"]),
                left=_endpoint(row, "left"),
                right=_endpoint(row, "right"),
                created_at=row["created_at"],
                current=current,
            )

    def list_revisions(
        self, hypothesis_id: UUID, *, connection: Connection | None = None
    ) -> list[HypothesisRevision]:
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            rows = (
                active_connection.execute(
                    select(hypothesis_revisions)
                    .filter_by(hypothesis_id=hypothesis_id)
                    .order_by(hypothesis_revisions.c.revision)
                )
                .mappings()
                .all()
            )
            return self._read_revisions(active_connection, hypothesis_id, rows)

    @staticmethod
    def _read_revisions(
        connection: Connection, hypothesis_id: UUID, rows: Sequence[RowMapping]
    ) -> list[HypothesisRevision]:
        if len(rows) == 0:
            return []
        start, end = rows[0]["revision"], rows[-1]["revision"]
        dependencies = {
            (row["revision"], row["side"]): _dependency(row)
            for row in connection.execute(
                select(hypothesis_dependencies)
                .filter_by(hypothesis_id=hypothesis_id)
                .where(hypothesis_dependencies.c.revision.between(start, end))
            ).mappings()
        }
        runs = {}
        for row in connection.execute(
            select(validation_runs)
            .filter_by(hypothesis_id=hypothesis_id)
            .where(validation_runs.c.revision.between(start, end))
        ).mappings():
            values = dict(row)
            values.pop("hypothesis_id")
            revision = values.pop("revision")
            runs[revision] = ValidationRun(**values)

        return [
            HypothesisRevision(
                hypothesis_id=row["hypothesis_id"],
                revision=row["revision"],
                operation_id=row["operation_id"],
                domain_config_revision=row["domain_config_revision"],
                verification_state=VerificationState(row["verification_state"]),
                freshness=Freshness(row["freshness"]),
                review_state=ReviewState(row["review_state"]),
                scope=Scope(row["scope"]),
                verification_level=row["verification_level"],
                score=row["score"],
                model_version=row["model_version"],
                feature_schema_version=row["feature_schema_version"],
                created_at=row["created_at"],
                left_dependency=dependencies[row["revision"], "left"],
                right_dependency=dependencies[row["revision"], "right"],
                run=runs.get(row["revision"]),
            )
            for row in rows
        ]

    def list_evidence(
        self, hypothesis_id: UUID, *, connection: Connection | None = None
    ) -> list[Evidence]:
        statement = (
            select(evidence_table, validation_runs.c.revision)
            .join_from(evidence_table, validation_runs)
            .where(validation_runs.c.hypothesis_id == hypothesis_id)
            .order_by(validation_runs.c.revision, evidence_table.c.id)
        )
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            return [
                Evidence(**dict(row))
                for row in active_connection.execute(statement).mappings()
            ]


def _same_value(expected: object, stored: object) -> bool:
    # JSONB distinguishes booleans from numbers, unlike Python's equality.
    if isinstance(expected, bool) or isinstance(stored, bool):
        return expected is stored
    if isinstance(expected, dict) and isinstance(stored, dict):
        return expected.keys() == stored.keys() and all(
            _same_value(value, stored[key]) for key, value in expected.items()
        )
    if isinstance(expected, list) and isinstance(stored, list):
        return len(expected) == len(stored) and all(
            _same_value(left, right) for left, right in zip(expected, stored)
        )
    return expected == stored
