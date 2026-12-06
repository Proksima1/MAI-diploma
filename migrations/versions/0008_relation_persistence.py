"""Add append-only relation hypotheses, validation runs, and evidence."""

from alembic import op
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Double,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    Text,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB

revision = "0008_relation_persistence"
down_revision = "0007_domain_registry"
branch_labels = None
depends_on = None

_IMMUTABLE_TABLES = (
    "hypothesis_revisions",
    "hypothesis_dependencies",
    "validation_runs",
    "evidence",
)


def upgrade() -> None:
    op.create_table(
        "hypotheses",
        Column("id", Uuid, primary_key=True),
        Column("relation_type", Text, nullable=False),
        Column("left_catalog_id", Text, nullable=False),
        Column("left_table_uuid", Uuid, nullable=False),
        Column("left_field_id", Integer, nullable=False),
        Column("right_catalog_id", Text, nullable=False),
        Column("right_table_uuid", Uuid, nullable=False),
        Column("right_field_id", Integer, nullable=False),
        Column(
            "created_at",
            DateTime(timezone=True),
            nullable=False,
            server_default=func.clock_timestamp(),
        ),
        ForeignKeyConstraint(
            ["left_catalog_id", "left_table_uuid"],
            ["assets.catalog_id", "assets.table_uuid"],
        ),
        ForeignKeyConstraint(
            ["right_catalog_id", "right_table_uuid"],
            ["assets.catalog_id", "assets.table_uuid"],
        ),
        UniqueConstraint(
            "relation_type",
            "left_catalog_id",
            "left_table_uuid",
            "left_field_id",
            "right_catalog_id",
            "right_table_uuid",
            "right_field_id",
            name="uq_hypotheses_relation",
        ),
        CheckConstraint(
            "relation_type IN ('join_candidate', 'inclusion_dependency', 'foreign_key_candidate')",
            name="ck_hypotheses_relation_type",
        ),
        CheckConstraint(
            "left_field_id > 0 AND right_field_id > 0",
            name="ck_hypotheses_positive_field_ids",
        ),
        CheckConstraint(
            """(left_catalog_id COLLATE "C", left_table_uuid, left_field_id)
               <> (right_catalog_id COLLATE "C", right_table_uuid, right_field_id)""",
            name="ck_hypotheses_distinct_endpoints",
        ),
        CheckConstraint(
            """relation_type <> 'join_candidate' OR
               (left_catalog_id COLLATE "C", left_table_uuid, left_field_id)
               < (right_catalog_id COLLATE "C", right_table_uuid, right_field_id)""",
            name="ck_hypotheses_join_order",
        ),
    )

    op.create_table(
        "hypothesis_revisions",
        Column("hypothesis_id", Uuid, ForeignKey("hypotheses.id"), primary_key=True),
        Column("revision", BigInteger, primary_key=True),
        Column("operation_id", Uuid, nullable=False),
        Column(
            "domain_config_revision",
            BigInteger,
            ForeignKey("domain_config_revisions.revision"),
            nullable=False,
        ),
        Column("verification_state", Text, nullable=False),
        Column("freshness", Text, nullable=False),
        Column("review_state", Text, nullable=False),
        Column("scope", Text, nullable=False),
        Column("verification_level", Integer, nullable=False),
        Column("score", Double),
        Column("model_version", Text),
        Column("feature_schema_version", Text),
        Column(
            "created_at",
            DateTime(timezone=True),
            nullable=False,
            server_default=func.clock_timestamp(),
        ),
        UniqueConstraint(
            "hypothesis_id", "operation_id", name="uq_hypothesis_revisions_operation"
        ),
        CheckConstraint("revision > 0", name="ck_hypothesis_revisions_revision"),
        CheckConstraint(
            "verification_state IN ('proposed', 'validating', 'supported', 'refuted', 'inconclusive')",
            name="ck_hypothesis_revisions_verification_state",
        ),
        CheckConstraint(
            "freshness IN ('fresh', 'stale', 'orphaned')",
            name="ck_hypothesis_revisions_freshness",
        ),
        CheckConstraint(
            "review_state IN ('unreviewed', 'approved', 'rejected')",
            name="ck_hypothesis_revisions_review_state",
        ),
        CheckConstraint(
            "scope IN ('metadata', 'sample', 'full')",
            name="ck_hypothesis_revisions_scope",
        ),
        CheckConstraint(
            "verification_level BETWEEN 0 AND 4",
            name="ck_hypothesis_revisions_verification_level",
        ),
        CheckConstraint(
            "score IS NULL OR (score BETWEEN 0 AND 1 AND model_version IS NOT NULL"
            " AND feature_schema_version IS NOT NULL)",
            name="ck_hypothesis_revisions_score",
        ),
    )

    op.create_table(
        "hypothesis_dependencies",
        Column("hypothesis_id", Uuid, primary_key=True),
        Column("revision", BigInteger, primary_key=True),
        Column("side", Text, primary_key=True),
        Column("table_identity", JSONB, nullable=False),
        Column("table_version", JSONB, nullable=False),
        Column("field_id", Integer, nullable=False),
        Column("profile_field_id", Integer),
        Column("domain_config_revision", BigInteger, nullable=False),
        Column("domain_id", Text),
        ForeignKeyConstraint(
            ["hypothesis_id", "revision"],
            ["hypothesis_revisions.hypothesis_id", "hypothesis_revisions.revision"],
        ),
        ForeignKeyConstraint(
            ["table_identity", "table_version", "profile_field_id"],
            [
                "column_profiles.table_identity",
                "column_profiles.table_version",
                "column_profiles.field_id",
            ],
        ),
        ForeignKeyConstraint(
            ["domain_config_revision", "domain_id"],
            ["domains.revision", "domains.domain_id"],
        ),
        CheckConstraint(
            "side IN ('left', 'right')", name="ck_hypothesis_dependencies_side"
        ),
        CheckConstraint("field_id > 0", name="ck_hypothesis_dependencies_field_id"),
        CheckConstraint(
            "profile_field_id = field_id",
            name="ck_hypothesis_dependencies_profile_field_id",
        ),
    )
    op.create_index(
        "ix_hypothesis_dependencies_endpoint",
        "hypothesis_dependencies",
        ["table_identity", "field_id"],
    )

    op.create_table(
        "validation_runs",
        Column("id", Uuid, primary_key=True),
        Column("hypothesis_id", Uuid, nullable=False),
        Column("revision", BigInteger, nullable=False),
        Column("method", Text, nullable=False),
        Column("parameters", JSONB, nullable=False),
        Column("measurements", JSONB, nullable=False),
        Column("limitations", JSONB, nullable=False),
        Column("query_id", Text),
        Column("actual_cost", JSONB, nullable=False),
        Column(
            "created_at",
            DateTime(timezone=True),
            nullable=False,
            server_default=func.clock_timestamp(),
        ),
        Column("job_id", Uuid),
        Column("attempt_no", Integer),
        ForeignKeyConstraint(
            ["hypothesis_id", "revision"],
            ["hypothesis_revisions.hypothesis_id", "hypothesis_revisions.revision"],
        ),
        UniqueConstraint(
            "hypothesis_id", "revision", name="uq_validation_runs_revision"
        ),
        ForeignKeyConstraint(
            ["job_id", "attempt_no"],
            ["job_attempts.job_id", "job_attempts.attempt_no"],
            match="FULL",
        ),
    )

    op.create_table(
        "evidence",
        Column("id", Uuid, primary_key=True),
        Column("run_id", Uuid, ForeignKey("validation_runs.id"), nullable=False),
        Column("kind", Text, nullable=False),
        Column("payload", JSONB, nullable=False),
        Column(
            "created_at",
            DateTime(timezone=True),
            nullable=False,
            server_default=func.clock_timestamp(),
        ),
    )
    op.create_index("ix_evidence_run_id", "evidence", ["run_id"])

    op.execute(
        """
        CREATE FUNCTION reject_relation_history_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION '% on %.% is forbidden', TG_OP, TG_TABLE_SCHEMA, TG_TABLE_NAME
                USING ERRCODE = 'check_violation';
        END;
        $$
        """
    )
    for table_name in _IMMUTABLE_TABLES:
        op.execute(
            f"""
            CREATE TRIGGER reject_relation_history_mutation
            BEFORE UPDATE OR DELETE OR TRUNCATE ON {table_name}
            FOR EACH STATEMENT EXECUTE FUNCTION reject_relation_history_mutation()
            """
        )


def downgrade() -> None:
    for table_name in reversed(_IMMUTABLE_TABLES):
        op.drop_table(table_name)
    op.drop_table("hypotheses")
    op.execute("DROP FUNCTION reject_relation_history_mutation()")
