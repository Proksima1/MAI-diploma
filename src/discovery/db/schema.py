"""SQLAlchemy Core tables for Discovery PostgreSQL storage."""

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Double,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    false,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

metadata = MetaData()

catalogs = Table(
    "catalogs",
    metadata,
    Column("catalog_id", String, primary_key=True),
    Column("name", String, nullable=False),
)

assets = Table(
    "assets",
    metadata,
    Column("catalog_id", String, ForeignKey("catalogs.catalog_id"), primary_key=True),
    Column("table_uuid", Uuid, primary_key=True),
    Column("fqn", String, nullable=False),
)

jobs = Table(
    "jobs",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("job_type", String, nullable=False),
    Column("idempotency_key", String, nullable=False, unique=True),
    Column("payload", JSONB, nullable=False),
    Column("target_version", JSONB(none_as_null=True)),
    Column("priority", Integer, nullable=False, server_default="0"),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.clock_timestamp(),
    ),
    Column("status", String, nullable=False, server_default="queued"),
    Column("attempt_count", Integer, nullable=False, server_default="0"),
    Column("available_at", DateTime(timezone=True)),
    Column("lease_owner", String),
    Column("lease_expires_at", DateTime(timezone=True)),
    CheckConstraint("job_type <> ''", name="ck_jobs_job_type"),
    CheckConstraint("idempotency_key <> ''", name="ck_jobs_idempotency_key"),
    CheckConstraint("jsonb_typeof(payload) = 'object'", name="ck_jobs_payload"),
    CheckConstraint(
        "status IN ('queued', 'running', 'succeeded', 'failed')", name="ck_jobs_status"
    ),
    CheckConstraint("attempt_count >= 0", name="ck_jobs_attempt_count"),
    CheckConstraint(
        "(status = 'running' AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)"
        " OR (status <> 'running' AND lease_owner IS NULL AND lease_expires_at IS NULL)",
        name="ck_jobs_lease",
    ),
)
Index(
    "ix_jobs_ready",
    jobs.c.priority.desc(),
    jobs.c.created_at,
    jobs.c.id,
    postgresql_where=jobs.c.status == "queued",
)
Index(
    "ix_jobs_expired_lease",
    jobs.c.lease_expires_at,
    jobs.c.id,
    postgresql_where=jobs.c.status == "running",
)

job_attempts = Table(
    "job_attempts",
    metadata,
    Column("job_id", Uuid, ForeignKey("jobs.id"), primary_key=True),
    Column("attempt_no", Integer, primary_key=True),
    Column("owner", String, nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("finished_at", DateTime(timezone=True)),
    Column("heartbeat_at", DateTime(timezone=True)),
    Column("status", String, nullable=False),
    Column("result", JSONB(none_as_null=True)),
    Column("error", Text),
    CheckConstraint("attempt_no > 0", name="ck_job_attempts_attempt_no"),
    CheckConstraint(
        "status IN ('running', 'succeeded', 'failed', 'expired')",
        name="ck_job_attempts_status",
    ),
)


BUDGET_DIMENSIONS = (
    "physical_input_bytes",
    "cpu_ms",
    "wall_ms",
    "query_count",
    "concurrency",
    "metadata_bytes",
    "metadata_requests",
)


def _budget_vector_check(column: str, table: str) -> CheckConstraint:
    dimensions = ", ".join(f"'{dimension}'" for dimension in BUDGET_DIMENSIONS)
    values = " AND ".join(
        f"jsonb_typeof({column}->'{dimension}') = 'number'"
        f" AND ({column}->>'{dimension}') ~ '^[0-9]+$'"
        for dimension in BUDGET_DIMENSIONS
    )
    return CheckConstraint(
        f"jsonb_typeof({column}) = 'object'"
        f" AND {column} ?& ARRAY[{dimensions}]"
        f" AND {column} - ARRAY[{dimensions}] = '{{}}'::jsonb AND {values}",
        name=f"ck_{table}_{column}",
    )


budget_policies = Table(
    "budget_policies",
    metadata,
    Column("id", String, primary_key=True),
    Column("warehouse", String, nullable=False),
    Column("domain", String),
    Column("limits", JSONB, nullable=False),
    UniqueConstraint(
        "warehouse",
        "domain",
        name="uq_budget_policies_scope",
        postgresql_nulls_not_distinct=True,
    ),
    CheckConstraint(
        "id <> '' AND warehouse <> '' AND domain <> ''", name="ck_budget_policies_scope"
    ),
    _budget_vector_check("limits", "budget_policies"),
)

budget_windows = Table(
    "budget_windows",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("policy_id", String, ForeignKey("budget_policies.id"), nullable=False),
    Column("window_start", DateTime(timezone=True), nullable=False),
    Column("window_end", DateTime(timezone=True), nullable=False),
    Column("reserved", JSONB, nullable=False),
    Column("used", JSONB, nullable=False),
    UniqueConstraint("policy_id", "window_start", name="uq_budget_windows_interval"),
    CheckConstraint(
        "window_start = date_trunc('hour', window_start, 'UTC')"
        " AND window_end = window_start + interval '1 hour'",
        name="ck_budget_windows_interval",
    ),
    _budget_vector_check("reserved", "budget_windows"),
    _budget_vector_check("used", "budget_windows"),
)

budget_reservations = Table(
    "budget_reservations",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("action_key", String, nullable=False, unique=True),
    Column("source", String, nullable=False),
    Column(
        "warehouse_window_id", Uuid, ForeignKey("budget_windows.id"), nullable=False
    ),
    Column("domain_window_id", Uuid, ForeignKey("budget_windows.id"), nullable=False),
    Column("estimate", JSONB, nullable=False),
    Column("status", String, nullable=False, server_default="reserved"),
    CheckConstraint("action_key <> ''", name="ck_budget_reservations_action_key"),
    CheckConstraint(
        "source IN ('trino', 'direct')", name="ck_budget_reservations_source"
    ),
    CheckConstraint(
        "status IN ('reserved', 'finalized')", name="ck_budget_reservations_status"
    ),
    CheckConstraint(
        "warehouse_window_id <> domain_window_id AND (estimate->>'concurrency')::numeric > 0",
        name="ck_budget_reservations_estimate_scope",
    ),
    _budget_vector_check("estimate", "budget_reservations"),
)
Index(
    "ix_budget_reservations_warehouse_window", budget_reservations.c.warehouse_window_id
)
Index("ix_budget_reservations_domain_window", budget_reservations.c.domain_window_id)


budget_ledger = Table(
    "budget_ledger",
    metadata,
    Column(
        "reservation_id", Uuid, ForeignKey("budget_reservations.id"), primary_key=True
    ),
    Column("job_id", Uuid, nullable=False),
    Column("attempt_no", Integer, nullable=False),
    Column("operation", String, nullable=False),
    Column("query_id", String, unique=True),
    Column("state", String, nullable=False, server_default="pending"),
    Column("revision", Integer, nullable=False, server_default="0"),
    Column("actual", JSONB(none_as_null=True)),
    Column("lower_bound", JSONB(none_as_null=True)),
    Column("overshoot", JSONB, nullable=False),
    Column("outcome", String),
    Column("terminal", Boolean, nullable=False, server_default=false()),
    Column("incomplete_reason", Text),
    Column("observation", JSONB(none_as_null=True)),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=func.clock_timestamp(),
    ),
    ForeignKeyConstraint(
        ["job_id", "attempt_no"], ["job_attempts.job_id", "job_attempts.attempt_no"]
    ),
    CheckConstraint(
        "operation IN ('SELECT', 'GET', 'HEAD')", name="ck_budget_ledger_operation"
    ),
    CheckConstraint(
        "query_id IS NULL OR (operation = 'SELECT' AND query_id <> '')",
        name="ck_budget_ledger_query",
    ),
    CheckConstraint(
        "state IN ('pending', 'unknown', 'finalized')", name="ck_budget_ledger_state"
    ),
    CheckConstraint("revision >= 0", name="ck_budget_ledger_revision"),
    _budget_vector_check("overshoot", "budget_ledger"),
)


file_metrics = Table(
    "file_metrics",
    metadata,
    Column("table_identity", JSONB, primary_key=True),
    Column("table_version", JSONB, primary_key=True),
    Column("file_path", Text, primary_key=True),
    Column("manifest_path", Text, nullable=False),
    Column("partition_spec_id", Integer, nullable=False),
    Column("record_count", BigInteger, nullable=False),
    Column("file_size_in_bytes", BigInteger, nullable=False),
    Column("content", String, nullable=False),
    Column("column_sizes", JSONB, nullable=False),
    Column("value_counts", JSONB, nullable=False),
    Column("null_value_counts", JSONB, nullable=False),
    Column("nan_value_counts", JSONB, nullable=False),
    Column("lower_bounds", JSONB, nullable=False),
    Column("upper_bounds", JSONB, nullable=False),
    CheckConstraint(
        "content IN ('data', 'position', 'equality')", name="ck_file_metrics_content"
    ),
    CheckConstraint(
        "record_count >= 0 AND file_size_in_bytes >= 0", name="ck_file_metrics_size"
    ),
)

column_profiles = Table(
    "column_profiles",
    metadata,
    Column("table_identity", JSONB, primary_key=True),
    Column("table_version", JSONB, primary_key=True),
    Column("field_id", Integer, primary_key=True),
    Column("column_identity", JSONB, nullable=False),
    Column("metrics", JSONB, nullable=False),
    CheckConstraint("field_id > 0", name="ck_column_profiles_field_id"),
)

domain_config_revisions = Table(
    "domain_config_revisions",
    metadata,
    Column("revision", BigInteger, primary_key=True, autoincrement=False),
    CheckConstraint("revision >= 0", name="ck_domain_config_revisions_revision"),
)

domain_config_current = Table(
    "domain_config_current",
    metadata,
    Column("singleton", Boolean, primary_key=True),
    Column(
        "revision",
        BigInteger,
        ForeignKey("domain_config_revisions.revision"),
        nullable=False,
    ),
    CheckConstraint("singleton", name="ck_domain_config_current_singleton"),
)

domains = Table(
    "domains",
    metadata,
    Column(
        "revision",
        BigInteger,
        ForeignKey("domain_config_revisions.revision"),
        primary_key=True,
    ),
    Column("domain_id", Text, primary_key=True),
    Column("position", Integer, nullable=False),
)

namespace_domain_mappings = Table(
    "namespace_domain_mappings",
    metadata,
    Column("revision", BigInteger, primary_key=True),
    Column("catalog_id", String, ForeignKey("catalogs.catalog_id"), primary_key=True),
    Column("namespace", ARRAY(Text), primary_key=True),
    Column("domain_id", Text, nullable=False),
    Column("position", Integer, nullable=False),
    ForeignKeyConstraint(
        ["revision", "domain_id"],
        ["domains.revision", "domains.domain_id"],
    ),
)

domain_discovery_scope = Table(
    "domain_discovery_scope",
    metadata,
    Column(
        "revision",
        BigInteger,
        ForeignKey("domain_config_revisions.revision"),
        primary_key=True,
    ),
    Column("catalog_id", String, ForeignKey("catalogs.catalog_id"), primary_key=True),
    Column("namespace", ARRAY(Text), primary_key=True),
    Column("position", Integer, nullable=False),
)


hypotheses = Table(
    "hypotheses",
    metadata,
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

hypothesis_revisions = Table(
    "hypothesis_revisions",
    metadata,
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
        "scope IN ('metadata', 'sample', 'full')", name="ck_hypothesis_revisions_scope"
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

hypothesis_dependencies = Table(
    "hypothesis_dependencies",
    metadata,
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
Index(
    "ix_hypothesis_dependencies_endpoint",
    hypothesis_dependencies.c.table_identity,
    hypothesis_dependencies.c.field_id,
)

validation_runs = Table(
    "validation_runs",
    metadata,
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
    UniqueConstraint("hypothesis_id", "revision", name="uq_validation_runs_revision"),
    ForeignKeyConstraint(
        ["job_id", "attempt_no"],
        ["job_attempts.job_id", "job_attempts.attempt_no"],
        match="FULL",
    ),
)

evidence = Table(
    "evidence",
    metadata,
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
Index("ix_evidence_run_id", evidence.c.run_id)


table_metadata = Table(
    "table_metadata",
    metadata,
    Column("catalog_id", String, primary_key=True),
    Column("table_uuid", Uuid, primary_key=True),
    Column("table_version", JSONB, primary_key=True),
    Column("namespace", ARRAY(Text), nullable=False),
    Column("table_name", Text, nullable=False),
    Column("description", Text),
    Column("fields", JSONB, nullable=False),
    ForeignKeyConstraint(
        ["catalog_id", "table_uuid"], ["assets.catalog_id", "assets.table_uuid"]
    ),
)


table_metadata_heads = Table(
    "table_metadata_heads",
    metadata,
    Column("catalog_id", String, primary_key=True),
    Column("table_uuid", Uuid, primary_key=True),
    Column("table_version", JSONB, nullable=False),
    ForeignKeyConstraint(
        ["catalog_id", "table_uuid", "table_version"],
        [
            "table_metadata.catalog_id",
            "table_metadata.table_uuid",
            "table_metadata.table_version",
        ],
    ),
)

l0_operations = Table(
    "l0_operations",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("inputs", JSONB, nullable=False),
    Column("result", JSONB(none_as_null=True)),
)
