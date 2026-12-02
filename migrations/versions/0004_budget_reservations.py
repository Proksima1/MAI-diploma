"""Add hourly budget policies, windows, and reservations."""

from alembic import op
from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB

revision = "0004_budget_reservations"
down_revision = "0003_worker_leases"
branch_labels = None
depends_on = None

metadata = MetaData()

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


def upgrade() -> None:
    metadata.create_all(op.get_bind(), checkfirst=False)


def downgrade() -> None:
    metadata.drop_all(op.get_bind(), checkfirst=False)
