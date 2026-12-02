"""Add attempt-bound execution ledger for budgeted I/O."""

from alembic import op
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    Uuid,
    false,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB

revision = "0005_budget_ledger"
down_revision = "0004_budget_reservations"
branch_labels = None
depends_on = None

metadata = MetaData()
Table("budget_reservations", metadata, Column("id", Uuid, primary_key=True))
Table(
    "job_attempts",
    metadata,
    Column("job_id", Uuid, primary_key=True),
    Column("attempt_no", Integer, primary_key=True),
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


def upgrade() -> None:
    budget_ledger.create(op.get_bind())


def downgrade() -> None:
    # Preserve the data and reconcile both windows before downgrading an active ledger.
    budget_ledger.drop(op.get_bind())
