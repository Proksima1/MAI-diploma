"""Persist Iceberg file metrics and column profiles for pinned versions."""

from alembic import op
from sqlalchemy import BigInteger, CheckConstraint, Column, Integer, String, Text
from sqlalchemy.dialects.postgresql import JSONB

revision = "0006_metadata_profiles"
down_revision = "0005_budget_ledger"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "file_metrics",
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
            "content IN ('data', 'position', 'equality')",
            name="ck_file_metrics_content",
        ),
        CheckConstraint(
            "record_count >= 0 AND file_size_in_bytes >= 0", name="ck_file_metrics_size"
        ),
    )
    op.create_table(
        "column_profiles",
        Column("table_identity", JSONB, primary_key=True),
        Column("table_version", JSONB, primary_key=True),
        Column("field_id", Integer, primary_key=True),
        Column("column_identity", JSONB, nullable=False),
        Column("metrics", JSONB, nullable=False),
        CheckConstraint("field_id > 0", name="ck_column_profiles_field_id"),
    )


def downgrade() -> None:
    op.drop_table("column_profiles")
    op.drop_table("file_metrics")
