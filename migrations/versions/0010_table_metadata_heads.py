"""Track explicitly confirmed current Iceberg metadata pins."""

from alembic import op
from sqlalchemy import Column, ForeignKeyConstraint, String, Uuid
from sqlalchemy.dialects.postgresql import JSONB

revision = "0010_table_metadata_heads"
down_revision = "0009_table_metadata"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "table_metadata_heads",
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
    op.execute("""
        INSERT INTO table_metadata_heads (catalog_id, table_uuid, table_version)
        SELECT catalog_id, table_uuid, table_version
        FROM (
            SELECT catalog_id, table_uuid, table_version,
                   count(*) OVER (PARTITION BY catalog_id, table_uuid) AS version_count
            FROM table_metadata
        ) AS versions
        WHERE version_count = 1
    """)


def downgrade() -> None:
    op.drop_table("table_metadata_heads")
