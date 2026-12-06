"""Store append-only Iceberg metadata by asset and full table version."""

from alembic import op
from sqlalchemy import Column, ForeignKeyConstraint, String, Text, Uuid
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

revision = "0009_table_metadata"
down_revision = "0008_relation_persistence"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "table_metadata",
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
    op.create_table(
        "l0_operations",
        Column("id", Uuid, primary_key=True),
        Column("inputs", JSONB, nullable=False),
        Column("result", JSONB(none_as_null=True)),
    )
    op.execute("""
        CREATE FUNCTION reject_table_metadata_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'table_metadata is append-only' USING ERRCODE = '55000';
        END;
        $$;
    """)
    op.execute("""
        CREATE TRIGGER table_metadata_append_only
        BEFORE UPDATE OR DELETE ON table_metadata
        FOR EACH ROW EXECUTE FUNCTION reject_table_metadata_mutation()
    """)


def downgrade() -> None:
    op.drop_table("l0_operations")
    op.drop_table("table_metadata")
    op.execute("DROP FUNCTION reject_table_metadata_mutation()")
