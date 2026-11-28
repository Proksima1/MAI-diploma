"""Create the initial Discovery catalog and asset registry."""

import sqlalchemy as sa
from alembic import op

revision = "0001_registry"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "catalogs",
        sa.Column("catalog_id", sa.String(), primary_key=True),
        sa.Column("name", sa.String(), nullable=False),
    )
    op.create_table(
        "assets",
        sa.Column(
            "catalog_id",
            sa.String(),
            sa.ForeignKey("catalogs.catalog_id"),
            primary_key=True,
        ),
        sa.Column("table_uuid", sa.Uuid(), primary_key=True),
        sa.Column("fqn", sa.String(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("assets")
    op.drop_table("catalogs")
