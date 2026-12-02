"""Add revisioned domain mappings and discovery scope."""

from alembic import op
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    String,
    Text,
    column,
    table,
)
from sqlalchemy.dialects.postgresql import ARRAY

revision = "0007_domain_registry"
down_revision = "0006_metadata_profiles"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "domain_config_revisions",
        Column("revision", BigInteger, primary_key=True, autoincrement=False),
        CheckConstraint("revision >= 0", name="ck_domain_config_revisions_revision"),
    )
    op.create_table(
        "domain_config_current",
        Column("singleton", Boolean, primary_key=True),
        Column(
            "revision",
            BigInteger,
            ForeignKey("domain_config_revisions.revision"),
            nullable=False,
        ),
        CheckConstraint("singleton", name="ck_domain_config_current_singleton"),
    )
    op.create_table(
        "domains",
        Column(
            "revision",
            BigInteger,
            ForeignKey("domain_config_revisions.revision"),
            primary_key=True,
        ),
        Column("domain_id", Text, primary_key=True),
        Column("position", Integer, nullable=False),
    )
    op.create_table(
        "namespace_domain_mappings",
        Column("revision", BigInteger, primary_key=True),
        Column(
            "catalog_id", String, ForeignKey("catalogs.catalog_id"), primary_key=True
        ),
        Column("namespace", ARRAY(Text), primary_key=True),
        Column("domain_id", Text, nullable=False),
        Column("position", Integer, nullable=False),
        ForeignKeyConstraint(
            ["revision", "domain_id"],
            ["domains.revision", "domains.domain_id"],
        ),
    )
    op.create_table(
        "domain_discovery_scope",
        Column(
            "revision",
            BigInteger,
            ForeignKey("domain_config_revisions.revision"),
            primary_key=True,
        ),
        Column(
            "catalog_id", String, ForeignKey("catalogs.catalog_id"), primary_key=True
        ),
        Column("namespace", ARRAY(Text), primary_key=True),
        Column("position", Integer, nullable=False),
    )
    op.bulk_insert(
        table("domain_config_revisions", column("revision", BigInteger)),
        [{"revision": 0}],
    )
    op.bulk_insert(
        table(
            "domain_config_current",
            column("singleton", Boolean),
            column("revision", BigInteger),
        ),
        [{"singleton": True, "revision": 0}],
    )


def downgrade() -> None:
    op.drop_table("domain_discovery_scope")
    op.drop_table("namespace_domain_mappings")
    op.drop_table("domains")
    op.drop_table("domain_config_current")
    op.drop_table("domain_config_revisions")
