"""SQLAlchemy Core tables for the Discovery registry."""

from sqlalchemy import Column, ForeignKey, MetaData, String, Table, Uuid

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
