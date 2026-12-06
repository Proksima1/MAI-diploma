"""Persistence operations for the Discovery catalog and asset registry."""

from contextlib import nullcontext
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine

from discovery.contracts import CatalogId, TableIdentity
from discovery.db.schema import assets, catalogs


@dataclass(frozen=True)
class Asset:
    identity: TableIdentity
    fqn: str


class AssetRepository:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def register_catalog(
        self, catalog_id: CatalogId, name: str, *, connection: Connection | None = None
    ) -> None:
        statement = (
            insert(catalogs)
            .values(catalog_id=catalog_id, name=name)
            .on_conflict_do_nothing(index_elements=[catalogs.c.catalog_id])
        )
        with (
            self._engine.begin() if connection is None else nullcontext(connection)
        ) as conn:
            conn.execute(statement)

    def register_asset(
        self, identity: TableIdentity, fqn: str, *, connection: Connection | None = None
    ) -> None:
        statement = (
            insert(assets)
            .values(
                catalog_id=identity.catalog_id, table_uuid=identity.table_uuid, fqn=fqn
            )
            .on_conflict_do_nothing(
                index_elements=[assets.c.catalog_id, assets.c.table_uuid]
            )
        )
        with (
            self._engine.begin() if connection is None else nullcontext(connection)
        ) as conn:
            conn.execute(statement)

    def get_asset(self, identity: TableIdentity) -> Asset | None:
        statement = select(assets.c.fqn).where(
            assets.c.catalog_id == identity.catalog_id,
            assets.c.table_uuid == identity.table_uuid,
        )
        with self._engine.connect() as connection:
            fqn = connection.execute(statement).scalar_one_or_none()
        if fqn is None:
            return None
        return Asset(identity=identity, fqn=fqn)
