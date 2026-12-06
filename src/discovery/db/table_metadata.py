"""Immutable table metadata registration in the Discovery database."""

from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import asdict

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine, RowMapping
from sqlalchemy.sql import Select

from discovery.contracts import TableIdentity, TableVersion
from discovery.db.repository import AssetRepository
from discovery.db.schema import table_metadata, table_metadata_heads
from discovery.domain_registry import NamespaceKey
from discovery.structural_metadata import StructuralField, TableMetadata, TablePin


class TableMetadataConflictError(ValueError):
    """An existing table pin was registered with different metadata."""


class TableMetadataRepository:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine
        self._assets = AssetRepository(engine)

    def register(
        self,
        pin: TablePin,
        *,
        namespace: Sequence[str],
        table_name: str,
        description: str | None,
        fields: Sequence[StructuralField],
        confirm_current: bool = False,
    ) -> None:
        identity = pin.identity
        namespace_key = NamespaceKey(
            catalog_id=identity.catalog_id, namespace=tuple(namespace)
        )
        if not table_name.strip() or "\x00" in table_name:
            raise ValueError("table name must contain non-whitespace text without NUL")
        if len({field.field_id for field in fields}) != len(fields):
            raise ValueError("field IDs must be unique within a table")
        record = TableMetadata(
            pin,
            namespace_key.namespace,
            table_name,
            description if description and description.strip() else None,
            tuple(fields),
        )
        key = self._key(pin)
        statement = (
            insert(table_metadata)
            .values(
                **key,
                namespace=list(record.namespace),
                table_name=record.table_name,
                description=record.description,
                fields=[asdict(field) for field in record.fields],
            )
            .on_conflict_do_nothing()
            .returning(table_metadata.c.catalog_id)
        )
        with self._engine.begin() as connection:
            self._assets.register_catalog(
                identity.catalog_id, identity.catalog_id, connection=connection
            )
            self._assets.register_asset(
                identity,
                ".".join((*record.namespace, table_name)),
                connection=connection,
            )
            is_new = connection.scalar(statement) is not None
            if not is_new:
                existing = self._read(connection, pin)
                if record != existing:
                    raise TableMetadataConflictError(
                        "conflicting metadata for table pin"
                    )

            if is_new or confirm_current:
                head = insert(table_metadata_heads).values(**key)
                connection.execute(
                    head.on_conflict_do_update(
                        index_elements=[
                            table_metadata_heads.c.catalog_id,
                            table_metadata_heads.c.table_uuid,
                        ],
                        set_={"table_version": head.excluded.table_version},
                    )
                )

    def get(
        self, pin: TablePin, *, connection: Connection | None = None
    ) -> TableMetadata | None:
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            return self._read(active_connection, pin)

    @classmethod
    def list_current(cls, connection: Connection) -> list[TableMetadata]:
        rows = connection.execute(cls._current_metadata()).mappings()
        return [cls._current_row(row) for row in rows]

    @classmethod
    def get_current(
        cls, connection: Connection, identity: TableIdentity
    ) -> TableMetadata | None:
        statement = cls._current_metadata().where(
            table_metadata.c.catalog_id == identity.catalog_id,
            table_metadata.c.table_uuid == identity.table_uuid,
        )
        row = connection.execute(statement).mappings().one_or_none()
        return cls._current_row(row) if row is not None else None

    @staticmethod
    def _current_metadata() -> Select:
        return select(table_metadata).join_from(table_metadata, table_metadata_heads)

    @classmethod
    def _current_row(cls, row: RowMapping) -> TableMetadata:
        return cls._to_metadata(
            TablePin(
                TableIdentity(
                    catalog_id=row["catalog_id"], table_uuid=row["table_uuid"]
                ),
                TableVersion.model_validate(row["table_version"]),
            ),
            row,
        )

    @classmethod
    def _read(cls, connection: Connection, pin: TablePin) -> TableMetadata | None:
        row: RowMapping | None = (
            connection.execute(select(table_metadata).filter_by(**cls._key(pin)))
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        return cls._to_metadata(pin, row)

    @staticmethod
    def _to_metadata(pin: TablePin, row: RowMapping) -> TableMetadata:
        return TableMetadata(
            pin,
            tuple(row["namespace"]),
            row["table_name"],
            row["description"],
            tuple(StructuralField(**field) for field in row["fields"]),
        )

    @staticmethod
    def _key(pin: TablePin) -> dict[str, object]:
        return {
            "catalog_id": pin.identity.catalog_id,
            "table_uuid": pin.identity.table_uuid,
            "table_version": pin.version.model_dump(mode="json"),
        }
