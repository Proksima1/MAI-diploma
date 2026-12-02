"""Transactional publication of metadata profiles for an Iceberg table pin."""

from collections.abc import Sequence

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine

from discovery.contracts import TableIdentity, TableVersion
from discovery.db.jobs import JobLease, JobRepository, JsonValue
from discovery.db.schema import column_profiles, file_metrics


class ProfileRepository:
    def __init__(self, engine: Engine) -> None:
        self._job_repository = JobRepository(engine)

    def publish(
        self,
        lease: JobLease,
        *,
        table_identity: TableIdentity,
        table_version: TableVersion,
        result: dict[str, JsonValue],
        files: Sequence[dict[str, JsonValue]] = (),
        columns: Sequence[dict[str, JsonValue]] = (),
    ) -> None:
        pin = {
            "table_identity": table_identity.model_dump(mode="json"),
            "table_version": table_version.model_dump(mode="json"),
        }

        def publish_rows(connection: Connection) -> None:
            # Consistent key order prevents concurrent jobs for a pin from
            # acquiring the same set of unique keys in different orders.
            for table, rows, key in (
                (file_metrics, files, "file_path"),
                (column_profiles, columns, "field_id"),
            ):
                if len(rows) > 0:
                    connection.execute(
                        insert(table).on_conflict_do_nothing(),
                        [
                            dict(row, **pin)
                            for row in sorted(rows, key=lambda row: str(row[key]))
                        ],
                    )

        self._job_repository.complete(lease, result=result, publish=publish_rows)
