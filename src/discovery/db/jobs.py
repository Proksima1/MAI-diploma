"""Transactional operations for the Discovery PostgreSQL job queue."""

from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, cast
from uuid import UUID, uuid4

from sqlalchemy import DateTime, Interval, and_, func, literal, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine, RowMapping
from sqlalchemy.sql import Update

from discovery.db.schema import job_attempts, jobs

type JsonValue = (
    None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
)
type JsonObject = dict[str, JsonValue]
type JobStatus = Literal["queued", "running", "succeeded", "failed"]


class InvalidJobError(ValueError):
    """The job type or inputs do not identify a supported operation."""


class IdempotencyConflictError(ValueError):
    """The key already identifies a job with different inputs."""


class LeaseLostError(RuntimeError):
    """The attempt no longer holds a valid lease."""


@dataclass(frozen=True)
class Job:
    id: UUID
    job_type: str
    idempotency_key: str
    payload: dict[str, JsonValue]
    target_version: JsonValue
    priority: int
    created_at: datetime
    status: JobStatus
    attempt_count: int
    lease_owner: str | None
    lease_expires_at: datetime | None
    available_at: datetime | None = None


@dataclass(frozen=True)
class JobLease:
    job: Job
    owner: str
    attempt_no: int
    expires_at: datetime


type JobPublication = Callable[[Connection, JobLease], JsonObject]


class JobRepository:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine.execution_options(isolation_level="READ COMMITTED")

    @property
    def engine(self) -> Engine:
        return self._engine

    def enqueue(
        self,
        *,
        job_type: str,
        idempotency_key: str,
        payload: dict[str, JsonValue],
        target_version: JsonValue = None,
        priority: int = 0,
        connection: Connection | None = None,
    ) -> Job:
        """Insert a job or return the existing job within a Read Committed transaction."""
        if job_type == "" or idempotency_key == "":
            raise ValueError("job_type and idempotency_key must be nonempty")
        if not isinstance(payload, dict):
            raise TypeError("payload must be a JSON object")

        statement = (
            insert(jobs)
            .values(
                id=uuid4(),
                job_type=job_type,
                idempotency_key=idempotency_key,
                payload=payload,
                target_version=target_version,
                priority=priority,
            )
            .on_conflict_do_nothing(index_elements=[jobs.c.idempotency_key])
            .returning(jobs)
        )
        transaction = (
            self._engine.begin() if connection is None else nullcontext(connection)
        )
        with transaction as active_connection:
            row = active_connection.execute(statement).mappings().one_or_none()
            if row is None:
                # A concurrent insert can win the conflict before its row is visible
                # to the INSERT snapshot. The SELECT takes a fresh snapshot.
                matching_job = select(jobs).where(
                    jobs.c.idempotency_key == idempotency_key,
                    jobs.c.job_type == job_type,
                    jobs.c.payload == payload,
                    jobs.c.target_version.is_not_distinct_from(
                        literal(target_version, type_=jobs.c.target_version.type)
                    ),
                    jobs.c.priority == priority,
                )
                row = active_connection.execute(matching_job).mappings().one_or_none()
                if row is None:
                    raise IdempotencyConflictError(
                        f"Different job inputs for idempotency key {idempotency_key!r}"
                    )
        return self._to_job(row)

    def get(self, job_id: UUID, *, connection: Connection | None = None) -> Job | None:
        return self._find(connection, id=job_id)

    def get_by_key(
        self, key: str, *, connection: Connection | None = None
    ) -> Job | None:
        return self._find(connection, idempotency_key=key)

    def _find(self, connection: Connection | None, **identity: object) -> Job | None:
        with (
            self._engine.connect() if connection is None else nullcontext(connection)
        ) as active_connection:
            row = (
                active_connection.execute(select(jobs).filter_by(**identity))
                .mappings()
                .one_or_none()
            )
            return self._to_job(row) if row is not None else None

    def claim(
        self, *, owner: str, lease_duration: timedelta, max_attempts: int | None = None
    ) -> JobLease | None:
        """Claim a queued or expired job and record a new attempt."""
        if lease_duration <= timedelta():
            raise ValueError("lease_duration must be positive")
        if max_attempts is not None and max_attempts < 1:
            raise ValueError("max_attempts must be positive")

        database_time = func.statement_timestamp(type_=DateTime(timezone=True))
        candidate = (
            select(jobs.c.id, jobs.c.status, jobs.c.attempt_count)
            .where(
                or_(
                    and_(
                        jobs.c.status == "queued",
                        or_(
                            jobs.c.available_at.is_(None),
                            jobs.c.available_at <= database_time,
                        ),
                    ),
                    and_(
                        jobs.c.status == "running",
                        jobs.c.lease_expires_at <= database_time,
                    ),
                )
            )
            .order_by(jobs.c.priority.desc(), jobs.c.created_at, jobs.c.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        with self._engine.begin() as connection:
            while True:
                current_job = connection.execute(candidate).one_or_none()
                if current_job is None:
                    return None

                started_at, expires_at = connection.execute(
                    select(
                        database_time,
                        database_time + literal(lease_duration, Interval()),
                    )
                ).one()
                if current_job.status == "running":
                    connection.execute(
                        update(job_attempts)
                        .where(
                            job_attempts.c.job_id == current_job.id,
                            job_attempts.c.attempt_no == current_job.attempt_count,
                            job_attempts.c.status == "running",
                        )
                        .values(status="expired", finished_at=started_at)
                    )

                if (
                    max_attempts is not None
                    and current_job.attempt_count >= max_attempts
                ):
                    connection.execute(
                        update(jobs)
                        .where(jobs.c.id == current_job.id)
                        .values(
                            status="failed",
                            lease_owner=None,
                            lease_expires_at=None,
                            available_at=None,
                        )
                    )
                    continue

                attempt_no = current_job.attempt_count + 1
                row = (
                    connection.execute(
                        update(jobs)
                        .where(jobs.c.id == current_job.id)
                        .values(
                            status="running",
                            attempt_count=attempt_no,
                            available_at=None,
                            lease_owner=owner,
                            lease_expires_at=expires_at,
                        )
                        .returning(jobs)
                    )
                    .mappings()
                    .one()
                )
                connection.execute(
                    insert(job_attempts).values(
                        job_id=current_job.id,
                        attempt_no=attempt_no,
                        owner=owner,
                        started_at=started_at,
                        status="running",
                    )
                )
                break
        return JobLease(
            job=self._to_job(row),
            owner=owner,
            attempt_no=attempt_no,
            expires_at=expires_at,
        )

    def complete(
        self,
        lease: JobLease,
        *,
        result: JsonValue = None,
        error: str | None = None,
        publish: Callable[[Connection], None] | None = None,
    ) -> Job:
        """Finish the current attempt, optionally publishing data in the same transaction."""
        if publish is not None and error is not None:
            raise ValueError("Publication requires a successful result")
        return self._finish_attempt(
            lease,
            status="succeeded" if error is None else "failed",
            result=result,
            error=error,
            publish=publish,
        )

    def complete_publication(
        self, lease: JobLease, publication: JobPublication
    ) -> JsonObject:
        """Publish and persist the returned report under the current lease."""
        result: JsonObject = {}

        def publish(connection: Connection) -> None:
            result.update(publication(connection, lease))

        self.complete(lease, result=result, publish=publish)
        return result

    def heartbeat(self, lease: JobLease, *, lease_duration: timedelta) -> JobLease:
        """Extend the current attempt using PostgreSQL time."""
        if lease_duration <= timedelta():
            raise ValueError("lease_duration must be positive")
        with self._engine.begin() as connection:
            now = self._lock_lease(connection, lease)
            expires_at = now + lease_duration
            row = (
                connection.execute(
                    update(jobs)
                    .where(jobs.c.id == lease.job.id)
                    .values(lease_expires_at=expires_at)
                    .returning(jobs)
                )
                .mappings()
                .one()
            )
            connection.execute(self._update_attempt(lease).values(heartbeat_at=now))
        return JobLease(
            job=self._to_job(row),
            owner=lease.owner,
            attempt_no=lease.attempt_no,
            expires_at=expires_at,
        )

    def retry(
        self, lease: JobLease, *, error: str, delay: timedelta, max_attempts: int
    ) -> Job:
        """Fail the current attempt and optionally schedule a fresh attempt."""
        if delay < timedelta():
            raise ValueError("delay must be nonnegative")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if lease.attempt_no >= max_attempts:
            return self._finish_attempt(lease, status="failed", error=error)
        return self._finish_attempt(lease, status="queued", error=error, delay=delay)

    def _finish_attempt(
        self,
        lease: JobLease,
        *,
        status: Literal["queued", "succeeded", "failed"],
        result: JsonValue = None,
        error: str | None = None,
        delay: timedelta = timedelta(),
        publish: Callable[[Connection], None] | None = None,
    ) -> Job:
        with self._engine.begin() as connection:
            now = self._lock_lease(connection, lease)
            if publish is not None:
                publish(connection)
                now = self._lock_lease(connection, lease)
            row = (
                connection.execute(
                    update(jobs)
                    .where(jobs.c.id == lease.job.id)
                    .values(
                        status=status,
                        lease_owner=None,
                        lease_expires_at=None,
                        available_at=now + delay if status == "queued" else None,
                    )
                    .returning(jobs)
                )
                .mappings()
                .one()
            )
            connection.execute(
                self._update_attempt(lease).values(
                    status="succeeded" if status == "succeeded" else "failed",
                    finished_at=now,
                    result=result if status == "succeeded" else None,
                    error=error,
                )
            )
        return self._to_job(row)

    @staticmethod
    def _lock_lease(connection: Connection, lease: JobLease) -> datetime:
        current = connection.execute(
            select(jobs.c.lease_expires_at)
            .where(
                jobs.c.id == lease.job.id,
                jobs.c.status == "running",
                jobs.c.lease_owner == lease.owner,
                jobs.c.attempt_count == lease.attempt_no,
            )
            .with_for_update()
        ).scalar_one_or_none()
        # The locking statement may wait. Read the database clock after it returns.
        now = cast(datetime, connection.scalar(select(func.statement_timestamp())))
        if current is None or current <= now:
            raise LeaseLostError(
                f"Lease lost for job {lease.job.id}, attempt {lease.attempt_no}"
            )
        return now

    @staticmethod
    def _update_attempt(lease: JobLease) -> Update:
        return update(job_attempts).where(
            job_attempts.c.job_id == lease.job.id,
            job_attempts.c.attempt_no == lease.attempt_no,
        )

    @staticmethod
    def _to_job(row: RowMapping) -> Job:
        return Job(**row)
