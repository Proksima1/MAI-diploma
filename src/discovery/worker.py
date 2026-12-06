"""Dispatch Discovery jobs and maintain their PostgreSQL leases."""

import os
import signal
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import timedelta
from math import isfinite
from threading import Thread
from time import monotonic, sleep
from typing import Annotated
from uuid import uuid4

import structlog
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError
from sqlalchemy.engine import Engine

from discovery import l0, l1
from discovery.contracts import TableIdentity, TableVersion
from discovery.db.jobs import (
    InvalidJobError,
    Job,
    JobLease,
    JobPublication,
    JobRepository,
    JsonObject,
    LeaseLostError,
)
from discovery.iceberg import (
    IcebergCatalogUnavailable,
    IcebergMetadataAdapter,
    IcebergObjectNotFound,
    UnsupportedIcebergCapability,
)

_CATALOG_ID = "lakehouse"
_MAX_ATTEMPTS = 3
_SIGNAL_CHECK_INTERVAL = 0.1
_logger = structlog.get_logger(__name__)


class _ReadTablePayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    catalog_id: str
    identifier: Annotated[
        list[Annotated[str, StringConstraints(pattern=r"\S")]], Field(min_length=2)
    ]


@dataclass(frozen=True)
class WorkerSettings:
    poll_interval: float = 1.0
    lease_duration: float = 30.0
    heartbeat_interval: float = 10.0
    shutdown_grace_period: float = 15.0

    def __post_init__(self) -> None:
        for name in (
            "poll_interval",
            "lease_duration",
            "heartbeat_interval",
            "shutdown_grace_period",
        ):
            interval = getattr(self, name)
            if not isfinite(interval) or interval <= 0:
                raise ValueError(f"{name} must be finite and positive")
        if self.heartbeat_interval >= self.lease_duration:
            raise ValueError("heartbeat_interval must be less than lease_duration")
        try:
            duration = timedelta(seconds=self.lease_duration)
        except OverflowError as error:
            raise ValueError("lease_duration is too large") from error
        if not duration:
            raise ValueError("lease_duration must be at least one microsecond")


def connect_iceberg() -> IcebergMetadataAdapter:
    """Open the configured Lakekeeper catalog with the S3 reader identity."""
    uri = os.getenv("LAKEKEEPER_URL", "http://localhost:8181").rstrip("/")
    if not uri.endswith("/catalog"):
        uri += "/catalog"
    return IcebergMetadataAdapter.connect_rest(
        _CATALOG_ID,
        uri=uri,
        warehouse=os.getenv("LAKEKEEPER_WAREHOUSE", "discovery"),
        s3_endpoint=os.getenv("S3_ENDPOINT", "http://localhost:8333"),
        s3_region=os.getenv("S3_REGION", "us-east-1"),
        s3_access_key=os.environ["S3_READER_ACCESS_KEY"],
        s3_secret_key=os.environ["S3_READER_SECRET_KEY"],
    )


def dispatch_job(
    job: Job,
    connect: Callable[[], IcebergMetadataAdapter],
    *,
    catalog_id: str = _CATALOG_ID,
) -> JsonObject:
    """Read the current main version of one Iceberg table."""
    if job.job_type != "read_table_version":
        raise InvalidJobError("unknown_job_type")
    try:
        payload = _ReadTablePayload.model_validate(job.payload)
    except ValidationError:
        raise InvalidJobError("invalid_payload") from None
    if payload.catalog_id != catalog_id or job.target_version is not None:
        raise InvalidJobError("invalid_payload")

    table = connect().load_table(tuple(payload.identifier))
    identity = TableIdentity.model_validate(
        {"catalog_id": catalog_id, "table_uuid": table.get("table_uuid")}
    )
    version = TableVersion.model_validate(
        {
            "metadata_location": table.get("metadata_location"),
            "schema_id": table.get("schema_id"),
            "partition_spec_id": table.get("partition_spec_id"),
            "ref": "main",
            "snapshot_id": table.get("current_snapshot_id"),
        }
    )
    return {
        "table_identity": identity.model_dump(mode="json"),
        "table_version": version.model_dump(mode="json"),
    }


type _PreparedJob = JsonObject | JobPublication


def _compute_in_background(
    engine: Engine, job: Job, connect: Callable[[], IcebergMetadataAdapter]
) -> tuple[Thread, Future[_PreparedJob]]:
    result: Future[_PreparedJob] = Future()

    def compute() -> None:
        try:
            if job.job_type == l0.JOB_TYPE:
                prepared: _PreparedJob = l0.prepare_l0_job(engine, job)
            elif job.job_type == l1.JOB_TYPE:
                prepared = l1.prepare_l1_job(engine, job)
            else:
                prepared = dispatch_job(job, connect)
            result.set_result(prepared)
        except BaseException as error:  # noqa: BLE001 - forward to the waiting thread
            result.set_exception(error)

    # Computation can outlive shutdown. Only the worker loop publishes and
    # updates the queue, so abandoning this thread cannot leave late writes.
    thread = Thread(target=compute, daemon=True)
    thread.start()
    return thread, result


def _finish(
    repository: JobRepository, lease: JobLease, result: Future[_PreparedJob]
) -> None:
    log = _logger.bind(
        job_id=str(lease.job.id), owner=lease.owner, attempt_no=lease.attempt_no
    )
    try:
        value = result.result()
        if callable(value):
            repository.complete_publication(lease, value)
        else:
            repository.complete(lease, result=value)
    except LeaseLostError:
        raise
    except IcebergCatalogUnavailable:
        error = "iceberg_catalog_unavailable"
        job = repository.retry(
            lease,
            error=error,
            delay=timedelta(seconds=2 ** (lease.attempt_no - 1)),
            max_attempts=_MAX_ATTEMPTS,
        )
        log.warning("worker.attempt.failed", error_code=error, job_status=job.status)
        return
    except InvalidJobError as error:
        error_code = str(error)
    except IcebergObjectNotFound:
        error_code = "iceberg_object_not_found"
    except UnsupportedIcebergCapability:
        error_code = "unsupported_iceberg_capability"
    except Exception:  # noqa: BLE001 - persist a safe terminal failure
        error_code = "job_execution_failed"
    else:
        log.info("worker.attempt.succeeded")
        return

    repository.complete(lease, error=error_code)
    log.warning("worker.attempt.failed", error_code=error_code, job_status="failed")


def _run_attempt(
    repository: JobRepository,
    lease: JobLease,
    settings: WorkerSettings,
    shutdown_deadline: Callable[[], float | None],
    connect: Callable[[], IcebergMetadataAdapter],
) -> None:
    thread, result = _compute_in_background(repository.engine, lease.job, connect)
    next_heartbeat = monotonic() + settings.heartbeat_interval
    lease_lost = False
    while True:
        deadline = shutdown_deadline()
        now = monotonic()
        if deadline is not None and now >= deadline:
            return

        try:
            if result.done():
                if not lease_lost:
                    _finish(repository, lease, result)
                return
            if not lease_lost and now >= next_heartbeat:
                lease = repository.heartbeat(
                    lease, lease_duration=timedelta(seconds=settings.lease_duration)
                )
                next_heartbeat = now + settings.heartbeat_interval
        except LeaseLostError:
            _logger.warning(
                "worker.lease.lost",
                job_id=str(lease.job.id),
                owner=lease.owner,
                attempt_no=lease.attempt_no,
            )
            if result.done():
                return
            lease_lost = True

        wait = _SIGNAL_CHECK_INTERVAL
        if not lease_lost:
            wait = min(wait, max(0.0, next_heartbeat - monotonic()))
        if deadline is not None:
            wait = min(wait, max(0.0, deadline - monotonic()))
        thread.join(wait)


def run_worker(
    repository: JobRepository,
    settings: WorkerSettings,
    *,
    connect: Callable[[], IcebergMetadataAdapter] = connect_iceberg,
) -> None:
    """Run one attempt at a time until SIGINT or SIGTERM."""
    owner = str(uuid4())
    deadline: float | None = None

    def stop(_signum: int, _frame: object) -> None:
        nonlocal deadline
        if deadline is None:
            deadline = monotonic() + settings.shutdown_grace_period

    def shutdown_deadline() -> float | None:
        return deadline

    def process_queue() -> None:
        lease_duration = timedelta(seconds=settings.lease_duration)
        while deadline is None:
            lease = repository.claim(
                owner=owner, lease_duration=lease_duration, max_attempts=_MAX_ATTEMPTS
            )
            if lease is not None:
                if deadline is not None and monotonic() >= deadline:
                    return
                _run_attempt(repository, lease, settings, shutdown_deadline, connect)
                continue

            next_poll = monotonic() + settings.poll_interval
            while deadline is None and (remaining := next_poll - monotonic()) > 0:
                sleep(min(remaining, _SIGNAL_CHECK_INTERVAL))

    # The main thread owns signals and the shutdown deadline even if a queue
    # database call is waiting on a connection or a PostgreSQL row lock.
    finished: Future[None] = Future()

    def run_queue() -> None:
        try:
            process_queue()
        except BaseException as error:  # noqa: BLE001 - forward to the waiting thread
            finished.set_exception(error)
        else:
            finished.set_result(None)

    previous = {
        signum: signal.signal(signum, stop)
        for signum in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        thread = Thread(target=run_queue, daemon=True)
        thread.start()
        while not finished.done():
            remaining = None if deadline is None else deadline - monotonic()
            if remaining is not None and remaining <= 0:
                return
            wait = _SIGNAL_CHECK_INTERVAL
            if remaining is not None:
                wait = min(wait, remaining)
            thread.join(wait)
        finished.result()
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
