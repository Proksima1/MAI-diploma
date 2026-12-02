"""Transactional admission, execution accounting, and views for hourly budgets."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import Numeric, and_, cast, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine, RowMapping
from sqlalchemy.exc import IntegrityError

from discovery.db.jobs import JobLease, LeaseLostError
from discovery.db.schema import (
    BUDGET_DIMENSIONS,
    budget_ledger,
    budget_policies,
    budget_reservations,
    budget_windows,
    job_attempts,
    jobs,
)

BudgetSource = Literal["trino", "direct"]
DeferredReason = Literal[
    "unknown_cost", "missing_policy", "insufficient_budget", "estimate_above_limit"
]
_HOUR = timedelta(hours=1)


class BudgetPolicyConflictError(ValueError):
    """The ID or its warehouse/domain scope is already assigned."""


class AlreadyStartedError(ValueError):
    """The reservation has already been claimed for an execution."""


BudgetOutcome = Literal["success", "failed", "cancelled", "timed_out", "not_started"]
BudgetOperation = Literal["SELECT", "GET", "HEAD"]


@dataclass(frozen=True)
class CostObservation:
    revision: int
    actual: dict[str, int | None]
    outcome: BudgetOutcome
    terminal: bool
    incomplete_reason: str | None = None
    lower_bound: dict[str, int] | None = None


@dataclass(frozen=True)
class ExecutionAccounting:
    repository: BudgetRepository
    reservation_id: UUID
    job_id: UUID
    attempt_no: int

    def begin(self, source: BudgetSource, operation: BudgetOperation) -> None:
        if not self.repository.begin_execution(
            self.reservation_id,
            source=source,
            job_id=self.job_id,
            attempt_no=self.attempt_no,
            operation=operation,
        ):
            raise AlreadyStartedError("Budget reservation already started")

    def record(self, observation: CostObservation) -> None:
        self.repository.record_cost(self.reservation_id, observation)


@dataclass(frozen=True)
class BudgetAdmission:
    status: Literal["reserved", "deferred"]
    estimate: dict[str, int | None]
    source: BudgetSource
    reason: DeferredReason | None = None
    reservation_id: UUID | None = None
    warehouse_window_id: UUID | None = None
    domain_window_id: UUID | None = None
    is_new: bool = False


@dataclass(frozen=True)
class BudgetSnapshot:
    id: str
    warehouse: str
    domain: str | None
    limits: dict[str, int]
    reserved: dict[str, int]
    used: dict[str, int]
    remaining: dict[str, int]
    active_slots: int
    window_start: datetime
    window_end: datetime


def _zero_vector() -> dict[str, int]:
    return dict.fromkeys(BUDGET_DIMENSIONS, 0)


def _validate_vector(vector: Mapping[str, int | None], *, allow_unknown: bool) -> None:
    if vector.keys() != set(BUDGET_DIMENSIONS):
        raise ValueError("Supply every budget dimension exactly once")
    for value in vector.values():
        if allow_unknown and value is None:
            continue
        if type(value) is not int or value < 0:
            raise ValueError("Budget dimensions must be non-negative integers")


def validate_budget_estimate(estimate: Mapping[str, int | None]) -> None:
    _validate_vector(estimate, allow_unknown=True)
    if estimate["concurrency"] == 0:
        raise ValueError("Admission requires positive concurrency")


def _held_cost(
    estimate: int, actual: int | None, lower_bound: int, terminal: bool
) -> int:
    if terminal and actual is not None:
        return 0
    return max(estimate - lower_bound, 0)


def _database_clock(connection: Connection) -> datetime:
    return connection.execute(select(func.clock_timestamp())).scalar_one()


class BudgetRepository:
    def __init__(
        self,
        engine: Engine,
        *,
        clock: Callable[[Connection], datetime] = _database_clock,
    ) -> None:
        self._engine = engine
        self._clock = clock

    def put_policy(
        self,
        policy_id: str,
        warehouse: str,
        domain: str | None,
        limits: dict[str, int],
    ) -> None:
        if policy_id == "" or warehouse == "" or domain == "":
            raise ValueError("Budget policy IDs and scope names must be nonempty")
        _validate_vector(limits, allow_unknown=False)
        policy = insert(budget_policies).values(
            id=policy_id,
            warehouse=warehouse,
            domain=domain,
            limits=limits,
        )
        statement = policy.on_conflict_do_update(
            index_elements=[budget_policies.c.id],
            set_={"limits": policy.excluded.limits},
            where=and_(
                budget_policies.c.warehouse == policy.excluded.warehouse,
                budget_policies.c.domain.is_not_distinct_from(policy.excluded.domain),
            ),
        ).returning(budget_policies.c.id)
        try:
            with self._engine.begin() as connection:
                if connection.execute(statement).scalar_one_or_none() is None:
                    raise BudgetPolicyConflictError("Budget policy scope is immutable")
        except IntegrityError as error:
            if getattr(error.orig, "sqlstate", None) == "23505":
                raise BudgetPolicyConflictError(
                    "Budget scope already has a policy"
                ) from error
            raise

    def list_policies(self, *, limit: int, offset: int) -> list[BudgetSnapshot]:
        with (
            self._engine.connect().execution_options(
                isolation_level="REPEATABLE READ"
            ) as connection,
            connection.begin(),
        ):
            start = self._window_start(connection)
            policies = (
                connection.execute(
                    select(budget_policies)
                    .order_by(budget_policies.c.id)
                    .limit(limit)
                    .offset(offset)
                )
                .mappings()
                .all()
            )
            return [
                self._snapshot(
                    connection,
                    policy,
                    start,
                    self._get_window(connection, policy["id"], start),
                )
                for policy in policies
            ]

    def reserve(
        self,
        action_key: str,
        warehouse: str,
        domain: str,
        source: BudgetSource,
        estimate: dict[str, int | None],
    ) -> BudgetAdmission:
        if (
            action_key == ""
            or warehouse == ""
            or not isinstance(domain, str)
            or domain == ""
        ):
            raise ValueError(
                "Admission requires a nonempty action key, warehouse and domain"
            )
        if source not in ("trino", "direct"):
            raise ValueError("Unknown budget source")
        estimate = dict(estimate)
        validate_budget_estimate(estimate)

        with self._engine.begin() as connection:
            # Serialize the same action key even when competing requests name different policies.
            connection.execute(
                select(func.pg_advisory_xact_lock(func.hashtextextended(action_key, 0)))
            )
            replay = self._find_replay(
                connection, action_key, warehouse, domain, source, estimate
            )
            if replay is not None:
                return replay
            if any(value is None for value in estimate.values()):
                return BudgetAdmission(
                    "deferred", estimate, source, reason="unknown_cost"
                )

            policies = self._lock_policies(connection, warehouse, domain)
            if len(policies) != 2:
                return BudgetAdmission(
                    "deferred", estimate, source, reason="missing_policy"
                )
            start = self._window_start(connection)
            windows = [
                self._get_window(connection, policy["id"], start) for policy in policies
            ]
            for policy, window in zip(policies, windows, strict=True):
                snapshot = self._snapshot(connection, policy, start, window)
                if any(
                    cost > snapshot.remaining[key]
                    for key, cost in estimate.items()
                    if cost is not None
                ):
                    return BudgetAdmission(
                        "deferred", estimate, source, reason="insufficient_budget"
                    )

            window_ids = {
                policy["domain"]: self._hold_window(
                    connection, policy["id"], start, window, estimate
                )
                for policy, window in zip(policies, windows, strict=True)
            }
            reservation_id = uuid4()
            connection.execute(
                budget_reservations.insert().values(
                    id=reservation_id,
                    action_key=action_key,
                    source=source,
                    warehouse_window_id=window_ids[None],
                    domain_window_id=window_ids[domain],
                    estimate=estimate,
                )
            )
            return BudgetAdmission(
                "reserved",
                estimate,
                source,
                reservation_id=reservation_id,
                warehouse_window_id=window_ids[None],
                domain_window_id=window_ids[domain],
                is_new=True,
            )

    def require_active_lease(self, lease: JobLease) -> None:
        """Check the job owner before admission; execution checks the attempt again."""
        if (
            not isinstance(lease, JobLease)
            or type(lease.attempt_no) is not int
            or lease.attempt_no <= 0
            or not lease.owner
        ):
            raise ValueError("Expected a job lease with an owner and attempt number")
        with self._engine.connect() as connection:
            matching_job = connection.scalar(
                select(jobs.c.id).where(
                    jobs.c.id == lease.job.id,
                    jobs.c.status == "running",
                    jobs.c.lease_owner == lease.owner,
                    jobs.c.attempt_count == lease.attempt_no,
                    jobs.c.lease_expires_at > func.clock_timestamp(),
                )
            )
        if matching_job is None:
            raise LeaseLostError(
                f"Lease lost for job {lease.job.id}, attempt {lease.attempt_no}"
            )

    def execute(
        self,
        action_key: str,
        warehouse: str,
        domain: str,
        source: BudgetSource,
        estimate: dict[str, int | None],
        *,
        callback: Callable[[BudgetAdmission], object],
    ) -> BudgetAdmission:
        admission = self.reserve(action_key, warehouse, domain, source, estimate)
        if admission.is_new:
            callback(admission)
        return admission

    def begin_execution(
        self,
        reservation_id: UUID,
        *,
        source: BudgetSource,
        job_id: UUID,
        attempt_no: int,
        operation: BudgetOperation,
    ) -> bool:
        if (source, operation) not in (
            ("trino", "SELECT"),
            ("direct", "GET"),
            ("direct", "HEAD"),
        ):
            raise ValueError("Operation does not match the budget source")
        if type(attempt_no) is not int or attempt_no <= 0:
            raise ValueError("Expected a positive job attempt number")
        with self._engine.begin() as connection:
            reservation = self._get_reservation(connection, reservation_id, lock=True)
            if reservation["source"] != source:
                raise ValueError("Reservation has a different budget source")
            ledger = self._get_ledger(connection, reservation_id)
            if ledger is not None:
                if (ledger["job_id"], ledger["attempt_no"], ledger["operation"]) != (
                    job_id,
                    attempt_no,
                    operation,
                ):
                    raise ValueError(
                        "Reservation already belongs to a different execution"
                    )
                return False
            if reservation["status"] != "reserved":
                raise ValueError("Execution requires a reserved admission")

            job = (
                connection.execute(
                    select(jobs).where(jobs.c.id == job_id).with_for_update()
                )
                .mappings()
                .one_or_none()
            )
            attempt = (
                connection.execute(
                    select(job_attempts).where(
                        job_attempts.c.job_id == job_id,
                        job_attempts.c.attempt_no == attempt_no,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if (
                job is None
                or attempt is None
                or job["status"] != "running"
                or attempt["status"] != "running"
                or attempt_no != job["attempt_count"]
                or attempt["owner"] != job["lease_owner"]
                or job["lease_expires_at"] <= _database_clock(connection)
            ):
                raise ValueError("Execution requires a current running job attempt")
            connection.execute(
                budget_ledger.insert().values(
                    reservation_id=reservation_id,
                    job_id=job_id,
                    attempt_no=attempt_no,
                    operation=operation,
                    overshoot=_zero_vector(),
                )
            )
            return True

    def bind_query(self, reservation_id: UUID, query_id: str) -> None:
        if not isinstance(query_id, str) or not query_id:
            raise ValueError("Expected a nonempty Trino query ID")
        try:
            with self._engine.begin() as connection:
                ledger = self._get_ledger(connection, reservation_id, lock=True)
                if ledger is None or ledger["operation"] != "SELECT":
                    raise ValueError("Query binding requires a started Trino execution")
                if ledger["query_id"] == query_id:
                    return
                if ledger["query_id"] is not None:
                    raise ValueError("Execution already has a different query ID")
                connection.execute(
                    update(budget_ledger)
                    .where(budget_ledger.c.reservation_id == reservation_id)
                    .values(query_id=query_id, updated_at=func.clock_timestamp())
                )
        except IntegrityError as error:
            if getattr(error.orig, "sqlstate", None) == "23505":
                raise ValueError(
                    "Query ID already belongs to another execution"
                ) from error
            raise

    def record_cost(
        self, reservation_id: UUID, observation: CostObservation
    ) -> RowMapping:
        with self._engine.begin() as connection:
            return self._record_cost(connection, reservation_id, observation)

    def reconcile_query(
        self, query_id: str, observation: CostObservation
    ) -> RowMapping:
        with self._engine.begin() as connection:
            reservation_id = connection.execute(
                select(budget_ledger.c.reservation_id)
                .where(budget_ledger.c.query_id == query_id)
                .where(budget_ledger.c.query_id.is_not(None))
            ).scalar_one_or_none()
            if reservation_id is None:
                raise ValueError("Unknown budgeted query ID")
            return self._record_cost(connection, reservation_id, observation)

    def _record_cost(
        self, connection: Connection, reservation_id: UUID, observation: CostObservation
    ) -> RowMapping:
        reservation = self._get_reservation(connection, reservation_id)
        scope = connection.execute(
            select(budget_policies.c.warehouse, budget_policies.c.domain)
            .join(budget_windows, budget_windows.c.policy_id == budget_policies.c.id)
            .where(budget_windows.c.id == reservation["domain_window_id"])
        ).one()
        self._lock_policies(connection, scope.warehouse, scope.domain)
        reservation = self._get_reservation(connection, reservation_id, lock=True)
        ledger = self._get_ledger(connection, reservation_id, lock=True)
        if ledger is None:
            raise ValueError("Execution has not started")

        if type(observation.revision) is not int or observation.revision <= 0:
            raise ValueError("Cost revision must be a positive integer")
        if observation.revision < ledger["revision"]:
            return ledger
        payload = asdict(observation)
        if observation.revision == ledger["revision"]:
            if payload != ledger["observation"]:
                raise ValueError("Cost revision already has a different observation")
            return ledger
        _validate_vector(observation.actual, allow_unknown=True)
        proposed_bound = observation.lower_bound or {}
        if any(
            key not in BUDGET_DIMENSIONS or type(value) is not int or value < 0
            for key, value in proposed_bound.items()
        ):
            raise ValueError("Invalid execution cost lower bound")
        if (
            observation.outcome
            not in ("success", "failed", "cancelled", "timed_out", "not_started")
            or type(observation.terminal) is not bool
        ):
            raise ValueError("Invalid execution outcome")

        previous = ledger["actual"] or dict.fromkeys(BUDGET_DIMENSIONS)
        previous_bound = ledger["lower_bound"] or _zero_vector()
        actual = {
            key: value if value is not None else previous[key]
            for key, value in observation.actual.items()
        }
        terminal = ledger["terminal"] or observation.terminal
        if terminal:
            actual["concurrency"] = 0

        lower_bound = _zero_vector()
        for key, value in actual.items():
            lower_bound[key] = (
                value
                if value is not None
                else max(previous_bound[key], proposed_bound.get(key, 0))
            )
        lower_bound["concurrency"] = 0
        estimate = reservation["estimate"]
        used_delta = {
            key: lower_bound[key] - previous_bound[key] for key in BUDGET_DIMENSIONS
        }
        reserved_delta = {
            key: _held_cost(estimate[key], actual[key], lower_bound[key], terminal)
            - _held_cost(
                estimate[key], previous[key], previous_bound[key], ledger["terminal"]
            )
            for key in BUDGET_DIMENSIONS
        }
        reserved_delta["concurrency"] = (
            -estimate["concurrency"] if terminal and not ledger["terminal"] else 0
        )
        for window_id in (
            reservation["warehouse_window_id"],
            reservation["domain_window_id"],
        ):
            window = (
                connection.execute(
                    select(budget_windows).where(budget_windows.c.id == window_id)
                )
                .mappings()
                .one()
            )
            connection.execute(
                update(budget_windows)
                .where(budget_windows.c.id == window_id)
                .values(
                    used={
                        key: window["used"][key] + delta
                        for key, delta in used_delta.items()
                    },
                    reserved={
                        key: window["reserved"][key] + delta
                        for key, delta in reserved_delta.items()
                    },
                )
            )
        finalized = terminal and all(value is not None for value in actual.values())
        if finalized:
            connection.execute(
                update(budget_reservations)
                .where(budget_reservations.c.id == reservation_id)
                .values(status="finalized")
            )
        return (
            connection.execute(
                update(budget_ledger)
                .where(budget_ledger.c.reservation_id == reservation_id)
                .values(
                    state="finalized" if finalized else "unknown",
                    revision=observation.revision,
                    observation=payload,
                    actual=actual,
                    lower_bound=lower_bound,
                    overshoot={
                        key: max(value - estimate[key], 0)
                        for key, value in lower_bound.items()
                    },
                    terminal=terminal,
                    outcome=ledger["outcome"]
                    if ledger["terminal"] and not observation.terminal
                    else observation.outcome,
                    incomplete_reason=None
                    if finalized
                    else (observation.incomplete_reason or ledger["incomplete_reason"]),
                    updated_at=func.clock_timestamp(),
                )
                .returning(budget_ledger)
            )
            .mappings()
            .one()
        )

    @staticmethod
    def _get_reservation(
        connection: Connection, reservation_id: UUID, *, lock: bool = False
    ) -> RowMapping:
        statement = select(budget_reservations).where(
            budget_reservations.c.id == reservation_id
        )
        if lock:
            statement = statement.with_for_update()
        reservation = connection.execute(statement).mappings().one_or_none()
        if reservation is None:
            raise ValueError("Execution requires a valid budget reservation")
        return reservation

    @staticmethod
    def _get_ledger(
        connection: Connection, reservation_id: UUID, *, lock: bool = False
    ) -> RowMapping | None:
        statement = select(budget_ledger).where(
            budget_ledger.c.reservation_id == reservation_id
        )
        if lock:
            statement = statement.with_for_update()
        return connection.execute(statement).mappings().one_or_none()

    def _window_start(self, connection: Connection) -> datetime:
        return (
            self._clock(connection)
            .astimezone(UTC)
            .replace(minute=0, second=0, microsecond=0)
        )

    @staticmethod
    def _lock_policies(
        connection: Connection, warehouse: str, domain: str
    ) -> list[RowMapping]:
        return list(
            connection.execute(
                select(budget_policies)
                .where(
                    budget_policies.c.warehouse == warehouse,
                    or_(
                        budget_policies.c.domain.is_(None),
                        budget_policies.c.domain == domain,
                    ),
                )
                .order_by(budget_policies.c.id)
                .with_for_update()
            ).mappings()
        )

    @staticmethod
    def _find_replay(
        connection: Connection,
        action_key: str,
        warehouse: str,
        domain: str,
        source: BudgetSource,
        estimate: dict[str, int | None],
    ) -> BudgetAdmission | None:
        window = budget_windows.alias("reservation_domain_window")
        policy = budget_policies.alias("reservation_domain_policy")
        replay = (
            connection.execute(
                select(budget_reservations, policy.c.warehouse, policy.c.domain)
                .join(window, window.c.id == budget_reservations.c.domain_window_id)
                .join(policy, policy.c.id == window.c.policy_id)
                .where(budget_reservations.c.action_key == action_key)
            )
            .mappings()
            .one_or_none()
        )
        if replay is None:
            return None
        if (
            replay["warehouse"],
            replay["domain"],
            replay["source"],
            replay["estimate"],
        ) != (
            warehouse,
            domain,
            source,
            estimate,
        ):
            raise ValueError(
                "Action key already refers to a different budget reservation"
            )
        return BudgetAdmission(
            "reserved",
            estimate,
            source,
            reservation_id=replay["id"],
            warehouse_window_id=replay["warehouse_window_id"],
            domain_window_id=replay["domain_window_id"],
        )

    @staticmethod
    def _get_window(
        connection: Connection, policy_id: str, start: datetime
    ) -> RowMapping | None:
        return (
            connection.execute(
                select(budget_windows).where(
                    budget_windows.c.policy_id == policy_id,
                    budget_windows.c.window_start == start,
                )
            )
            .mappings()
            .one_or_none()
        )

    @staticmethod
    def _snapshot(
        connection: Connection,
        policy: RowMapping,
        start: datetime,
        window: RowMapping | None,
    ) -> BudgetSnapshot:
        window_column = (
            budget_reservations.c.warehouse_window_id
            if policy["domain"] is None
            else budget_reservations.c.domain_window_id
        )
        active_slots = int(
            connection.execute(
                select(
                    func.coalesce(
                        func.sum(
                            cast(
                                budget_reservations.c.estimate["concurrency"].astext,
                                Numeric,
                            )
                        ),
                        0,
                    )
                )
                .select_from(
                    budget_reservations.join(
                        budget_windows, budget_windows.c.id == window_column
                    ).outerjoin(
                        budget_ledger,
                        budget_ledger.c.reservation_id == budget_reservations.c.id,
                    )
                )
                .where(
                    budget_ledger.c.terminal.is_not(True),
                    budget_windows.c.policy_id == policy["id"],
                    budget_reservations.c.status == "reserved",
                )
            ).scalar_one()
        )
        reserved = _zero_vector() if window is None else window["reserved"]
        used = _zero_vector() if window is None else window["used"]
        limits = policy["limits"]
        remaining = {
            key: max(0, limits[key] - reserved[key] - used[key]) for key in limits
        }
        remaining["concurrency"] = max(0, limits["concurrency"] - active_slots)
        return BudgetSnapshot(
            policy["id"],
            policy["warehouse"],
            policy["domain"],
            limits,
            reserved,
            used,
            remaining,
            active_slots,
            start,
            start + _HOUR,
        )

    @staticmethod
    def _hold_window(
        connection: Connection,
        policy_id: str,
        start: datetime,
        window: RowMapping | None,
        estimate: dict[str, int | None],
    ) -> UUID:
        costs = {key: value for key, value in estimate.items() if value is not None}
        if window is None:
            window_id = uuid4()
            connection.execute(
                budget_windows.insert().values(
                    id=window_id,
                    policy_id=policy_id,
                    window_start=start,
                    window_end=start + _HOUR,
                    reserved=costs,
                    used=_zero_vector(),
                )
            )
            return window_id
        connection.execute(
            update(budget_windows)
            .where(budget_windows.c.id == window["id"])
            .values(
                reserved={
                    key: window["reserved"][key] + cost for key, cost in costs.items()
                },
            )
        )
        return window["id"]
