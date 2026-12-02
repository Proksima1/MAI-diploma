import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest
from test_trino_validator import ENDPOINT, QUERY_ID, _target

from discovery import validator as validation
from discovery.db.budgets import AlreadyStartedError, BudgetAdmission, BudgetRepository
from discovery.db.jobs import Job, JobLease, LeaseLostError
from discovery.validator import ReadRows, TrinoValidator

ESTIMATE: dict[str, int | None] = {
    "physical_input_bytes": 100,
    "cpu_ms": 200,
    "wall_ms": 300,
    "query_count": 2,
    "metadata_bytes": 50,
    "metadata_requests": 3,
    "concurrency": 2,
}
SCAN_BYTES = 1000
RUN_MS = 6000
EFFECTIVE = ESTIMATE | {
    "physical_input_bytes": SCAN_BYTES,
    "wall_ms": RUN_MS,
    "query_count": 1,
    "concurrency": 1,
}


@pytest.fixture
def budget_request() -> dict[str, Any]:
    now = datetime.now(UTC)
    expires_at = now + timedelta(minutes=3)
    job = Job(
        uuid4(), "validate", "job", {}, None, 0, now, "running", 1, "worker", expires_at
    )
    return {
        "action": ReadRows(target=_target(), columns=("id",)),
        "action_key": "test-select",
        "warehouse": "lake",
        "domain": "sales",
        "estimate": dict(ESTIMATE),
        "lease": JobLease(job, "worker", 1, expires_at),
        "timeout_s": 12,
    }


@pytest.fixture
def repository() -> Mock:
    repository = Mock(spec=BudgetRepository)
    repository.reserve.return_value = BudgetAdmission(
        "reserved", dict(EFFECTIVE), "trino", reservation_id=uuid4()
    )
    repository.begin_execution.return_value = True
    return repository


@pytest.fixture
def client_invocation(
    budget_request: dict[str, Any], repository: Mock
) -> tuple[Callable[..., Any], list[str]]:
    methods: list[str] = []

    async def transport(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        assert request.method == "POST"
        assert "FOR VERSION AS OF 17" in request.content.decode()
        return httpx.Response(
            200,
            json={
                "id": QUERY_ID,
                "columns": [{"name": "id", "type": "integer"}],
                "data": [[42]],
                "stats": {
                    "state": "FINISHED",
                    "physicalInputBytes": 40,
                    "cpuTimeMillis": 1,
                    "wallTimeMillis": 3,
                },
            },
        )

    async def invoke(*, concurrent: bool = False) -> Any:
        async with TrinoValidator(
            endpoint=ENDPOINT, transport=httpx.MockTransport(transport)
        ) as validator:
            execute = getattr(validator, "execute_budgeted", None)
            assert execute is not None, "Missing TrinoValidator.execute_budgeted"
            limits_type: Any = getattr(validation, "ValidationLimits", None)
            assert limits_type is not None, "Missing ValidationLimits"
            limits = limits_type(
                scan_bytes=SCAN_BYTES, execution_ms=4000, run_ms=RUN_MS
            )
            params = budget_request | {"repository": repository, "limits": limits}
            if concurrent:
                return await asyncio.gather(
                    execute(**params), execute(**params), return_exceptions=True
                )
            return await execute(**params)

    return invoke, methods


@pytest.mark.parametrize("at_ceiling", [False, True])
def test_reserves_full_exposure_and_accounts_for_one_pinned_select(
    at_ceiling, client_invocation, budget_request, repository
):
    if at_ceiling:
        budget_request["estimate"] |= {
            "physical_input_bytes": SCAN_BYTES,
            "wall_ms": RUN_MS,
        }
    original = dict(budget_request["estimate"])
    invoke, methods = client_invocation

    result = asyncio.run(invoke())

    assert result.original_estimate == original
    assert budget_request["estimate"] == original
    assert result.effective_estimate == EFFECTIVE
    assert result.admission == repository.reserve.return_value
    assert result.query_result.rows == ((42,),)
    assert methods == ["POST"]
    reservation_id = result.admission.reservation_id
    lease = budget_request["lease"]
    repository.reserve.assert_called_once_with(
        "test-select", "lake", "sales", "trino", EFFECTIVE
    )
    repository.begin_execution.assert_called_once_with(
        reservation_id,
        source="trino",
        job_id=lease.job.id,
        attempt_no=1,
        operation="SELECT",
    )
    repository.bind_query.assert_called_once_with(reservation_id, QUERY_ID)
    repository.record_cost.assert_called_once()
    billed_id, observation = repository.record_cost.call_args.args
    assert billed_id == reservation_id
    assert observation.terminal and observation.outcome == "success"
    assert observation.actual["physical_input_bytes"] == 40
    assert observation.actual["query_count"] == 1


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("physical_input_bytes", SCAN_BYTES + 1, "estimate_above_limit"),
        ("wall_ms", RUN_MS + 1, "estimate_above_limit"),
        ("physical_input_bytes", None, "unknown_cost"),
        ("wall_ms", None, "unknown_cost"),
        ("query_count", None, "unknown_cost"),
        ("concurrency", None, "unknown_cost"),
        ("cpu_ms", None, "unknown_cost"),
    ],
)
def test_invalid_or_unknown_estimates_never_submit(
    field, value, reason, client_invocation, budget_request, repository
):
    budget_request["estimate"][field] = value
    original = dict(budget_request["estimate"])
    repository.reserve.return_value = BudgetAdmission(
        "deferred", original, "trino", reason="unknown_cost"
    )
    invoke, methods = client_invocation

    result = asyncio.run(invoke())

    assert result.original_estimate == original
    assert result.admission.status == "deferred"
    assert result.admission.reason == reason
    assert result.query_result is None
    assert methods == []
    repository.begin_execution.assert_not_called()


def test_original_estimate_fits_but_effective_reserve_exceeds_remaining(
    client_invocation, repository
):
    remaining_bytes = 500

    def reserve(action_key, warehouse, domain, source, estimate):
        assert (ESTIMATE["physical_input_bytes"] or 0) < remaining_bytes
        if estimate["physical_input_bytes"] > remaining_bytes:
            return BudgetAdmission(
                "deferred", estimate, source, reason="insufficient_budget"
            )
        return repository.reserve.return_value

    repository.reserve.side_effect = reserve
    invoke, methods = client_invocation

    result = asyncio.run(invoke())

    assert result.admission.status == "deferred"
    assert result.admission.reason == "insufficient_budget"
    assert result.effective_estimate == EFFECTIVE
    assert result.query_result is None
    assert methods == []
    repository.begin_execution.assert_not_called()


def test_same_action_key_submitted_concurrently_only_posts_once(
    client_invocation, repository
):
    repository.begin_execution.side_effect = [True, False]
    invoke, methods = client_invocation

    results = asyncio.run(invoke(concurrent=True))

    successful = [item for item in results if not isinstance(item, BaseException)]
    failures = [item for item in results if isinstance(item, BaseException)]
    assert len(successful) == len(failures) == 1
    assert successful[0].query_result.query_id == QUERY_ID
    assert isinstance(failures[0], AlreadyStartedError)
    assert methods == ["POST"]


def test_lost_lease_prevents_submission(client_invocation, repository):
    repository.begin_execution.side_effect = ValueError(
        "Execution requires a current running job attempt"
    )
    invoke, methods = client_invocation

    with pytest.raises((ValueError, LeaseLostError), match="lease|job attempt"):
        asyncio.run(invoke())

    assert methods == []
    repository.bind_query.assert_not_called()
