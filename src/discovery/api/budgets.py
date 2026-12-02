"""Administrative endpoints for budget policies and hourly balances."""

from http import HTTPStatus
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from discovery.api.auth import Role, require_role
from discovery.db import BudgetRepository
from discovery.db.budgets import BudgetPolicyConflictError, BudgetSnapshot

router = APIRouter(
    prefix="/v1/budgets",
    tags=["budgets"],
    dependencies=[Depends(require_role(Role.ADMIN))],
)

NonnegativeInteger = Annotated[int, Field(strict=True, ge=0)]
ScopeName = Annotated[str, Field(min_length=1)]


class BudgetLimits(BaseModel):
    model_config = ConfigDict(extra="forbid")

    physical_input_bytes: NonnegativeInteger
    cpu_ms: NonnegativeInteger
    wall_ms: NonnegativeInteger
    query_count: NonnegativeInteger
    concurrency: NonnegativeInteger
    metadata_bytes: NonnegativeInteger
    metadata_requests: NonnegativeInteger


class BudgetPolicyInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    warehouse: ScopeName
    domain: ScopeName | None = None
    limits: BudgetLimits


class BudgetPage(BaseModel):
    items: list[BudgetSnapshot]


@router.get("")
def list_budgets(
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> BudgetPage:
    repository = BudgetRepository(request.app.state.engine)
    return BudgetPage(items=repository.list_policies(limit=limit, offset=offset))


@router.put("/{id}", status_code=HTTPStatus.NO_CONTENT, response_class=Response)
def put_budget(
    request: Request,
    id: Annotated[str, Path(min_length=1)],
    policy: BudgetPolicyInput,
) -> Response:
    repository = BudgetRepository(request.app.state.engine)
    try:
        repository.put_policy(
            id, policy.warehouse, policy.domain, policy.limits.model_dump()
        )
    except BudgetPolicyConflictError as error:
        raise HTTPException(
            status_code=HTTPStatus.CONFLICT, detail=str(error)
        ) from error
    return Response(status_code=HTTPStatus.NO_CONTENT)
