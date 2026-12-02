"""Public liveness and PostgreSQL readiness probes."""

from http import HTTPStatus
from typing import Literal

from fastapi import APIRouter, Request, Response
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

router = APIRouter()


class HealthStatus(BaseModel):
    status: Literal["live", "ready", "unavailable"]


@router.get("/health/live")
async def liveness() -> HealthStatus:
    return HealthStatus(status="live")


@router.get("/health/ready")
def readiness(request: Request, response: Response) -> HealthStatus:
    engine: Engine = request.app.state.engine
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except SQLAlchemyError:
        response.status_code = HTTPStatus.SERVICE_UNAVAILABLE
        return HealthStatus(status="unavailable")

    return HealthStatus(status="ready")
