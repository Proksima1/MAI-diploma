"""Discovery HTTP application factory."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http import HTTPStatus

from fastapi import Depends, FastAPI, Response
from sqlalchemy.exc import ArgumentError

from discovery.api.auth import Role, require_role
from discovery.api.budgets import router as budgets_router
from discovery.api.config import ApiSettings
from discovery.api.discovery_runs import router as discovery_router
from discovery.api.domains import router as domains_router
from discovery.api.health import router as health_router
from discovery.api.middleware import log_request
from discovery.api.swagger import mount_local_swagger
from discovery.db import create_discovery_engine

__all__ = ["Role", "create_app", "require_role"]


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    try:
        engine = create_discovery_engine(probe_timeouts=True)
    except (ArgumentError, ValueError):
        raise ValueError("Invalid DISCOVERY_DATABASE_URL configuration") from None

    app.state.engine = engine
    try:
        yield
    finally:
        engine.dispose()


def create_app() -> FastAPI:
    """Create the HTTP application with settings from the process environment."""
    settings = ApiSettings.from_environment()
    app = FastAPI(
        title="Discovery API",
        lifespan=_lifespan,
        docs_url="/docs" if settings.swagger_ui_dir is None else None,
    )
    if settings.swagger_ui_dir is not None:
        mount_local_swagger(app, settings.swagger_ui_dir)
    app.state.settings = settings
    app.middleware("http")(log_request)
    app.include_router(health_router)
    app.include_router(budgets_router)
    app.include_router(domains_router)
    app.include_router(discovery_router)
    if settings.enable_acceptance_route:
        app.add_api_route(
            "/v1/_acceptance/admin-check",
            _admin_check,
            methods=["POST"],
            status_code=HTTPStatus.NO_CONTENT,
            response_class=Response,
            dependencies=[Depends(require_role(Role.ADMIN))],
        )
    return app


async def _admin_check() -> Response:
    return Response(status_code=HTTPStatus.NO_CONTENT)
