"""Bearer authentication and reusable authorization for API routes."""

from collections.abc import Callable
from enum import StrEnum
from hmac import compare_digest
from http import HTTPStatus
from typing import Annotated

from fastapi import HTTPException, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from discovery.api.config import ApiSettings

_bearer = HTTPBearer(auto_error=False)


class Role(StrEnum):
    ADMIN = "admin"
    READER = "reader"


def require_role(allowed_role: Role) -> Callable[..., Role]:
    """Accept only a server-authenticated credential for the specified role."""

    return require_roles(allowed_role)


def require_roles(*allowed_roles: Role) -> Callable[..., Role]:
    """Accept a server-authenticated credential for any explicitly allowed role."""

    def authorize(
        request: Request,
        credentials: Annotated[HTTPAuthorizationCredentials | None, Security(_bearer)],
    ) -> Role:
        settings: ApiSettings = request.app.state.settings
        role = _authenticate(settings, credentials)
        if role is None:
            raise HTTPException(
                status_code=HTTPStatus.UNAUTHORIZED,
                detail="Authentication required",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if role not in allowed_roles:
            raise HTTPException(status_code=HTTPStatus.FORBIDDEN, detail="Forbidden")
        return role

    return authorize


def _authenticate(
    settings: ApiSettings, credentials: HTTPAuthorizationCredentials | None
) -> Role | None:
    if credentials is None:
        return None

    token = credentials.credentials.encode("utf-8")
    if settings.admin_token is not None and compare_digest(
        token, settings.admin_token.encode("utf-8")
    ):
        return Role.ADMIN
    if settings.reader_token is not None and compare_digest(
        token, settings.reader_token.encode("utf-8")
    ):
        return Role.READER
    return None
