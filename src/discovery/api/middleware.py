"""Request IDs and access logs for Discovery API."""

import logging
from http import HTTPStatus
from uuid import uuid4

from fastapi import Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import RequestResponseEndpoint

_logger = logging.getLogger("uvicorn.error")


async def log_request(request: Request, call_next: RequestResponseEndpoint) -> Response:
    request_id = str(uuid4())
    request.state.request_id = request_id
    try:
        response = await call_next(request)
    except Exception:  # noqa: BLE001 - prevent exception details from reaching the server log.
        response = JSONResponse(
            status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
            content={"detail": "Internal Server Error"},
        )

    response.headers["X-Request-ID"] = request_id
    method = request.method
    path = request.scope["path"]
    status_code = response.status_code
    _logger.info(
        "api.request.completed request_id=%s method=%s path=%r status_code=%d",
        request_id,
        method,
        path,
        status_code,
        extra={
            "request_id": request_id,
            "method": method,
            "path": path,
            "status_code": status_code,
        },
    )
    return response
