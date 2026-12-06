"""Serve Swagger UI using the explicitly configured local distribution."""

from collections.abc import Iterator
from http import HTTPStatus
from pathlib import Path

from fastapi import FastAPI, HTTPException, Response
from fastapi.openapi.docs import (
    get_swagger_ui_html,
    get_swagger_ui_oauth2_redirect_html,
)
from fastapi.responses import HTMLResponse, StreamingResponse


def mount_local_swagger(app: FastAPI, directory: Path) -> None:
    assets = {
        "swagger-ui-bundle.js": "application/javascript",
        "swagger-ui.css": "text/css",
    }

    @app.get("/docs", include_in_schema=False)
    def swagger_ui() -> HTMLResponse:
        return get_swagger_ui_html(
            openapi_url="/openapi.json",
            title=f"{app.title} - Swagger UI",
            swagger_js_url="/docs/swagger-ui-bundle.js",
            swagger_css_url="/docs/swagger-ui.css",
            swagger_favicon_url="/docs/favicon.ico",
            oauth2_redirect_url="/docs/oauth2-redirect",
        )

    @app.get("/docs/oauth2-redirect", include_in_schema=False)
    def swagger_redirect() -> HTMLResponse:
        return get_swagger_ui_oauth2_redirect_html()

    @app.get("/docs/favicon.ico", include_in_schema=False)
    def favicon() -> Response:
        return Response(media_type="image/x-icon")

    @app.get("/docs/{asset}", include_in_schema=False)
    def swagger_asset(asset: str) -> StreamingResponse:
        media_type = assets.get(asset)
        path = directory / asset
        if media_type is None or not path.is_file():
            raise HTTPException(HTTPStatus.NOT_FOUND)
        return StreamingResponse(_read_chunks(path), media_type=media_type)


def _read_chunks(path: Path) -> Iterator[bytes]:
    with path.open("rb") as stream:
        while chunk := stream.read(65536):
            yield chunk
