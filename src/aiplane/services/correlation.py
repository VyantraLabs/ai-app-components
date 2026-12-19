"""HTTP middleware: the X-Correlation-Id header becomes the request's correlation id, or 422."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..core import correlation

if TYPE_CHECKING:
    from fastapi import FastAPI


class CorrelationMiddleware:
    """Plain ASGI, so the ContextVar is set in the task that runs the endpoint."""

    def __init__(self, app: Any):
        self.app = app

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        name = correlation.HEADER.lower().encode()
        values = [v.decode("latin-1") for k, v in scope["headers"] if k == name]
        if values and (len(values) > 1 or not correlation.valid(values[0])):
            from fastapi.responses import JSONResponse

            detail = {"detail": f"{correlation.HEADER} is not a valid correlation id"}
            await JSONResponse(detail, status_code=422)(scope, receive, send)
            return
        token = correlation.current.set(values[0] if values else None)
        try:
            await self.app(scope, receive, send)
        finally:
            correlation.current.reset(token)


def add_correlation(app: FastAPI) -> None:
    app.add_middleware(CorrelationMiddleware)
