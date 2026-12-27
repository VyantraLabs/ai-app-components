"""HTTP middleware: correlation id, W3C trace context, one server span and one latency point per request.

The X-Correlation-Id header becomes the request's correlation id, or 422. The span continues the
caller's `traceparent`. Metric attributes are the method, the route template (never the raw path),
the status and the service: a closed set.
"""
from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from opentelemetry import trace

from ..core import correlation, telemetry

if TYPE_CHECKING:
    from fastapi import FastAPI

_TRACE_HEADERS = (b"traceparent", b"tracestate")


def _tracer() -> trace.Tracer:
    return trace.get_tracer("aiplane")


class CorrelationMiddleware:
    """Plain ASGI, so the ContextVar is set in the task that runs the endpoint."""

    def __init__(self, app: Any, service: str = "aiplane"):
        self.app = app
        self.service = service

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        status = 500  # what a handler that raised is reported as

        async def capture(message: dict) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        carrier = {k.decode(): v.decode("latin-1") for k, v in scope["headers"] if k in _TRACE_HEADERS}
        started = time.perf_counter()
        with _tracer().start_as_current_span(
            scope["method"], context=telemetry.extract_context(carrier), kind=trace.SpanKind.SERVER
        ) as span:
            try:
                await self._correlated(scope, receive, capture)
            finally:
                route = getattr(scope.get("route"), "path", "unmatched")
                attributes = {
                    "http.request.method": scope["method"], "http.route": route,
                    "http.response.status_code": status, "service": self.service,
                }
                span.update_name(f"{scope['method']} {route}")
                span.set_attributes(attributes)
                if status >= 500:
                    span.set_status(trace.StatusCode.ERROR)
                telemetry.histogram("http.server.request.duration", "s").record(time.perf_counter() - started, attributes)

    async def _correlated(self, scope: dict, receive: Any, send: Any) -> None:
        name = correlation.HEADER.lower().encode()
        values = [v.decode("latin-1") for k, v in scope["headers"] if k == name]
        if values and (len(values) > 1 or not correlation.valid(values[0])):
            from fastapi.responses import JSONResponse

            detail = {"detail": f"{correlation.HEADER} is not a valid correlation id"}
            await JSONResponse(detail, status_code=422)(scope, receive, send)
            return
        token = correlation.current.set(values[0] if values else None)
        tenant_token = correlation.tenant.set(None)  # known only once the token verifies; never the previous request's
        try:
            await self.app(scope, receive, send)
        finally:
            correlation.tenant.reset(tenant_token)
            correlation.current.reset(token)


def add_correlation(app: FastAPI, service: str = "aiplane") -> None:
    app.add_middleware(CorrelationMiddleware, service=service)
