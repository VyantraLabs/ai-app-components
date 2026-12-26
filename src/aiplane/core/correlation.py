"""One id a host sends to follow a request across components. It is passed through, never
generated or rewritten; a host that sends none gets none.

Also the log side of observability: the filter that puts correlation, tenant and trace ids on every
record, a JSON formatter, and a redaction filter that takes the caller's redact function.
"""
from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from contextvars import ContextVar

from opentelemetry import trace

HEADER = "X-Correlation-Id"
_VALID = re.compile(r"[A-Za-z0-9._:-]{1,128}")

current: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant: ContextVar[str | None] = ContextVar("tenant_id", default=None)  # set once a token verified


def valid(value: str) -> bool:
    return _VALID.fullmatch(value) is not None


def trace_ids() -> tuple[str | None, str | None]:
    ctx = trace.get_current_span().get_span_context()
    return (format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")) if ctx.is_valid else (None, None)


class CorrelationFilter(logging.Filter):
    """Adds the ids to the record for the log format; attach it to handlers, not loggers."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = current.get() or "-"
        record.tenant_id = tenant.get() or "-"
        record.trace_id, record.span_id = (v or "-" for v in trace_ids())
        return True


class RedactFilter(logging.Filter):
    """Runs `redact` over the finished message; attach it before the formatter sees the record."""

    def __init__(self, redact: Callable[[str], str]):
        super().__init__()
        self._redact = redact

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg, record.args = self._redact(record.getMessage()), None
        return True


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str = "aiplane", redact: Callable[[str], str] = str):
        super().__init__()
        self._service = service
        self._redact = redact

    def format(self, record: logging.LogRecord) -> str:
        ids = {k: getattr(record, k, "-") for k in ("tenant_id", "correlation_id", "trace_id", "span_id")}
        line = {
            "ts": round(record.created, 3), "level": record.levelname, "logger": record.name,
            "msg": record.getMessage(), "service": self._service,
            **{k: None if v == "-" else v for k, v in ids.items()},
        }
        if record.exc_info:
            line["exc"] = self._redact(self.formatException(record.exc_info))
        return json.dumps(line, default=str)
