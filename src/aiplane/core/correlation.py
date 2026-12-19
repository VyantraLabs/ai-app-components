"""One id a host sends to follow a request across components. It is passed through, never
generated or rewritten; a host that sends none gets none.
"""
from __future__ import annotations

import logging
import re
from contextvars import ContextVar

HEADER = "X-Correlation-Id"
_VALID = re.compile(r"[A-Za-z0-9._:-]{1,128}")

current: ContextVar[str | None] = ContextVar("correlation_id", default=None)


def valid(value: str) -> bool:
    return _VALID.fullmatch(value) is not None


class CorrelationFilter(logging.Filter):
    """Adds `record.correlation_id` for the log format; attach it to handlers, not loggers."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = current.get() or "-"
        return True
