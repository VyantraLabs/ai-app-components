"""Error types beyond the fixed contract. Messages never carry credentials or response bodies."""
from __future__ import annotations

from .contracts import ConnectorDenied, ConnectorError


class InvalidArguments(ConnectorError):
    """Arguments do not satisfy the operation's input schema."""


class ResponseTooLarge(ConnectorError):
    """A fetch response passed the operation's max_response_bytes."""


class ConnectorTimeout(ConnectorError):
    """The upstream did not answer within the operation's timeout."""


class UpstreamError(ConnectorError):
    """The upstream answered with an error status or the network failed (status None)."""

    def __init__(self, status: int | None, what: str = "upstream error"):
        super().__init__(f"{what} (status {status})" if status is not None else what)
        self.status = status


class RateLimitExceeded(ConnectorError):
    """Per-connection rate limit hit."""


class CircuitOpen(ConnectorError):
    """The per-connection circuit breaker is open."""


class ManifestNotApproved(ConnectorDenied):
    """The manifest was never approved."""


class ManifestChanged(ConnectorDenied):
    """The manifest differs from the approved, pinned definition."""


class StateRefused(ConnectorDenied):
    """An authorization state that is forged, foreign, expired or already used."""


class AuditUnavailable(ConnectorError):
    """The intent record could not be written, so the call was not made. Retry later."""
