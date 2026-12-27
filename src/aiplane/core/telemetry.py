"""Audit events, metrics helpers and trace propagation over the OpenTelemetry API.

Why: operators need to answer "who did what in which tenant" and "where is the time going" without
the platform ever writing user text to a log or a bus. The audit event shape makes free text
structurally impossible (ids, closed action names and short codes only). Emitting is synchronous
and never blocks or raises into a request; sinks are fed by one background task.

Metric attributes come from closed sets only: never a tenant, a user or any other id.
Trace propagation works without the OTel SDK (the API's non-recording spans still carry ids).
"""
from __future__ import annotations

import asyncio
import contextvars
import hashlib
import logging
import re
import time
import uuid
from collections.abc import Mapping
from typing import Any, Literal, Protocol, runtime_checkable

import httpx
from opentelemetry import context as otel_context
from opentelemetry import metrics, trace
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import BaseModel, ConfigDict, Field, field_validator

from . import correlation
from .events import audit_subject
from .ports import EventBus

log = logging.getLogger(__name__)
audit_log = logging.getLogger("aiplane.audit")

DRAIN_TIMEOUT_S = 5.0
SINK_TIMEOUT_S = 5.0  # one event, one sink: a hung sink is a counted failure, not a stalled drain
_WARN_EVERY_S = 60.0

ACTIONS = (
    "access.denied", "retrieval.search", "chat.turn",
    "job.submitted", "job.cancelled", "job.retried", "job.completed", "job.failed",
    "artifact.stored", "artifact.refused", "transcript.read",
    "source.registered", "source.sync_requested", "source.synced", "source.frozen", "source.removed",
    "connector.call", "connector.authorized", "connector.approved", "connector.revoked", "connector.blocked",
    "realtime.token_issued", "realtime.member_revoked", "speech.span_excluded", "speech.segments_retracted", "parse.rejected",
    "usage.model",
)  # closed: tests/core/test_telemetry.py checks every audit(...) literal in src against it

_CODE = re.compile(r"[A-Za-z0-9._:-]{0,64}")
_ACTION = re.compile(r"[a-z]+\.[a-z_]+")
_TARGET_KEY = re.compile(r"[a-z][a-z_]*_id")


class AuditEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    v: Literal[1] = 1
    event_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    ts: float = Field(default_factory=time.time)
    tenant_id: str
    user_id: str | None = None  # opaque; "__source_sync__" for app-only sync
    service: str
    action: str
    target: dict[str, str] = Field(default_factory=dict)  # ids only
    outcome: Literal["success", "denied", "error"]
    reason: str = ""  # a deny code or an exception class name
    attributes: dict[str, int | float | bool | str] = Field(default_factory=dict)
    duration_ms: int | None = None
    correlation_id: str | None = None
    trace_id: str | None = None
    span_id: str | None = None

    @field_validator("tenant_id")
    @classmethod
    def _tenant(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("tenant_id is required")
        return v

    @field_validator("action")
    @classmethod
    def _action(cls, v: str) -> str:
        if not _ACTION.fullmatch(v):
            raise ValueError("action must look like subject.verb")
        return v

    @field_validator("target")
    @classmethod
    def _target(cls, v: dict[str, str]) -> dict[str, str]:
        if any(not _TARGET_KEY.fullmatch(k) or len(val) > 256 for k, val in v.items()):
            raise ValueError("target holds ids under *_id keys, at most 256 characters")
        return v

    @field_validator("reason")
    @classmethod
    def _reason(cls, v: str) -> str:
        if not _CODE.fullmatch(v):
            raise ValueError("reason must be a short code")
        return v

    @field_validator("attributes")
    @classmethod
    def _attributes(cls, v: dict[str, Any]) -> dict[str, Any]:
        if any(isinstance(x, str) and not _CODE.fullmatch(x) for x in v.values()):
            raise ValueError("string attributes must be short codes")
        return v


@runtime_checkable
class AuditEventSink(Protocol):
    async def record(self, event: AuditEvent) -> None: ...


class LogSink:
    async def record(self, event: AuditEvent) -> None:
        audit_log.info(event.model_dump_json())


class BusSink:
    def __init__(self, bus: EventBus):
        self._bus = bus

    async def record(self, event: AuditEvent) -> None:
        # nats-py buffers a publish while it reconnects and reports success: fail fast so an outage is counted, not hidden
        if getattr(self._bus, "connected", True) is False:
            raise ConnectionError("event bus not connected")
        # the payload carries event_id, so NatsBus sets Nats-Msg-Id and JetStream drops a repeat
        await self._bus.publish(audit_subject(event.tenant_id, event.action.split(".")[0]), event.model_dump())


class AuditEmitter:
    def __init__(self, sinks: list[AuditEventSink], max_queue: int = 10_000):
        self._sinks = list(sinks)
        self._queue: asyncio.Queue[AuditEvent] = asyncio.Queue(max_queue)
        self._task: asyncio.Task[None] | None = None
        self._closed = False
        self._last_warn = float("-inf")
        self.dropped = 0

    def _drop(self, n: int = 1) -> None:
        self.dropped += n
        counter("aiplane.audit.dropped").add(n)
        now = time.monotonic()
        if now - self._last_warn >= _WARN_EVERY_S:
            self._last_warn = now
            log.warning("audit events dropped total=%d", self.dropped)

    def emit(self, event: AuditEvent) -> None:
        if self._closed:
            return self._drop()
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            return self._drop()
        self._ensure_task()

    def _ensure_task(self) -> None:
        if self._task is None:
            try:
                # an empty context: a task copies its creator's, which would label every later event with the first request's tenant and trace
                self._task = asyncio.get_running_loop().create_task(self._drain(), context=contextvars.Context())
            except RuntimeError:
                pass  # no loop yet: aclose() or the next emit inside a loop starts it

    async def _drain(self) -> None:
        while True:
            event = await self._queue.get()
            # the drain task's own context: every sink, and any warning about it, names this event's ids
            correlation.tenant.set(event.tenant_id)
            correlation.current.set(event.correlation_id)
            token = None
            if event.trace_id and event.span_id:
                remote = trace.SpanContext(int(event.trace_id, 16), int(event.span_id, 16), is_remote=True)
                token = otel_context.attach(trace.set_span_in_context(trace.NonRecordingSpan(remote)))
            try:
                for sink in self._sinks:
                    try:
                        # not wait_for: on 3.11 it swallows a cancel that arrives as the sink finishes, and the drain never stops
                        async with asyncio.timeout(SINK_TIMEOUT_S):
                            await sink.record(event)
                    except Exception as exc:  # noqa: BLE001 - a sink is host code; its message may hold a secret
                        name = type(sink).__name__
                        counter("aiplane.audit.sink_failures").add(1, {"sink": name})
                        log.warning("audit sink failed sink=%s error=%s", name, type(exc).__name__)
            finally:
                if token is not None:
                    otel_context.detach(token)
                self._queue.task_done()

    async def aclose(self) -> None:
        self._closed = True
        self._ensure_task()
        if self._task is None:
            return
        try:
            await asyncio.wait_for(self._queue.join(), DRAIN_TIMEOUT_S)
        except TimeoutError:
            self._drop(self._queue.qsize() + 1)  # the queued ones and the one in flight
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)


_emitter: AuditEmitter | None = None
_service = "aiplane"


def install(emitter: AuditEmitter | None, service: str = "aiplane") -> None:
    """Make `audit()` deliver to `emitter`. Without it `audit()` does nothing; tests reset with `install(None)`."""
    global _emitter, _service
    _emitter, _service = emitter, service


def deterministic_event_id(*parts: str) -> str:
    """Same parts, same id: a retried activity re-emits an event the bus can drop by Nats-Msg-Id."""
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:32]


def audit(
    action: str,
    *,
    tenant_id: str,
    user_id: str | None = None,
    target: Mapping[str, str] | None = None,
    outcome: Literal["success", "denied", "error"] = "success",
    reason: str = "",
    attributes: Mapping[str, int | float | bool | str] | None = None,
    duration_ms: int | None = None,
    event_id: str | None = None,
) -> None:
    if _emitter is None:
        return
    trace_id, span_id = correlation.trace_ids()
    try:
        _emitter.emit(AuditEvent(
            **({"event_id": event_id} if event_id else {}),
            tenant_id=tenant_id, user_id=user_id, service=_service, action=action, target=dict(target or {}),
            outcome=outcome, reason=reason, attributes=dict(attributes or {}), duration_ms=duration_ms,
            correlation_id=correlation.current.get(), trace_id=trace_id, span_id=span_id,
        ))
    except Exception as exc:  # noqa: BLE001 - auditing must never fail the request; only the class name is logged
        counter("aiplane.audit.invalid").add(1)
        log.warning("audit event not emitted action=%s error=%s", action, type(exc).__name__)


def meter() -> metrics.Meter:
    return metrics.get_meter("aiplane")


_instruments: dict[str, Any] = {}


def counter(name: str) -> metrics.Counter:
    if name not in _instruments:
        _instruments[name] = meter().create_counter(name)
    return _instruments[name]


def histogram(name: str, unit: str = "") -> metrics.Histogram:
    if name not in _instruments:
        _instruments[name] = meter().create_histogram(name, unit=unit)
    return _instruments[name]


_TRACEPARENT = TraceContextTextMapPropagator()  # traceparent only: baggage must not leave the platform


def inject_traceparent(carrier: Any) -> None:
    _TRACEPARENT.inject(carrier)


def extract_context(carrier: Mapping[str, str] | None) -> Any:
    return _TRACEPARENT.extract(carrier or {})


async def inject_request(request: httpx.Request) -> None:
    """httpx request hook for the model gateway and the host adapters, never for connector egress."""
    inject_traceparent(request.headers)
