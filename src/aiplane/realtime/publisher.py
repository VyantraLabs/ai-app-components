"""Publishing to Centrifugo through its server HTTP API, plus a bus bridge and a test fake.

Why: services publish; they never hold client connections. The bridge lets job code emit
plain JobEvents on the bus so it never depends on Centrifugo.
"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

import httpx

from ..core import telemetry
from ..core.events import (
    DURABLE_NS,
    EPHEMERAL_NS,
    channel,
    encode_id,
    subject_parts,
    user_channel,
)
from ..core.models import Envelope, JobEvent

log = logging.getLogger(__name__)


class PublishError(Exception):
    """Publishing failed for good (non-retryable, or retries exhausted)."""


class Publisher(Protocol):
    async def publish(self, channel: str, type: str, payload: dict[str, Any]) -> None: ...
    async def publish_durable(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...
    async def publish_ephemeral(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...
    async def notify_user(
        self, tenant_id: str, user_id: str, type: str, payload: dict[str, Any], **kw: Any
    ) -> None: ...


class _Helpers:
    """Channel-building publish helpers shared by the real client and the fake."""

    async def publish(self, channel: str, type: str, payload: dict[str, Any], **kw: Any) -> None:
        raise NotImplementedError

    async def publish_durable(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None:
        await self.publish(channel(DURABLE_NS, tenant_id, session_id, suffix), type, payload)

    async def publish_ephemeral(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None:
        await self.publish(channel(EPHEMERAL_NS, tenant_id, session_id, suffix), type, payload)

    async def history_remove(self, channel: str) -> None:
        raise NotImplementedError

    async def clear_history(self, tenant_id: str, session_id: str, suffix: str) -> None:
        await self.history_remove(channel(DURABLE_NS, tenant_id, session_id, suffix))

    async def notify_user(
        self, tenant_id: str, user_id: str, type: str, payload: dict[str, Any], **kw: Any
    ) -> None:
        await self.publish(user_channel(tenant_id, user_id), type, payload, **kw)


class RealtimePublisher(_Helpers):
    def __init__(
        self,
        api_url: str,
        api_key: str,
        transport: httpx.AsyncBaseTransport | None = None,
        *,
        attempts: int = 3,
        backoff_s: float = 0.2,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.time,
        timeout_s: float = 5.0,
    ):
        self._base = api_url.rstrip("/")
        self._attempts = attempts
        self._backoff_s = backoff_s
        self._sleep = sleep
        self._clock = clock
        self._http = httpx.AsyncClient(
            transport=transport, timeout=timeout_s, headers={"X-API-Key": api_key}
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def publish(
        self,
        channel: str,
        type: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> None:
        """One idempotency key is reused across retries so a retried publish is not delivered twice."""
        envelope = Envelope(channel=channel, type=type, payload=payload, ts=self._clock())
        body = {
            "channel": channel,
            "data": envelope.model_dump(mode="json"),
            "idempotency_key": idempotency_key or uuid.uuid4().hex,
        }
        await self._post("publish", body)

    async def history_remove(self, channel: str) -> None:
        """Drop the channel's stored history so late joiners no longer get it."""
        await self._post("history_remove", {"channel": channel})

    async def unsubscribe(self, channel: str, user_id: str) -> None:
        """Server-side unsubscribe of one user from one channel (all of the user's connections)."""
        await self._post("unsubscribe", {"channel": channel, "user": user_id})

    async def _post(self, name: str, body: dict[str, Any]) -> None:
        last = "no attempt made"
        for attempt in range(self._attempts):
            if attempt:
                await self._sleep(self._backoff_s * 2 ** (attempt - 1))
            try:
                resp = await self._http.post(f"{self._base}/api/{name}", json=body)
            except httpx.TransportError as exc:
                last = f"transport error: {exc}"
                continue
            if resp.status_code >= 500:
                last = f"HTTP {resp.status_code}"
                continue
            if resp.status_code != 200:
                raise PublishError(f"centrifugo rejected {name}: HTTP {resp.status_code}")
            error = resp.json().get("error")
            if not error:
                return
            # Centrifugo reports API errors with HTTP 200 and an error object in the body.
            if error.get("temporary"):
                last = f"temporary error {error.get('code')}: {error.get('message')}"
                continue
            raise PublishError(f"centrifugo error {error.get('code')}: {error.get('message')}")
        raise PublishError(f"{name} to {body['channel']} failed after {self._attempts} attempts: {last}")


class InMemoryPublisher(_Helpers):
    """Records messages for other components' tests."""

    def __init__(self, clock: Callable[[], float] = time.time):
        self._clock = clock
        self.messages: list[Envelope] = []
        self.history_removed: list[str] = []
        self.unsubscribed: list[tuple[str, str]] = []  # (channel, user_id)
        self.keys: list[str | None] = []  # idempotency key of each message, in step with `messages`

    async def publish(
        self, channel: str, type: str, payload: dict[str, Any], *, idempotency_key: str | None = None
    ) -> None:
        self.messages.append(Envelope(channel=channel, type=type, payload=payload, ts=self._clock()))
        self.keys.append(idempotency_key)

    async def history_remove(self, channel: str) -> None:
        self.history_removed.append(channel)

    async def unsubscribe(self, channel: str, user_id: str) -> None:
        self.unsubscribed.append((channel, user_id))

    def on_channel(self, channel_name: str) -> list[Envelope]:
        return [m for m in self.messages if m.channel == channel_name]


class BusToRealtimeBridge:
    """Turns JobEvents arriving on the bus into notifications on each interested user's channel.

    `bus_subscribe(prefix, async_handler)` is e.g. `InMemoryBus.subscribe`;
    `user_lookup(tenant_id, job_id)` returns the user ids to tell (the host knows who asked).
    """

    def __init__(
        self,
        bus_subscribe: Callable[[str, Callable[[str, dict], Awaitable[None]]], Any],
        publisher: Publisher,
        user_lookup: Callable[[str, str], Awaitable[list[str]]],
        durable_kinds: tuple[str, ...] = (),
    ):
        self._subscribe = bus_subscribe
        self._publisher = publisher
        self._lookup = user_lookup
        self._durable_kinds = durable_kinds  # kinds the core subscription leaves to the durable consumer
        self.failed_notifications = 0
        self.dropped_events = 0  # tenant in the payload differs from the subject's

    async def start(self, prefix: str = "ai.") -> None:
        result = self._subscribe(prefix, self.handle)
        if inspect.isawaitable(result):
            await result

    async def handle(self, subject: str, payload: dict[str, Any], *, strict: bool = False) -> None:
        """`strict` (the durable consumer): a failed publish raises after the other users were told, so the
        event is delivered again; each publish carries a key stable per event and user, so a user who was
        told already is not told twice. Without it a failure is counted and logged."""
        parts = subject_parts(subject)
        if parts is None or parts[1] != "job":
            return
        events = telemetry.counter("aiplane.bridge.events")
        if "kind" not in payload:
            events.add(1, {"outcome": "ignored"})
            return  # other job messages, such as pack.outlined, are not progress events
        try:
            event = JobEvent.model_validate(payload)
        except ValueError:
            log.warning("ignoring malformed job event on %s", subject)
            events.add(1, {"outcome": "ignored"})
            return
        if encode_id(event.tenant_id) != parts[0]:
            self.dropped_events += 1
            events.add(1, {"outcome": "ignored"})
            log.warning("dropping a job event whose tenant differs from its subject")
            return
        if not strict and event.kind in self._durable_kinds:
            events.add(1, {"outcome": "ignored"})
            return  # the durable consumer delivers these
        body = {
            "job_id": event.job_id,
            "kind": event.kind,
            "percent": event.percent,
            "detail": event.detail,
        }
        if event.seq is not None:
            body["seq"] = event.seq  # clients keep the highest per job
        event_id = payload.get("event_id")
        if isinstance(event_id, str) and event_id:
            body["event_id"] = event_id  # clients drop a repeat by this
        failure: Exception | None = None
        for user_id in await self._lookup(event.tenant_id, event.job_id):
            key = {"idempotency_key": hashlib.sha256(f"{event_id}|{user_id}".encode()).hexdigest()} if "event_id" in body else {}
            try:
                await self._publisher.notify_user(event.tenant_id, user_id, f"job.{event.kind}", body, **key)
            except Exception as exc:  # noqa: BLE001 - one user's failure must not stop the rest; no ids in the log
                self.failed_notifications += 1
                telemetry.counter("aiplane.realtime.publish_failures").add(1)
                failure = exc
                log.warning("could not notify a user for job %s (%s)", event.job_id, type(exc).__name__)
        events.add(1, {"outcome": "delivered" if failure is None else "failed"})
        if strict and failure is not None:
            raise failure
