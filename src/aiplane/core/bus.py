"""Event bus implementations: in-memory for tests and single-process use, NATS for production."""
from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from opentelemetry import context

from . import telemetry

log = logging.getLogger(__name__)

PUBLISHED_AT = "aiplane-published-at"  # epoch seconds, for the delivery lag metric
Handler = Callable[[str, dict], Awaitable[None]]


class InMemoryBus:
    """Records published events and fans them out to prefix subscribers."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []
        self._subs: list[tuple[str, Handler]] = []

    def subscribe(self, prefix: str, handler: Handler) -> None:
        self._subs.append((prefix, handler))

    async def publish(self, subject: str, payload: dict[str, Any]) -> None:
        self.published.append((subject, payload))
        for prefix, handler in list(self._subs):
            if subject.startswith(prefix):
                await handler(subject, payload)


class NatsBus:
    """EventBus over NATS core. Requires the optional `bus` extra (nats-py)."""

    def __init__(self, client: Any):
        self._nc = client

    @classmethod
    async def connect(cls, url: str) -> NatsBus:
        try:
            import nats
        except ImportError as exc:
            raise ImportError(
                "NatsBus needs the 'nats-py' package: pip install 'aiplane[bus]'"
            ) from exc
        return cls(await nats.connect(url, max_reconnect_attempts=-1))  # never give up: a closed client leaves the pod unready for good

    async def publish(self, subject: str, payload: dict[str, Any]) -> None:
        event_id = payload.get("event_id")  # JetStream drops a repeat of the same id inside its duplicate window
        headers = {"Nats-Msg-Id": event_id} if isinstance(event_id, str) and event_id else {}
        telemetry.inject_traceparent(headers)
        headers[PUBLISHED_AT] = str(time.time())
        await self._nc.publish(subject, json.dumps(payload, default=str).encode("utf-8"), headers=headers)

    def jetstream(self) -> Any:
        return self._nc.jetstream()

    async def subscribe(self, prefix: str, handler: Handler, queue: str = "") -> None:
        """Deliver every message under `prefix` (for example `ai.`) to `handler`.

        Replicas that share a non-empty `queue` split the stream between them instead of each
        receiving every message.
        """
        if not prefix.endswith("."):
            raise ValueError("NATS matches whole tokens: the prefix must end with '.'")

        async def deliver(msg: Any) -> None:
            try:
                payload = json.loads(msg.data)
            except ValueError:
                payload = None
            if not isinstance(payload, dict):
                log.warning("dropping a message on %s that is not a JSON object", msg.subject)
                return
            headers = getattr(msg, "headers", None) or {}
            try:
                telemetry.histogram("aiplane.bus.delivery_lag", "s").record(max(0.0, time.time() - float(headers[PUBLISHED_AT])))
            except (KeyError, ValueError):
                pass  # published by something that does not stamp the time
            token = context.attach(telemetry.extract_context(headers))
            try:
                await handler(msg.subject, payload)
            finally:
                context.detach(token)

        await self._nc.subscribe(f"{prefix}>", queue=queue, cb=deliver)

    async def flush(self, timeout_s: float) -> None:
        await self._nc.flush(timeout=timeout_s)

    @property
    def connected(self) -> bool:
        return bool(self._nc.is_connected)

    @property
    def closed(self) -> bool:
        return bool(self._nc.is_closed)

    async def close(self) -> None:
        await self._nc.drain()
