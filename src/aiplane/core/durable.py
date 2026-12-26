"""JetStream for the job events that feed durable channels, and nothing else.

Why: core NATS keeps nothing for a subscriber that is down, so a final job event published during a
bridge restart is lost. Only the final kinds (completed, failed) get a stream and a durable pull
consumer. Progress and every session subject stay on core NATS: live partials are worth nothing late,
and a stream over transcript subjects would keep speech that a recall must be able to take back.
Names come from the typed builders in `events`; nothing here spells a subject out.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import nats.errors
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    DiscardPolicy,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import NotFoundError

from .events import job_subject, session_subject

log = logging.getLogger(__name__)

STREAM = "AIPLANE_DURABLE_EVENTS"
CONSUMER = "aiplane-bridge"
DURABLE_JOB_KINDS = ("completed", "failed")
MAX_AGE_S = 3600
MAX_BYTES = 512 * 1024 * 1024
DUPLICATE_WINDOW_S = 300
ACK_WAIT_S = 30
MAX_DELIVER = 20
NAK_DELAY_S = 2
TRANSCRIPT_MAX_AGE_S = 600  # a stream over session subjects may keep speech no longer than this


class DurableStreamError(RuntimeError):
    """The JetStream setup on this NATS breaks a rule; the bridge must not start."""


def _wild(subject: str, last: str | None = None) -> str:
    parts = subject.split(".")
    parts[1] = "*"  # tenant
    if last is None:
        parts[3] = "*"  # the id; the kind stays
    else:
        parts[3:] = [last]
    return ".".join(parts)


def durable_filters() -> list[str]:
    return [_wild(job_subject("t", "j", kind)) for kind in DURABLE_JOB_KINDS]


def session_filter() -> str:
    return _wild(session_subject("t", "s", "x"), ">")


def overlaps(a: str, b: str) -> bool:
    """True when some subject matches both NATS patterns (`*` one token, `>` the rest)."""
    ta, tb = a.split("."), b.split(".")
    for x, y in zip(ta, tb, strict=False):
        if x == ">" or y == ">":
            return True
        if x != y and "*" not in (x, y):
            return False
    return len(ta) == len(tb)


def covers(pattern: str, subject: str) -> bool:
    """True when every subject matching `subject` also matches `pattern`."""
    tp, ts = pattern.split("."), subject.split(".")
    for i, p in enumerate(tp):
        if p == ">":
            return len(ts) > i
        if i >= len(ts) or (p != "*" and p != ts[i]):
            return False
    return len(tp) == len(ts)


async def _all_streams(js: Any) -> list[Any]:
    out: list[Any] = []
    while page := await js.streams_info(len(out)):
        out += page
    return out


async def ensure_stream(js: Any) -> None:
    """Create our stream when missing, use an existing one that covers the filters, refuse anything else."""
    session = session_filter()
    for info in await _all_streams(js):
        cfg = info.config
        if any(overlaps(s, session) for s in cfg.subjects or []) and not 0 < (cfg.max_age or 0) <= TRANSCRIPT_MAX_AGE_S:
            raise DurableStreamError(
                f"JetStream stream {cfg.name} captures session subjects with max_age {cfg.max_age or 0:.0f}s; "
                f"the limit is {TRANSCRIPT_MAX_AGE_S}s (a recalled transcript must not outlive it)"
            )
    filters = durable_filters()
    try:
        cfg = (await js.stream_info(STREAM)).config
    except NotFoundError:
        await js.add_stream(StreamConfig(
            name=STREAM, subjects=filters, retention=RetentionPolicy.LIMITS, storage=StorageType.FILE,
            max_age=MAX_AGE_S, max_bytes=MAX_BYTES, discard=DiscardPolicy.OLD,
            duplicate_window=DUPLICATE_WINDOW_S, num_replicas=1,
        ))
        return
    if not all(any(covers(s, f) for s in cfg.subjects or []) for f in filters):
        raise DurableStreamError(f"JetStream stream {STREAM} exists but does not cover the durable job event subjects")


Handler = Callable[[str, dict], Awaitable[None]]


class DurableConsumer:
    """Pulls from the durable consumer; a handler that returns acks the message, one that raises gets it again."""

    def __init__(self, js: Any, handler: Handler):
        self._js, self._handler = js, handler
        self._task: asyncio.Task | None = None

    async def _bind(self) -> Any:
        """Stream, consumer and a pull subscription; again after an error, because a NATS whose store was lost has none of them."""
        await ensure_stream(self._js)
        await self._js.add_consumer(STREAM, ConsumerConfig(
            durable_name=CONSUMER, ack_policy=AckPolicy.EXPLICIT, ack_wait=ACK_WAIT_S,
            max_deliver=MAX_DELIVER, filter_subjects=durable_filters(),
        ))
        return await self._js.pull_subscribe(durable_filters()[0], durable=CONSUMER, stream=STREAM)

    async def start(self) -> None:
        """Raises DurableStreamError when the setup breaks a rule, so the bridge does not start."""
        self._task = asyncio.create_task(self._run(await self._bind()))

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def close(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _run(self, sub: Any) -> None:
        while True:
            try:
                if sub is None:
                    sub = await self._bind()
                msgs = await sub.fetch(10, timeout=5)
            except asyncio.TimeoutError:
                continue
            except (nats.errors.Error, DurableStreamError) as exc:  # a lost connection, stream or consumer: bind again
                log.warning("durable event fetch failed (%s)", type(exc).__name__)
                sub = None
                await asyncio.sleep(1)
                continue
            for msg in msgs:
                await self._one(msg)

    async def _one(self, msg: Any) -> None:
        try:
            payload = json.loads(msg.data)
            if isinstance(payload, dict):
                await self._handler(msg.subject, payload)
            else:
                log.warning("dropping a durable message on %s that is not a JSON object", msg.subject)
        except Exception as exc:  # noqa: BLE001 - whatever the handler raised means "deliver again"; the type only is logged
            log.warning("durable event not handled, retrying (%s)", type(exc).__name__)
            await msg.nak(delay=NAK_DELAY_S)
        else:
            await msg.ack()
