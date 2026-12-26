"""Interim chat text for the asker: deltas batched, numbered, and sent in order by one task.

Why a task and a queue: a slow or failing publish (Centrifugo retries for seconds) must not hold
back the model stream, and one consumer keeps the order. After the first publish failure the
rest of the turn's partials are dropped (the same for a failed membership check, repeated every
`recheck_s`: a member removed mid-turn stops receiving text within that time); the turn itself never fails because of them.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from ..core.telemetry import counter

log = logging.getLogger(__name__)


class PartialSender:
    def __init__(
        self,
        publish: Callable[[str, str, dict[str, Any]], Awaitable[None]],
        base: dict[str, Any],
        interval_s: float,
        admit: Callable[[], Awaitable[None]],
        recheck_s: float = 2.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._publish, self._base, self._interval, self._clock = publish, base, interval_s, clock
        self._admit, self._recheck_s, self._admitted_at = admit, recheck_s, float("-inf")
        self._queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        self._buffer: list[str] = []
        self._last = float("-inf")  # the first delta goes out at once: it is the first-token latency
        self._seq = 0
        self._broken = False
        self.published = 0  # text messages that went out, the done marker excluded
        self._task = asyncio.create_task(self._drain())

    async def add(self, delta: str) -> None:
        self._buffer.append(delta)
        if self._clock() - self._last >= self._interval:
            self._flush()

    async def finish(self, *, failed: bool = False, timeout_s: float = 2.0) -> None:
        """Send what is buffered, then the `done` marker (`failed`: the client must discard the text).
        Waits at most `timeout_s` for the publisher; what is still queued then is dropped, because
        a slow Centrifugo must not hold the turn (or its cancellation) up."""
        self._flush()
        self._put({"text": "", "done": True, **({"failed": True} if failed else {})})
        self._queue.put_nowait(None)
        try:
            await asyncio.wait_for(self._task, timeout_s)  # on timeout it cancels the drain task
        except TimeoutError:
            log.warning("chat partials dropped at the end of the turn (publisher too slow)")

    def _flush(self) -> None:
        if self._buffer:
            self._put({"text": "".join(self._buffer), "done": False})
            self._buffer.clear()
        self._last = self._clock()

    def _put(self, body: dict[str, Any]) -> None:
        self._queue.put_nowait({**self._base, **body, "seq": self._seq})
        self._seq += 1

    async def _drain(self) -> None:
        while (payload := await self._queue.get()) is not None:
            if self._broken:
                continue
            try:
                if self._clock() - self._admitted_at >= self._recheck_s:
                    await self._admit()  # still a member? it raises when not, which stops the partials
                    self._admitted_at = self._clock()
                await self._publish("user_ephemeral", "chat.partial", payload)
                self.published += not payload["done"]
            except Exception as exc:  # noqa: BLE001  partials are best effort; the class name only, ids and text stay out of the log
                self._broken = True
                counter("aiplane.chat.partial_failures").add(1)
                log.warning("chat partials stopped (%s)", type(exc).__name__)
