"""Live transcript pipeline: engine results -> captions, stored segments, durable publishes.

Why: excluded speech is stored (audit) but never shown or fed downstream; ids are
deterministic so a restarted worker can reprocess the same offsets without duplicates;
speaker names are only given on a confident voice match. A span often arrives after the words
it covers, so what was already stored or shown is taken back.
"""
from __future__ import annotations

import asyncio
import logging
import sys
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Protocol

from ..core import telemetry
from ..core.events import session_subject
from ..core.models import Segment
from ..core.ports import EventBus
from .engine import EngineResult, SpeechEngine, StreamHandle
from .spans import ExcludedSpans
from .store import SegmentStore, segment_id
from .voices import VoiceRegistry

log = logging.getLogger(__name__)


class SegmentPublisher(Protocol):
    async def publish_durable(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...
    async def publish_ephemeral(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...
    async def clear_history(self, tenant_id: str, session_id: str, suffix: str) -> None:
        """Drop the stored history of the durable channel."""
        ...


class LiveTranscriber:
    """One per session: it holds that session's excluded spans.

    A final is stored and its offset acknowledged when it is released, and published only after `hold_s`,
    so a span found meanwhile stops it. `flush` waits for the held ones; `run` calls it. If the
    task running the release is cancelled, held segments stay stored but unpublished.
    """

    def __init__(
        self,
        engine: SpeechEngine,
        spans: ExcludedSpans,
        voices: VoiceRegistry,
        segment_store: SegmentStore,
        publish: SegmentPublisher,
        bus: EventBus,
        *,
        hold_s: float = 2.0,
    ):
        self.engine = engine
        self.spans = spans
        self.voices = voices
        self.store = segment_store
        self.publish = publish
        self.bus = bus
        self.hold_s = hold_s
        self._held: deque[tuple[float, Segment]] = deque()
        self._release: asyncio.Task[None] | None = None
        self._release_failure: Exception | None = None  # sticky: the offset must not pass the failed final
        self._pending_ack = 0
        # results and exclusions take turns, so nothing is published after its retraction
        self._lock = asyncio.Lock()
        self._holder: asyncio.Task[Any] | None = None
        self._session: tuple[str, str] | None = None
        self._unsaved_start: int | None = None  # an open span the store does not have yet
        self._owed_start: int | None = None  # a recall that has not succeeded yet, for retries

    @asynccontextmanager
    async def _turn(self, tenant_id: str, session_id: str) -> AsyncIterator[None]:
        if self._holder is asyncio.current_task():
            raise RuntimeError("do not call the transcriber from inside its own publish callback")
        async with self._lock:
            if self._session not in (None, (tenant_id, session_id)):
                raise ValueError("this transcriber already serves another session")
            self._session = (tenant_id, session_id)
            self._holder = asyncio.current_task()
            try:
                yield
            finally:
                self._holder = None

    async def _excluded(self, tenant_id: str, session_id: str, start_ms: int, end_ms: int) -> bool:
        """Read from the store every time: another worker or the host API may have added a span."""
        if self.spans.excluded(start_ms, end_ms) is not None:
            return True
        rows = await self.store.excluded_spans(tenant_id, session_id)
        if self._unsaved_start is not None:
            rows.append((self._unsaved_start, None))
        saved = ExcludedSpans()
        saved.restore(rows)
        return saved.excluded(start_ms, end_ms) is not None

    async def _open_starts(self, tenant_id: str, session_id: str) -> list[int]:
        rows = await self.store.excluded_spans(tenant_id, session_id)
        return [start for start, end in rows if end is None]

    async def exclude(
        self, tenant_id: str, session_id: str, start_ms: int, end_ms: int, reason: str
    ) -> list[Segment]:
        """A span whose end is known. Returns the segments taken back."""
        async with self._turn(tenant_id, session_id):
            if end_ms <= start_ms:
                return []
            self.spans.add(start_ms, end_ms, reason)
            await self.store.add_span(tenant_id, session_id, start_ms, end_ms)
            return await self._recall(tenant_id, session_id, start_ms, end_ms)

    async def open_exclusion(
        self, tenant_id: str, session_id: str, start_ms: int, reason: str
    ) -> list[Segment]:
        """A span with no end until `close_exclusion`. An earlier open span is closed here;
        one starting at or after `start_ms` stays open. The reason is not stored."""
        async with self._turn(tenant_id, session_id):
            pending = [s for s in (self._unsaved_start, start_ms) if s is not None]
            self._unsaved_start = min(pending)  # excluded from here on, even if saving fails
            saved = await self._open_starts(tenant_id, session_id)
            owed = [s for s in (self._owed_start, self._unsaved_start) if s is not None]
            self._owed_start = first = min(owed + saved)
            if saved and max(saved) < start_ms:
                await self.store.close_span(tenant_id, session_id, start_ms)
            await self.store.add_span(tenant_id, session_id, self._unsaved_start, None)
            self._unsaved_start = None
            taken = await self._recall(tenant_id, session_id, first, None)
            self._owed_start = None
            return taken

    async def close_exclusion(self, tenant_id: str, session_id: str, end_ms: int) -> list[Segment]:
        """End the open span. `end_ms` at or before its start raises and leaves it open."""
        async with self._turn(tenant_id, session_id):
            saved = await self._open_starts(tenant_id, session_id)
            known = [s for s in (self._owed_start, self._unsaved_start) if s is not None] + saved
            if not known:
                return []
            if end_ms <= max(known):
                raise ValueError("end_ms must be after the start of the open span")
            self._owed_start = first = min(known)
            if self._unsaved_start is not None:
                await self.store.add_span(tenant_id, session_id, self._unsaved_start, end_ms)
                self._unsaved_start = None
            if saved:
                await self.store.close_span(tenant_id, session_id, end_ms)
            taken = await self._recall(tenant_id, session_id, first, end_ms)
            self._owed_start = None
            return taken

    async def _recall(
        self, tenant_id: str, session_id: str, start_ms: int, end_ms: int | None
    ) -> list[Segment]:
        """`end_ms` None: everything after `start_ms`."""
        taken = await self.store.exclude_overlapping(
            tenant_id, session_id, start_ms, sys.maxsize if end_ms is None else end_ms
        )
        target = {"session_id": session_id}
        telemetry.audit("speech.span_excluded", tenant_id=tenant_id, target=target, attributes={"segments_affected": len(taken)})
        if taken:
            telemetry.audit("speech.segments_retracted", tenant_id=tenant_id, target=target, attributes={"count": len(taken)})
        clear_failure = await self._clear_history(tenant_id, session_id) if taken else None
        await self.publish.publish_ephemeral(
            tenant_id, session_id, "captions", "caption.retracted", {"start_ms": start_ms, "end_ms": end_ms}
        )
        for seg in taken:
            await self._retract(seg)
        if clear_failure is not None:
            raise clear_failure  # the host repeats the call, which clears again
        return taken

    async def _clear_history(self, tenant_id: str, session_id: str) -> Exception | None:
        """Late joiners must not get retracted text from the channel history. Best effort."""
        try:
            await self.publish.clear_history(tenant_id, session_id, "transcript")
        except Exception as exc:  # noqa: BLE001  retractions still go out; raised after them
            return exc
        return None

    async def _retract(self, seg: Segment) -> None:
        tenant_id, session_id = seg.tenant_id, seg.session_id
        payload = seg.model_copy(update={"text": "", "source": "excluded"}).model_dump(by_alias=True)
        await self.publish.publish_durable(tenant_id, session_id, "transcript", "segment.retracted", payload)
        await self.bus.publish(session_subject(tenant_id, session_id, "transcript"), payload)

    async def resume_offset_ms(self, tenant_id: str, session_id: str) -> int:
        """Where a new worker should restart audio for this session."""
        return await self.store.last_acked_offset_ms(tenant_id, session_id)

    async def start(self, session_id: str, language_hint: str | None = None) -> StreamHandle:
        return await self.engine.start_stream(session_id, language_hint)

    async def run(
        self,
        tenant_id: str,
        session_id: str,
        handle: StreamHandle,
        language: str = "en",
        *,
        track: str | None = None,
        speaker_id: str | None = None,
    ) -> None:
        """Consume engine results until the stream ends, then close it."""
        try:
            async for result in self.engine.results(handle):
                await self.handle_result(
                    tenant_id, session_id, result, language, track=track, speaker_id=speaker_id
                )
        finally:
            try:
                await asyncio.shield(self.flush())  # one cancel of run() does not cut the release short; a second one does
            finally:
                await self.engine.close(handle)

    async def handle_result(
        self,
        tenant_id: str,
        session_id: str,
        result: EngineResult,
        language: str = "en",
        *,
        track: str | None = None,
        speaker_id: str | None = None,
    ) -> Segment | None:
        """`track` separates concurrent streams; `speaker_id` is the known owner of the track."""
        self._raise_release_failure()
        async with self._turn(tenant_id, session_id):
            return await self._handle(tenant_id, session_id, result, language, track, speaker_id)

    async def _handle(
        self,
        tenant_id: str,
        session_id: str,
        result: EngineResult,
        language: str,
        track: str | None,
        speaker_id: str | None,
    ) -> Segment | None:
        group = result.engine_speaker
        if track is not None and group is not None:
            group = f"{track}:{group}"  # engine labels are only unique within one stream
        excluded = await self._excluded(tenant_id, session_id, result.start_ms, result.end_ms)
        if not result.is_final:
            if not excluded:
                span = {"start_ms": result.start_ms, "end_ms": result.end_ms}
                try:
                    await self.publish.publish_ephemeral(
                        tenant_id,
                        session_id,
                        "captions",
                        "caption.interim",
                        {"text": result.text, **span, "voice_group_id": group},
                    )
                finally:  # another process may have excluded it while it was on the wire
                    if await self._excluded(tenant_id, session_id, result.start_ms, result.end_ms):
                        await self.publish.publish_ephemeral(
                            tenant_id, session_id, "captions", "caption.retracted", span
                        )
            return None

        if speaker_id is None and result.speaker_embedding and not excluded:
            speaker_id, _ = await self.voices.match(tenant_id, result.speaker_embedding)
        seg = Segment(
            segment_id=segment_id(tenant_id, session_id, "live", result.start_ms, track),
            tenant_id=tenant_id,
            session_id=session_id,
            start_ms=result.start_ms,
            end_ms=result.end_ms,
            text=result.text,
            language=language,
            voice_group_id=group,
            speaker_id=speaker_id,
            confidence=result.confidence,
            pass_="live",
            source="excluded" if excluded else "primary",
        )
        changed = await self.store.upsert(seg)
        # asked again now the row exists: a span saved before this stops the publish,
        # one saved after it finds the row to take back
        if not excluded and await self._excluded(tenant_id, session_id, seg.start_ms, seg.end_ms):
            seg = seg.model_copy(update={"source": "excluded"})
            await self.store.upsert(seg)
        elif not excluded:
            if not changed:  # unchanged, or the store kept an earlier exclusion
                seg = await self.store.get(tenant_id, session_id, seg.segment_id)
            # a held final is acknowledged when released; a replay of one not acknowledged yet
            # (the worker died in the hold) is held again, so it is published after a restart
            replay = not changed and result.end_ms > await self.store.last_acked_offset_ms(tenant_id, session_id)
            already_held = any(h.segment_id == seg.segment_id for _, h in self._held)
            if seg.source == "primary" and (changed or (replay and not already_held)):
                self._held.append((asyncio.get_running_loop().time() + self.hold_s, seg))
                self._ensure_release()
            if seg.source == "primary" and (changed or replay):
                return seg
        if self._held:  # acknowledged once the held finals before it are out
            self._pending_ack = max(self._pending_ack, result.end_ms)
        else:
            await self._ack(tenant_id, session_id, result.end_ms)
        return seg

    async def _ack(self, tenant_id: str, session_id: str, offset_ms: int) -> None:
        if self._release_failure is None:
            await self.store.ack_offset(tenant_id, session_id, offset_ms)

    def _ensure_release(self) -> None:
        if self._held and (self._release is None or self._release.done()):
            self._release = asyncio.create_task(self._release_held())

    def _raise_release_failure(self) -> None:
        if self._release_failure is not None:
            raise self._release_failure
        self._ensure_release()

    async def flush(self) -> None:
        """Wait until every held segment is published (the hold is not cut short), then raise a
        failure of the release, if any. The failed segment stays stored, unpublished."""
        if self._holder is asyncio.current_task():
            raise RuntimeError("do not call the transcriber from inside its own publish callback")
        while True:
            self._raise_release_failure()
            if self._release is None or self._release.done():
                return
            await asyncio.wait([self._release])

    async def _release_held(self) -> None:
        while self._held:
            due, seg = self._held[0]
            await asyncio.sleep(max(0.0, due - asyncio.get_running_loop().time()))
            try:
                async with self._turn(seg.tenant_id, seg.session_id):
                    await self._publish_held(seg)
            except Exception as exc:  # noqa: BLE001  raised by every later result and flush
                # the rows stay stored and unacknowledged, so a restart replays them
                self._release_failure = exc
                self._held.clear()
                return
            self._held.popleft()
        if self._pending_ack and self._session is not None:
            offset, self._pending_ack = self._pending_ack, 0
            await self._ack(*self._session, offset)

    async def _publish_held(self, seg: Segment) -> None:
        tenant_id, session_id = seg.tenant_id, seg.session_id
        if await self._excluded(tenant_id, session_id, seg.start_ms, seg.end_ms):
            await self.store.upsert(seg.model_copy(update={"source": "excluded"}))
            await self._ack(tenant_id, session_id, seg.end_ms)
            return
        payload = seg.model_dump(by_alias=True)
        try:
            await self.publish.publish_durable(tenant_id, session_id, "transcript", "segment", payload)
            await self.bus.publish(session_subject(tenant_id, session_id, "transcript"), payload)
        finally:
            # another process may have excluded it meanwhile, and its retraction
            # may have gone out before our text did
            if await self._excluded(tenant_id, session_id, seg.start_ms, seg.end_ms):
                seg = seg.model_copy(update={"source": "excluded"})
                await self.store.upsert(seg)
                clear_failure = await self._clear_history(tenant_id, session_id)
                if clear_failure is not None:  # the text stays in history until the host repeats the recall
                    log.warning("history clear failed after publish: %s", type(clear_failure).__name__)
                await self._retract(seg)
        await self._ack(tenant_id, session_id, seg.end_ms)
