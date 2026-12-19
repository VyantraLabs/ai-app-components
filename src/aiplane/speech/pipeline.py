"""Live transcript pipeline: engine results -> captions, stored segments, durable publishes.

Why: excluded speech is stored (audit) but never shown or fed downstream; ids are
deterministic so a restarted worker can reprocess the same offsets without duplicates;
speaker names are only given on a confident voice match.
"""
from __future__ import annotations

from typing import Any, Protocol

from ..core.events import session_subject
from ..core.models import Segment
from ..core.ports import EventBus
from .engine import EngineResult, SpeechEngine, StreamHandle
from .spans import ExcludedSpans
from .store import SegmentStore, segment_id
from .voices import VoiceRegistry


class SegmentPublisher(Protocol):
    async def publish_durable(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...
    async def publish_ephemeral(
        self, tenant_id: str, session_id: str, suffix: str, type: str, payload: dict[str, Any]
    ) -> None: ...


class LiveTranscriber:
    def __init__(
        self,
        engine: SpeechEngine,
        spans: ExcludedSpans,
        voices: VoiceRegistry,
        segment_store: SegmentStore,
        publish: SegmentPublisher,
        bus: EventBus,
    ):
        self.engine = engine
        self.spans = spans
        self.voices = voices
        self.store = segment_store
        self.publish = publish
        self.bus = bus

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
        group = result.engine_speaker
        if track is not None and group is not None:
            group = f"{track}:{group}"  # engine labels are only unique within one stream
        excluded = self.spans.excluded(result.start_ms, result.end_ms) is not None
        if not result.is_final:
            if not excluded:
                await self.publish.publish_ephemeral(
                    tenant_id,
                    session_id,
                    "captions",
                    "caption.interim",
                    {
                        "text": result.text,
                        "start_ms": result.start_ms,
                        "end_ms": result.end_ms,
                        "voice_group_id": group,
                    },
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
        if not excluded and changed:
            payload = seg.model_dump(by_alias=True)
            await self.publish.publish_durable(tenant_id, session_id, "transcript", "segment", payload)
            await self.bus.publish(session_subject(tenant_id, session_id, "transcript"), payload)
        await self.store.ack_offset(tenant_id, session_id, result.end_ms)
        return seg
