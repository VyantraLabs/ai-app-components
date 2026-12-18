"""Corrected pass: a slower, better transcript of the whole recording, with voice groups.

Why: live captions favour latency. After the meeting a batch engine re-transcribes the audio;
this module drops assistant speech, clusters speakers into voice groups, names the groups it
can match to enrolled voices, and lets the secretary name the rest once per group.
"""
from __future__ import annotations

from collections import defaultdict

from pydantic import BaseModel, Field

from ..core.models import Segment
from .engine import BatchSpeechEngine, EngineResult
from .spans import AssistantSpans
from .store import SegmentStore, segment_id
from .voices import VoiceRegistry


class CorrectedResult(BaseModel):
    segment_count: int
    groups: list[str] = Field(default_factory=list)
    unnamed_groups: list[str] = Field(default_factory=list)


def _mean(vectors: list[list[float]]) -> list[float]:
    return [sum(col) / len(vectors) for col in zip(*vectors, strict=True)]


class CorrectedPass:
    def __init__(
        self,
        batch_engine: BatchSpeechEngine,
        voices: VoiceRegistry,
        segment_store: SegmentStore,
        spans: AssistantSpans,
    ):
        self.engine = batch_engine
        self.voices = voices
        self.store = segment_store
        self.spans = spans

    async def run(
        self, tenant_id: str, session_id: str, audio_uri: str, language_hint: str | None = None
    ) -> CorrectedResult:
        results = [
            r
            for r in await self.engine.transcribe(audio_uri, language_hint)
            if r.is_final and not self.spans.is_assistant(r.start_ms, r.end_ms)
        ]
        by_group: dict[str, list[EngineResult]] = defaultdict(list)
        for r in results:
            by_group[f"vg-{r.engine_speaker or 'unlabelled'}"].append(r)

        names = await self.store.group_names(tenant_id, session_id)
        for group, items in by_group.items():
            embeddings = [r.speaker_embedding for r in items if r.speaker_embedding]
            if group not in names and embeddings:
                speaker, _ = await self.voices.match(tenant_id, _mean(embeddings))
                if speaker:
                    names[group] = speaker

        await self.store.delete_pass(tenant_id, session_id, "corrected")
        for group, items in by_group.items():
            for r in items:
                await self.store.upsert(
                    Segment(
                        segment_id=segment_id(tenant_id, session_id, "corrected", r.start_ms),
                        tenant_id=tenant_id,
                        session_id=session_id,
                        start_ms=r.start_ms,
                        end_ms=r.end_ms,
                        text=r.text,
                        language=language_hint or "en",
                        voice_group_id=group,
                        speaker_id=names.get(group),
                        confidence=r.confidence,
                        pass_="corrected",
                    )
                )
        return CorrectedResult(
            segment_count=len(results),
            groups=sorted(by_group),
            unnamed_groups=sorted(g for g in by_group if g not in names),
        )

    async def name_group(
        self, tenant_id: str, session_id: str, voice_group_id: str, speaker_id: str
    ) -> int:
        """Name a voice group once; returns how many corrected segments were updated."""
        await self.store.set_group_name(tenant_id, session_id, voice_group_id, speaker_id)
        updated = 0
        for seg in await self.store.list(tenant_id, session_id, "corrected"):
            if seg.voice_group_id == voice_group_id:
                await self.store.upsert(seg.model_copy(update={"speaker_id": speaker_id}))
                updated += 1
        return updated

    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]:
        segs = await self.store.list(tenant_id, session_id, "corrected")
        return [s for s in segs if s.source != "assistant"]
