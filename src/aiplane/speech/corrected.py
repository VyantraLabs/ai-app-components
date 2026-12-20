"""Corrected pass: a slower, better transcript of the whole recording, with voice groups.

Why: live captions favour latency. After the session a batch engine re-transcribes the audio;
this module drops excluded speech, clusters speakers into voice groups, names the groups it
can match to enrolled voices, and lets the secretary name the rest once per group.
"""
from __future__ import annotations

import sys
from collections import defaultdict

from pydantic import BaseModel, Field

from ..core.models import Segment
from .engine import BatchSpeechEngine, EngineResult
from .spans import ExcludedSpans
from .store import SegmentStore, segment_id
from .voices import VoiceRegistry


class TrackRecording(BaseModel):
    """One track's recording. `offset_ms` is where it starts in the session; `speaker_id` is set
    only when the track belongs to one known person. `track_key` must be the same on a re-run."""

    audio_uri: str
    track_key: str | None = None
    offset_ms: int = 0
    speaker_id: str | None = None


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
        spans: ExcludedSpans,
    ):
        self.engine = batch_engine
        self.voices = voices
        self.store = segment_store
        self.spans = spans

    async def run(
        self, tenant_id: str, session_id: str, audio_uri: str, language_hint: str | None = None
    ) -> CorrectedResult:
        """One mixed recording of the whole session."""
        return await self.run_tracks(
            tenant_id, session_id, [TrackRecording(audio_uri=audio_uri)], language_hint
        )

    async def run_tracks(
        self,
        tenant_id: str,
        session_id: str,
        recordings: list[TrackRecording],
        language_hint: str | None = None,
    ) -> CorrectedResult:
        """Replaces the corrected transcript, so pass every recording of the session at once."""
        if not recordings or len({r.track_key for r in recordings}) != len(recordings):
            raise ValueError("give at least one recording, each with its own track_key")
        by_group: dict[str, list[EngineResult]] = defaultdict(list)
        track_of: dict[str, TrackRecording] = {}
        heard: list[tuple[TrackRecording, EngineResult]] = []
        # everything is transcribed before anything is deleted
        for rec in recordings:
            if rec.speaker_id is None:
                found = await self.engine.transcribe(rec.audio_uri, language_hint)
            else:  # the speaker is known: no voice data needed
                found = await self.engine.transcribe(rec.audio_uri, language_hint, diarize=False)
            for r in found:
                r = r.model_copy(
                    update={"start_ms": r.start_ms + rec.offset_ms, "end_ms": r.end_ms + rec.offset_ms}
                )
                if r.is_final:
                    heard.append((rec, r))

        saved = await self._saved_spans(tenant_id, session_id)  # recorded by the live worker
        for rec, r in heard:
            if any(sp.excluded(r.start_ms, r.end_ms) is not None for sp in (self.spans, saved)):
                continue
            prefix = "" if rec.track_key is None else f"{rec.track_key}:"
            group = f"vg-{prefix}{r.engine_speaker or 'unlabelled'}"
            by_group[group].append(r)
            track_of[group] = rec

        names = await self.store.group_names(tenant_id, session_id)
        for group, items in by_group.items():
            embeddings = [r.speaker_embedding for r in items if r.speaker_embedding]
            if group not in names and track_of[group].speaker_id is None and embeddings:
                speaker, _ = await self.voices.match(tenant_id, _mean(embeddings))
                if speaker:
                    names[group] = speaker

        await self.store.delete_pass(tenant_id, session_id, "corrected")
        try:
            for group, items in by_group.items():
                rec = track_of[group]
                for r in items:
                    await self.store.upsert(
                        Segment(
                            segment_id=segment_id(
                                tenant_id, session_id, "corrected", r.start_ms, rec.track_key
                            ),
                            tenant_id=tenant_id,
                            session_id=session_id,
                            start_ms=r.start_ms,
                            end_ms=r.end_ms,
                            text=r.text,
                            language=language_hint or "en",
                            voice_group_id=group,
                            speaker_id=names.get(group) or rec.speaker_id,
                            confidence=r.confidence,
                            pass_="corrected",
                        )
                    )
            await self._exclude_saved(tenant_id, session_id)  # saved while we were writing
        except BaseException:
            # rows a new span covers must not stay primary: no transcript is better
            await self.store.delete_pass(tenant_id, session_id, "corrected")
            raise
        return CorrectedResult(
            segment_count=sum(map(len, by_group.values())),
            groups=sorted(by_group),
            unnamed_groups=sorted(
                g for g in by_group if g not in names and track_of[g].speaker_id is None
            ),
        )

    async def _saved_spans(self, tenant_id: str, session_id: str) -> ExcludedSpans:
        saved = ExcludedSpans()  # not self.spans, which other sessions may share
        saved.restore(await self.store.excluded_spans(tenant_id, session_id))
        return saved

    async def _exclude_saved(self, tenant_id: str, session_id: str) -> None:
        for start_ms, end_ms in await self.store.excluded_spans(tenant_id, session_id):
            await self.store.exclude_overlapping(
                tenant_id, session_id, start_ms, sys.maxsize if end_ms is None else end_ms
            )

    async def name_group(
        self, tenant_id: str, session_id: str, voice_group_id: str, speaker_id: str
    ) -> int:
        """Name a voice group once; returns how many corrected segments were updated."""
        await self.store.set_group_name(tenant_id, session_id, voice_group_id, speaker_id)
        saved = await self._saved_spans(tenant_id, session_id)
        updated = 0
        for seg in await self.store.list(tenant_id, session_id, "corrected"):
            if seg.voice_group_id == voice_group_id:
                update = {"speaker_id": speaker_id}
                if any(sp.excluded(seg.start_ms, seg.end_ms) is not None for sp in (self.spans, saved)):
                    update["source"] = "excluded"
                await self.store.upsert(seg.model_copy(update=update))
                updated += 1
        await self._exclude_saved(tenant_id, session_id)
        return updated

    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]:
        segs = await self.store.list(tenant_id, session_id, "corrected")
        return [s for s in segs if s.source != "excluded"]
