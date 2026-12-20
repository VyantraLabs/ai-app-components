"""Engine-independent speech interfaces. Real engines bind to these in adapters (see docs/SPEECH.md).

Why: the transcript logic (excluded speech, speaker naming, idempotent storage, resume)
must not change when the speech engine does. Fakes here drive the tests.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Protocol

from pydantic import BaseModel


class EngineResult(BaseModel):
    text: str
    start_ms: int
    end_ms: int
    is_final: bool = True
    engine_speaker: str | None = None
    speaker_embedding: list[float] | None = None
    confidence: float = 0.0


class SpeechEngineError(Exception):
    """An engine failed. The message never carries the provider's own text."""


@dataclass
class StreamHandle:
    stream_id: str
    session_id: str
    language_hint: str | None = None
    audio: list[tuple[int, bytes]] = field(default_factory=list)  # used by the fake only


class SpeechEngine(Protocol):
    async def start_stream(self, session_id: str, language_hint: str | None) -> StreamHandle: ...
    async def push_audio(self, handle: StreamHandle, pcm: bytes, offset_ms: int) -> None: ...
    def results(self, handle: StreamHandle) -> AsyncIterator[EngineResult]: ...
    async def close(self, handle: StreamHandle) -> None: ...


class BatchSpeechEngine(Protocol):
    async def transcribe(
        self, audio_uri: str, language_hint: str | None, *, diarize: bool = True
    ) -> list[EngineResult]:
        """`diarize=False`: compute no speaker labels or voice embeddings."""
        ...


class FakeSpeechEngine:
    """Yields the scripted results, then ends the stream."""

    def __init__(self, script: list[EngineResult]):
        self.script = list(script)
        self.closed: list[str] = []
        self.started: list[tuple[str, str | None]] = []

    async def start_stream(self, session_id: str, language_hint: str | None) -> StreamHandle:
        self.started.append((session_id, language_hint))
        return StreamHandle(f"stream-{len(self.started)}", session_id, language_hint)

    async def push_audio(self, handle: StreamHandle, pcm: bytes, offset_ms: int) -> None:
        handle.audio.append((offset_ms, pcm))

    async def results(self, handle: StreamHandle) -> AsyncIterator[EngineResult]:
        for item in self.script:
            yield item

    async def close(self, handle: StreamHandle) -> None:
        self.closed.append(handle.stream_id)


class FakeBatchEngine:
    def __init__(self, script: list[EngineResult]):
        self.script = list(script)
        self.calls: list[tuple[str, str | None]] = []

    async def transcribe(
        self, audio_uri: str, language_hint: str | None, *, diarize: bool = True
    ) -> list[EngineResult]:
        self.calls.append((audio_uri, language_hint))
        return list(self.script)
