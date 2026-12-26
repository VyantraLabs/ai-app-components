"""`SpeechEngine` over a streaming LiveKit Agents STT (the cloud STT plugins).

Why one plugin stream per run of contiguous audio: the plugin reports times from the first frame
of its stream, and after a reconnect from wall-clock time. Both agree only while audio is
contiguous, so a gap in the pushed offsets starts a new stream with its own base offset.
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

from ..core import telemetry
from .engine import EngineResult, SpeechEngineError, StreamHandle

GAP_MS = 100


@dataclass
class _Run:
    stream: Any
    base_ms: int
    end_ms: float


@dataclass
class _Handle(StreamHandle):
    runs: asyncio.Queue[_Run | None] = field(default_factory=asyncio.Queue)
    current: _Run | None = None
    closed: bool = False


def _failed(exc: Exception) -> SpeechEngineError:
    # type only: a provider message can carry the API key or a signed URL
    telemetry.counter("aiplane.speech.engine_failures").add(1, {"engine": "livekit", "error": type(exc).__name__})
    return SpeechEngineError(f"speech-to-text failed: {type(exc).__name__}")


def _end_input(run: _Run | None) -> None:
    if run is not None:
        # a stream that already failed refuses input; results() reports why
        with contextlib.suppress(RuntimeError):
            run.stream.end_input()


class LiveKitSttEngine:
    """`stt` is a `livekit.agents.stt.STT` that streams. It must timestamp its final transcripts:
    without times, excluded spans could not be applied, so such a final raises."""

    def __init__(self, stt: Any):
        if not stt.capabilities.streaming:
            raise ValueError("a streaming STT is required")
        self.stt = stt
        self._ids = itertools.count(1)

    async def start_stream(self, session_id: str, language_hint: str | None) -> StreamHandle:
        return _Handle(f"livekit-{next(self._ids)}", session_id, language_hint)

    async def push_audio(self, handle: StreamHandle, pcm: bytes, offset_ms: int) -> None:
        """`pcm` is 16 kHz mono PCM16."""
        from livekit import rtc

        assert isinstance(handle, _Handle)
        if handle.closed:
            raise SpeechEngineError("the stream is closed")
        samples = len(pcm) // 2
        try:
            run = handle.current
            if run is None or offset_ms - run.end_ms > GAP_MS:
                _end_input(run)
                hint = {"language": handle.language_hint} if handle.language_hint else {}
                run = handle.current = _Run(self.stt.stream(**hint), offset_ms, offset_ms)
                handle.runs.put_nowait(run)
            run.stream.push_frame(rtc.AudioFrame(pcm, 16_000, 1, samples))
        except Exception as exc:  # noqa: BLE001 - reported by type, never by message
            raise _failed(exc) from None
        run.end_ms = offset_ms + samples / 16

    async def results(self, handle: StreamHandle) -> AsyncIterator[EngineResult]:
        assert isinstance(handle, _Handle)
        try:
            while (run := await handle.runs.get()) is not None:
                try:
                    async for event in run.stream:
                        if result := self._map(event, run.base_ms):
                            yield result
                except SpeechEngineError:
                    raise
                except Exception as exc:  # noqa: BLE001 - reported by type, never by message
                    raise _failed(exc) from None
                finally:
                    await run.stream.aclose()
        finally:
            # nothing reads this handle any more: refuse audio and drop the runs behind a failure
            handle.closed = True
            while not handle.runs.empty():
                if queued := handle.runs.get_nowait():
                    await queued.stream.aclose()

    async def close(self, handle: StreamHandle) -> None:
        assert isinstance(handle, _Handle)
        if not handle.closed:
            handle.closed = True
            _end_input(handle.current)
            handle.runs.put_nowait(None)

    def _map(self, event: Any, base_ms: int) -> EngineResult | None:
        from livekit.agents.stt import SpeechEventType as Type

        final = event.type == Type.FINAL_TRANSCRIPT
        if not final and event.type not in (Type.INTERIM_TRANSCRIPT, Type.PREFLIGHT_TRANSCRIPT):
            return None
        data = event.alternatives[0] if event.alternatives else None
        if data is None or not data.text.strip():
            return None
        if not data.end_time:
            if final:
                raise SpeechEngineError("the STT returned a final transcript without timestamps")
            return None
        return EngineResult(
            text=data.text,
            start_ms=base_ms + round(data.start_time * 1000),
            end_ms=base_ms + round(data.end_time * 1000),
            is_final=final,
            engine_speaker=data.speaker_id,
            confidence=data.confidence,
        )
