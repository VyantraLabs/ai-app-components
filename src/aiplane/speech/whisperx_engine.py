"""`BatchSpeechEngine` over WhisperX: transcribe, align, diarize, speaker embeddings.

Why the host resolves the URI: whisperx hands its argument to ffmpeg, which would open any URL or
protocol string. Only an existing local file gets through. Failures report the exception type
only, so the Hugging Face token and signed URLs stay out of messages.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from ..core import telemetry
from .engine import EngineResult, SpeechEngineError

log = logging.getLogger(__name__)


class WhisperXEngine:
    def __init__(
        self,
        resolve_audio: Callable[[str], Awaitable[str]],
        *,
        hf_token: str,
        model: str = "large-v2",
        device: str = "cpu",
        compute_type: str = "default",
        batch_size: int = 16,
    ):
        self.resolve_audio = resolve_audio
        self._hf_token = hf_token
        self.model = model
        self.device = device
        self.compute_type = compute_type
        self.batch_size = batch_size
        self._models: dict[str, Any] = {}
        self._lock = asyncio.Lock()  # one recording at a time on the shared models

    async def transcribe(
        self, audio_uri: str, language_hint: str | None, *, diarize: bool = True
    ) -> list[EngineResult]:
        try:
            path = Path(await self.resolve_audio(audio_uri))
            if not path.is_file():
                raise SpeechEngineError("the audio resolver did not return a local file")
            async with self._lock:
                return await asyncio.to_thread(self._run, str(path.resolve()), language_hint, diarize)
        except SpeechEngineError as exc:
            telemetry.counter("aiplane.speech.engine_failures").add(1, {"engine": "whisperx", "error": type(exc).__name__})
            raise
        except Exception as exc:  # noqa: BLE001 - reported by type, never by message
            telemetry.counter("aiplane.speech.engine_failures").add(1, {"engine": "whisperx", "error": type(exc).__name__})
            raise SpeechEngineError(f"batch transcription failed: {type(exc).__name__}") from None

    def _load(self, key: str, load: Callable[[], Any]) -> Any:
        if key not in self._models:
            self._models[key] = load()
        return self._models[key]

    def _run(self, path: str, language_hint: str | None, diarize: bool) -> list[EngineResult]:
        # pyannote sends usage telemetry unless told not to; a host's explicit setting wins
        os.environ.setdefault("PYANNOTE_METRICS_ENABLED", "false")
        import whisperx

        audio = whisperx.load_audio(path)
        asr = self._load(
            "asr", lambda: whisperx.load_model(self.model, self.device, compute_type=self.compute_type)
        )
        raw = asr.transcribe(audio, batch_size=self.batch_size, language=language_hint)
        language = raw["language"]
        align_model, metadata = self._load(
            f"align:{language}",
            lambda: whisperx.load_align_model(language_code=language, device=self.device),
        )
        # its warnings quote the transcript
        aligner = logging.getLogger("whisperx.alignment")
        level = aligner.level
        aligner.setLevel(logging.ERROR)
        try:
            result = whisperx.align(raw["segments"], align_model, metadata, audio, self.device)
        finally:
            aligner.setLevel(level)
        # What could not be aligned comes back as the whole ~30 s chunk with no timed word.
        # Excluded speech would hide inside it, so it is dropped.
        timed = [s for s in result["segments"] if any("start" in w for w in s.get("words", []))]
        if dropped := len(result["segments"]) - len(timed):
            log.warning("dropped %d unaligned transcript segments", dropped)
        result["segments"] = timed
        embeddings: dict[str, list[float]] = {}
        if diarize:
            from whisperx.diarize import DiarizationPipeline

            pipeline = self._load(
                "diarize", lambda: DiarizationPipeline(token=self._hf_token, device=self.device)
            )
            turns, found = pipeline(audio, return_embeddings=True)
            result = whisperx.assign_word_speakers(turns, result)
            # NaN passes every threshold comparison and would name the wrong person
            embeddings = {k: v for k, v in (found or {}).items() if all(map(math.isfinite, v))}
        out = []
        for seg in result["segments"]:
            scores = [w["score"] for w in seg.get("words", []) if "score" in w]
            speaker = seg.get("speaker")
            out.append(
                EngineResult(
                    text=seg["text"].strip(),
                    start_ms=round(seg["start"] * 1000),
                    end_ms=round(seg["end"] * 1000),
                    engine_speaker=speaker,
                    speaker_embedding=embeddings.get(speaker),
                    confidence=float(sum(scores) / len(scores)) if scores else 0.0,
                )
            )
        return out
