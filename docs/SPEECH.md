# Speech: transcript logic around adopted engines

Engines are adopted, not built. This package holds the logic that must not change when the engine does.

## Pieces

- `engine.py`: `SpeechEngine` (stream), `BatchSpeechEngine` (corrected pass), `EngineResult`, fakes.
- `spans.py` `ExcludedSpans`: `add(start, end, reason)`, `open(start, reason)`, `close(end)`,
  `excluded(start, end) -> reason | None`. A segment is excluded when more than `min_overlap` (0.5) of it lies in
  spans; open spans count until closed or `max_open_ms`. The reason is the caller's label and is not stored.
- `voices.py` `VoiceRegistry`: enrol (consent required), forget, match (score >= threshold AND margin over runner-up).
  Voice embeddings are biometric data: the production `VoiceStore` must encrypt at rest, apply a retention policy and
  implement deletion for `forget`.
- `store.py`: `SegmentStore` port plus in-memory; deterministic `segment_id(tenant, session, pass, start_ms)`;
  `last_acked_offset_ms`; host-given group names.
- `pipeline.py` `LiveTranscriber`: interim -> ephemeral `captions` only. Final -> stored `Segment`; excluded segments are
  stored with `source="excluded"` and never published or put on the bus. Speaker from `VoiceRegistry.match`, else
  `speaker_id=None` and `voice_group_id` = engine label. Upsert makes reprocessing idempotent (no second publish when
  unchanged). A new worker resumes audio at `resume_offset_ms`.
- `captions.py` `CaptionTranslator`: finals translated only into languages with subscribers, small tier, cached by
  (text, language); interim text skipped when the budget says `pause_interim_translation`.
- `corrected.py` `CorrectedPass`: batch transcribe, drop excluded spans, group by engine speaker (`vg-<label>`), match
  each group's mean embedding, write `pass="corrected"` segments, return unnamed groups; `name_group` names a group
  once for all its segments (and re-runs); `corrected_segments` is the `TranscriptSource`-compatible read.

## Adapters still to write (adapters_todo)

Nothing below is implemented or verified; no engine is installed. Check each engine's current docs before writing.

1. WhisperLiveKit (self-hosted streaming): implement `SpeechEngine`. Map its streaming output to `EngineResult`
   (confirm whether it exposes interim vs final, word timings and speaker labels). Offsets: pass `offset_ms` through
   so restarts line up with `last_acked_offset_ms`. If it gives no speaker embeddings, leave `speaker_embedding=None`
   (names then come from the corrected pass only).
2. LiveKit Agents STT plugin (cloud STT): implement `SpeechEngine` around the plugin's streaming interface running in
   a LiveKit agent worker; map interim/final events to `is_final`, and confidence if provided. Diarisation support
   varies by provider; confirm per plugin.
3. WhisperX (corrected pass): implement `BatchSpeechEngine.transcribe(audio_uri, language_hint)`: fetch audio from the
   URI, run transcription, alignment and diarisation, return `EngineResult`s with `engine_speaker` labels and, if
   available, a per-segment speaker embedding.

## Unverified

Everything runs against fakes only. Real engines may report timestamps relative to stream start; the adapter must
convert to session-relative milliseconds.
