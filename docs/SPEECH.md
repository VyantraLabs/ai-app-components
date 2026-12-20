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

## Adapters

Extras: `aiplane[livekit]` (ingest and STT), `aiplane[whisperx]` (corrected pass). Imports are lazy.

- `livekit_ingest.py` `LiveKitIngest(transcriber, tenant_id=, session_id=, session_start=, speaker_for=)`,
  then `connect(url, token)` and `stop()`. Each subscribed audio track is one engine stream of 16 kHz mono
  PCM16, resampled by `rtc.AudioStream`. Only audio is subscribed. A track that fails is logged and listed in
  `failures` (sid -> exception type); the others carry on. `failures["room"]` means the room was lost or the
  worker moved without `stop()`; `failures["stop"]` means `stop()` gave up after `drain_timeout` (30 s), so last
  results may be missing. The host must watch `failures`.
- `livekit_stt.py` `LiveKitSttEngine(stt)`: any streaming `livekit.agents.stt.STT` plugin. Do not wrap a
  plugin in anything that hides its timestamps: a final without them raises, because excluded spans could
  not be applied.
  Outside a LiveKit agent worker, pass the plugin its own `http_session` or run inside
  `livekit.agents.utils.http_context.open()`.
- `whisperx_engine.py` `WhisperXEngine(resolve_audio, hf_token=)`: `resolve_audio(uri)` is async and returns
  a local file (ffmpeg must be installed). A language without an alignment model fails the pass. Segments that
  could not be aligned are dropped (only the count is logged), so some speech can be missing. It sets
  `PYANNOTE_METRICS_ENABLED=false` unless the host set it.
- `CorrectedPass.run_tracks(tenant, session, [TrackRecording(audio_uri, track_key, offset_ms, speaker_id)])`
  replaces the whole corrected transcript. Producing the per-track recordings is the host's job.

Times are milliseconds after `session_start` (epoch seconds). Give a restarted worker the same value.
A live track is not replayed after a restart, so `resume_offset_ms` (the latest end over all tracks) is not
a per-track position.

## Speaker identity

`speaker_for(identity)` is consulted only for a standard participant's microphone track; screen-share audio
and agent, egress, ingress, SIP and forwarded participants get no identity (a forwarded identity was issued for
another room). Name, metadata and attributes are never read.

The live path does no voice matching with `LiveKitSttEngine`, which supplies no voice embeddings: on a room
track, names come only from the corrected pass.
An identified track is not voice-matched, and naming by identity never enrols a voice. A name given with
`name_group` overrides identity in the corrected pass.

A LiveKit identity is only as trustworthy as whoever issues the tokens. The host must:

- mint join tokens server-side, only for the authenticated user, with `identity` set to that user's id;
- use a short TTL, and one room per tenant and session, never reused;
- not grant `can_update_own_metadata`, and not base any trust on participant metadata;
- never let a client choose its token's participant kind;
- return `None` from `speaker_for` for shared room devices, so diarization and voice matching apply;
- give the ingest worker a subscribe-only token: `VideoGrants(room_join=True, room=..., can_subscribe=True,
  can_publish=False, can_publish_data=False, hidden=True)` (`livekit-api` defaults publishing to true).

The track source is declared by the publishing client, so identity says whose connection sent the audio, not
who spoke into it.

## Limits

- There is no WhisperLiveKit binding, on purpose: live STT goes through LiveKit Agents plugins.
- A caption or segment published before its excluded span was opened is not recalled.

## Unverified

Read from source, not run against services: `livekit` 1.2.1, `livekit-agents` 1.9.6, `livekit-api` 2.0.1,
`whisperx` 3.8.6 (not installed), `pyannote.audio` 4.2.0 (telemetry switch only).

- No LiveKit server: connect, room events and their order, resubscribe after reconnect, and whether a muted
  track stops delivering frames or delivers silence. Only `rtc.AudioStream` resampling ran for real, on a
  local track.
- No STT provider: whether a plugin timestamps finals and labels speakers. While a track is muted a provider
  may hold its last final until audio resumes or the stream closes.
- LiveKit's native layer and the STT plugins do their own logging; that they never log a token or key has
  not been checked.
- No WhisperX run: model loading, accuracy, memory use, and embedding compatibility. Enrolled voice prints
  must come from the same embedding model as the diarizer, or matching is meaningless.
- Excluded speech is dropped per segment (more than half inside a span). A short excluded phrase that an
  engine merges into a longer segment stays in.
