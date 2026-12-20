# Speech: transcript logic around adopted engines

Engines are adopted, not built. This package holds the logic that must not change when the engine does.

## Pieces

- `engine.py`: `SpeechEngine` (stream), `BatchSpeechEngine` (corrected pass), `EngineResult`, fakes.
- `spans.py` `ExcludedSpans`: `add(start, end, reason)`, `open(start, reason)`, `close(end)`,
  `restore(rows)`, `excluded(start, end) -> reason | None`. A segment is excluded when any part of it lies in a
  span (touching an edge does not count). A span opened with `open` counts until closed or `max_open_ms`; a saved
  row without an end, given to `restore`, has no limit. The reason is the caller's label and is not stored.
- `voices.py` `VoiceRegistry`: enrol (consent required), forget, match (score >= threshold AND margin over runner-up).
  Voice embeddings are biometric data: the production `VoiceStore` must encrypt at rest, apply a retention policy and
  implement deletion for `forget`.
- `store.py`: `SegmentStore` port plus in-memory; deterministic `segment_id(tenant, session, pass, start_ms)`;
  `last_acked_offset_ms`; host-given group names. It also saves excluded spans (times only) and takes segments back:
  `add_span`, `close_span`, `excluded_spans`, `exclude_overlapping`, `get`. `upsert` never turns an excluded row back into
  primary, and returns True only for a new or changed primary row.
- `pipeline.py` `LiveTranscriber`: interim -> ephemeral `captions` only. Final -> stored `Segment`; excluded segments are
  stored with `source="excluded"` and never published or put on the bus. Speaker from `VoiceRegistry.match`, else
  `speaker_id=None` and `voice_group_id` = engine label. Upsert makes reprocessing idempotent (no second publish when
  unchanged). A new worker resumes audio at `resume_offset_ms`. The saved spans are read for every result, so a
  span added by another worker or by the host's own transcriber applies at once.
  One transcriber serves one session; another raises `ValueError`.
- Excluding speech: the host calls `exclude(tenant, session, start_ms, end_ms, reason)`,
  `open_exclusion(tenant, session, start_ms, reason)` and `close_exclusion(tenant, session, end_ms)` on the
  transcriber, not `spans.add`/`open`/`close`, which neither save the span nor take anything back. Each saves the
  span, marks overlapping segments of both passes excluded, publishes `caption.retracted` `{start_ms, end_ms}` and,
  per segment, `segment.retracted` (the segment with empty text and `source="excluded"`, also put on the bus), and
  returns those segments. Calling again after a failure publishes again.
- A saved open span has **no end**: everything after its start is excluded from the live transcript and the
  corrected pass, and opening takes it back, until it is closed. A forgotten open span therefore empties the rest of
  both transcripts, across restarts. The host must always close what it opens. To repair a forgotten one, call
  `close_exclusion(tenant, session, end_ms)` with the time the excluded speech ended, on the session's transcriber or
  a new one, then run the corrected pass again. Live segments already excluded stay excluded. `close_exclusion` with `end_ms` at or before the start raises
  `ValueError` and the span stays open. `open_exclusion` closes an earlier open span at its own start; one that
  starts at or after it stays open. `caption.retracted` for an opening has `end_ms: null`.
- Hold: a final is stored and its offset acknowledged when it is released, and published (durable `segment` and bus) only
  after `LiveTranscriber(..., hold_s=2.0)` seconds, in order. Before publishing, the saved spans are read again: a
  segment recalled meanwhile is stored as excluded and never published. Interim captions are not held.
  `flush()` waits until every held segment is out (it does not shorten the hold); `run()` calls it when the
  results end, also on cancellation (shielded). What holds on shutdown: a final is always stored, but its offset
  is acknowledged only when it is released, so if the process dies in the hold the row stays unpublished and a
  replay of the same offset after a restart (`resume_offset_ms`) holds and publishes it again; clients
  deduplicate by `segment_id`. Call `flush()` before dropping a transcriber. If the task running the release
  is cancelled, held segments stay stored and are not published.
- A publish failure in the release is kept and raised by every later `handle_result` (before it does anything)
  and by `flush`. The held queue is dropped: those rows stay stored, unpublished and unacknowledged, and no later
  final or excluded result moves the acknowledged offset past them, so a restart (new transcriber, same store) that
  replays from `resume_offset_ms` publishes them. An excluded result that arrives while finals are held is
  acknowledged when the queue empties.
- History clear: the durable channel keeps history for late joiners. A recall that takes at least one segment calls
  `publisher.clear_history(tenant, session, "transcript")` (Centrifugo `history_remove`) before the retractions;
  none when it takes nothing. The recheck after a publish clears too; if that clear fails the exception type is logged, the retraction still
  goes out and the release does not fail. Nobody repeats the recall: the retracted text stays in Centrifugo
  history until it expires, and `segment.retracted` follows it, which clients drop. If the clear fails, the retractions are still
  published and the call then raises, so the host repeats it, which clears again. The host's `SegmentPublisher`
  must implement `clear_history`. `store.visible_segments(store, tenant, session)` gives the live rows a client
  may be shown now, for refetches.
- Never call the transcriber from inside a publish or bus callback, nor from a task such a callback spawns and
  awaits. A direct call raises `RuntimeError`; through an awaited task it deadlocks. Hand the work to a task that is
  not awaited, or to a queue.
- `captions.py` `CaptionTranslator`: finals translated only into languages with subscribers, small tier, cached by
  (text, language); interim text skipped when the budget says `pause_interim_translation`.
- `corrected.py` `CorrectedPass`: batch transcribe, drop excluded spans (the injected ones and the saved ones), group by engine speaker (`vg-<label>`), match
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
- A retraction is a request to clients and consumers, not a guarantee. Clients must remove retracted segments on
  `segment.retracted` (durable) and interim captions in the range of `caption.retracted`. What someone already
  read, copied or translated stays with them; the host drops its own translations of retracted segments.
- Artifacts generated before the retraction still contain the text: the host regenerates them.
- The host's clock and the audio timeline differ: the host pads its spans.
- Over-exclusion is intended: a segment that only partly overlaps a span is dropped whole, and what
  `open_exclusion` took back stays taken back when the span is closed early.
- One lock orders results and exclusions, so interim captions wait behind stores and publishes.
- Corrected pass: rows are written and then checked against spans saved meanwhile. A reader can see them in
  between. If that step fails the corrected rows are deleted; if the delete also fails, or the process dies, they
  stay as written until the pass is run again.
- A retraction that failed is published again only if the host repeats the call. What a transcriber remembers for
  that (and an opening the store never received) is lost on restart.
- With more than one process on a session, a retraction can reach a client before the segment or interim it takes
  back. The publishing transcriber checks again afterwards and retracts after its own publish, so expect duplicates.
  It cannot do so if it dies or loses the store in between.

- With several tracks on one transcriber, finals are released in arrival order while one session offset is kept,
  so a restart after a failure can lose a slower track's held final (the same kind of gap as the per-track
  `resume_offset_ms` limit above). A second cancel of `run()` does not wait for the release.
- Remaining exposure: a refetch within the hold shows the text until its retraction arrives. The clear and the
  retractions are best effort. Another process's segment can land after a clear; the recheck clears again, unless
  that process dies first. History is cleared for the whole transcript channel, so a client that already has
  later segments must refetch them (`visible_segments`).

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
- Exclusion is by time. An engine that timestamps words outside the span lets them through.
- `history_remove` against a real Centrifugo (history enabled on the durable namespace) was not run; the request is from its docs and tested with a mock transport.
