"""LiveKit room -> one speech-engine stream per subscribed audio track.

Why: a track published by one participant carries the speaker's identity, so no voice matching is
needed for it. Scope (tenant, session) and the identity mapping come from the host only; room name,
participant name, metadata and attributes are never read. The join token and URL are never logged
or put in an exception.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any

from .pipeline import LiveTranscriber

SAMPLE_RATE = 16_000
# A track that falls this far behind the clock stopped delivering (muted, network gap).
GAP_MS = 500
log = logging.getLogger(__name__)


class LiveKitIngest:
    """`speaker_for` maps a participant identity to a speaker id, or None for a shared device.
    `session_start` is in epoch seconds; segment offsets are milliseconds after it.
    `drain_timeout` bounds how long `stop()` waits for the last results."""

    def __init__(
        self,
        transcriber: LiveTranscriber,
        *,
        tenant_id: str,
        session_id: str,
        session_start: float,
        speaker_for: Callable[[str], str | None],
        language: str = "en",
        language_hint: str | None = None,
        room: Any = None,
        clock: Callable[[], float] = time.time,
        audio_stream: Callable[[Any], Any] | None = None,
        drain_timeout: float = 30.0,
    ):
        self.transcriber = transcriber
        self.tenant_id = tenant_id
        self.session_id = session_id
        self.session_start = session_start
        self.speaker_for = speaker_for
        self.language = language
        self.language_hint = language_hint
        self.room = room
        self.clock = clock
        self.drain_timeout = drain_timeout
        if audio_stream is not None:
            self._audio_stream = audio_stream
        # track sid -> exception type; "room" and "stop" for failures of the whole ingest
        self.failures: dict[str, str] = {}
        # track sid -> track, participant sid, stop
        self._active: dict[str, tuple[Any, str, asyncio.Event]] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._stopping = False

    async def connect(self, url: str, token: str) -> None:
        from livekit import rtc

        if self.room is None:
            self.room = rtc.Room()
        handlers = {
            "track_published": self._on_published,
            "track_subscribed": self._on_subscribed,
            "track_unsubscribed": self._on_unsubscribed,
            "track_unpublished": self._on_unpublished,
            "track_subscription_failed": self._on_subscription_failed,
            "participant_disconnected": self._on_participant_left,
            # a reconnect may keep the participants but drop the subscriptions
            "reconnected": self._subscribe_present,
            "disconnected": self._on_room_lost,
            # moved to another room: that audio does not belong to this tenant and session
            "moved": self._on_room_lost,
        }
        # before connecting, so tracks already in the room are not missed
        for name, handler in handlers.items():
            self.room.on(name, handler)
        try:
            # nothing is downloaded unless asked for, so video never reaches this worker
            await self.room.connect(url, token, rtc.RoomOptions(auto_subscribe=False))
        except Exception as exc:  # noqa: BLE001 - reported by type, never by message
            for name, handler in handlers.items():
                self.room.off(name, handler)
            # the SDK message can echo the URL or token
            raise ConnectionError(f"could not connect to the room ({type(exc).__name__})") from None
        self._subscribe_present()

    def _subscribe_present(self) -> None:
        for participant in self.room.remote_participants.values():
            for publication in participant.track_publications.values():
                self._on_published(publication, participant)

    async def stop(self) -> None:
        """Close every stream, wait for their last results, then leave the room."""
        self._close_all()
        try:
            if self._tasks:
                _, hung = await asyncio.wait(self._tasks, timeout=self.drain_timeout)
                if hung:
                    self.failures["stop"] = "TimeoutError"
                    log.error("%d audio tracks did not drain (tenant %s session %s)",
                              len(hung), self.tenant_id, self.session_id)
                    for task in hung:
                        task.cancel()
                    await asyncio.wait(hung, timeout=1)
        finally:
            if self.room is not None:
                await self.room.disconnect()

    def _on_published(self, publication: Any, participant: Any) -> None:
        from livekit import rtc

        if not self._stopping and publication.kind == rtc.TrackKind.KIND_AUDIO:
            publication.set_subscribed(True)

    def _on_subscribed(self, track: Any, publication: Any, participant: Any) -> None:
        from livekit import rtc

        if self._stopping or track.kind != rtc.TrackKind.KIND_AUDIO:
            return
        sid = publication.sid
        active = self._active.get(sid)
        if active is not None:
            if active[0] is track and not active[2].is_set():
                return
            active[2].set()
        stop = asyncio.Event()
        self._active[sid] = (track, participant.sid, stop)
        task = asyncio.create_task(self._ingest(track, publication, participant, stop))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _on_unsubscribed(self, track: Any, publication: Any, participant: Any) -> None:
        self._close_track(publication.sid)

    def _on_unpublished(self, publication: Any, participant: Any) -> None:
        self._close_track(publication.sid)

    def _on_participant_left(self, participant: Any) -> None:
        # by connection sid, not identity: a rejoin has the same identity
        for sid, (_, participant_sid, _stop) in list(self._active.items()):
            if participant_sid == participant.sid:
                self._close_track(sid)

    def _on_room_lost(self, *_: Any) -> None:
        if not self._stopping:
            self.failures["room"] = "RoomLost"
            log.error("left the room without stop() (tenant %s session %s)",
                      self.tenant_id, self.session_id)
        self._close_all()

    def _close_all(self) -> None:
        self._stopping = True
        for sid in list(self._active):
            self._close_track(sid)

    def _on_subscription_failed(self, participant: Any, track_sid: str, error: Any) -> None:
        self.failures[track_sid] = "SubscriptionFailed"
        log.error("audio track %s: subscription failed (tenant %s session %s)",
                  track_sid, self.tenant_id, self.session_id)

    def _close_track(self, sid: str) -> None:
        if active := self._active.pop(sid, None):
            active[2].set()

    def _speaker(self, publication: Any, participant: Any) -> str | None:
        from livekit import rtc

        if (
            participant.kind != rtc.ParticipantKind.PARTICIPANT_KIND_STANDARD
            # forwarded from another room: its identity was issued for that room
            or rtc.ParticipantKindDetail.PARTICIPANT_KIND_DETAIL_FORWARDED in participant.kind_details
            or publication.source != rtc.TrackSource.SOURCE_MICROPHONE
        ):
            return None
        return self.speaker_for(participant.identity)

    async def _ingest(self, track: Any, publication: Any, participant: Any, stop: asyncio.Event) -> None:
        sid = publication.sid
        children: list[asyncio.Task[Any]] = []
        try:
            speaker_id = self._speaker(publication, participant)
            handle = await self.transcriber.start(self.session_id, self.language_hint)
            consume = asyncio.create_task(
                self.transcriber.run(
                    self.tenant_id, self.session_id, handle, self.language, track=sid, speaker_id=speaker_id
                )
            )
            pump = asyncio.create_task(self._pump(track, handle))
            stopped = asyncio.create_task(stop.wait())
            children = [consume, pump, stopped]
            await asyncio.wait({consume, pump, stopped}, return_when=asyncio.FIRST_COMPLETED)
            ended_early = consume.done() and not stop.is_set()
            stopped.cancel()
            pump.cancel()
            [pumped] = await asyncio.gather(pump, return_exceptions=True)
            if not consume.done():
                await self.transcriber.engine.close(handle)
            await consume
            if isinstance(pumped, Exception):
                raise pumped
            if ended_early:
                raise RuntimeError("the engine ended the stream while the track was live")
        except Exception as exc:  # noqa: BLE001 - reported by type, never by message
            # type only: engine and SDK messages may echo credentials or transcript text
            self.failures[sid] = type(exc).__name__
            log.error("audio track %s stopped: %s (tenant %s session %s)",
                      sid, type(exc).__name__, self.tenant_id, self.session_id)
        finally:
            for child in children:  # left running only when stop() gave up
                child.cancel()

    async def _pump(self, track: Any, handle: Any) -> None:
        stream = self._audio_stream(track)
        expected: float | None = None
        try:
            async for event in stream:
                frame = event.frame
                duration = frame.samples_per_channel * 1000 / frame.sample_rate
                captured = (self.clock() - self.session_start) * 1000 - duration
                # Contiguous by sample count; the clock only re-anchors after a gap.
                # shortcut: a stalled event loop reads as a gap; capture timestamps would fix that
                if expected is None or captured - expected > GAP_MS:
                    expected = max(captured, 0.0)
                await self.transcriber.engine.push_audio(handle, frame.data.tobytes(), round(expected))
                expected += duration
        finally:
            await stream.aclose()

    def _audio_stream(self, track: Any) -> Any:
        from livekit import rtc

        return rtc.AudioStream(track, sample_rate=SAMPLE_RATE, num_channels=1)
