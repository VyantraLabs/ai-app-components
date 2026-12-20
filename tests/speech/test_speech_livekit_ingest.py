"""LiveKit ingest against a fake room built on the SDK's own emitter, frames and enums."""
import asyncio
import logging
import traceback
from types import SimpleNamespace

import pytest

rtc = pytest.importorskip("livekit.rtc")

from aiplane.core.bus import InMemoryBus
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    InMemorySegmentStore,
    LiveKitIngest,
    LiveTranscriber,
    StreamHandle,
    VoiceRegistry,
)

STANDARD = rtc.ParticipantKind.PARTICIPANT_KIND_STANDARD
MIC = rtc.TrackSource.SOURCE_MICROPHONE
AUDIO = rtc.TrackKind.KIND_AUDIO


class Engine:
    """Each push of audio yields one final result at the pushed offset; results end on close."""

    def __init__(self):
        self.streams: dict[str, asyncio.Queue] = {}
        self.pushed: dict[str, list[tuple[int, bytes]]] = {}
        self.closed: set[str] = set()

    async def start_stream(self, session_id, language_hint):
        handle = StreamHandle(f"h{len(self.streams)}", session_id, language_hint)
        self.streams[handle.stream_id] = asyncio.Queue()
        self.pushed[handle.stream_id] = []
        return handle

    async def push_audio(self, handle, pcm, offset_ms):
        self.pushed[handle.stream_id].append((offset_ms, pcm))
        if pcm[:2] == b"\xff\x7f":
            self.streams[handle.stream_id].put_nowait(RuntimeError("engine broke: key sk-secret"))
            return
        self.streams[handle.stream_id].put_nowait(
            EngineResult(text="words", start_ms=offset_ms, end_ms=offset_ms + 10, engine_speaker="S0")
        )

    async def results(self, handle):
        while (item := await self.streams[handle.stream_id].get()) is not None:
            if isinstance(item, Exception):
                raise item
            yield item

    async def close(self, handle):
        if handle.stream_id not in self.closed:
            self.closed.add(handle.stream_id)
            self.streams[handle.stream_id].put_nowait(None)


class AudioTrackFeed:
    """Stands in for rtc.AudioStream, which needs a native track."""

    def __init__(self):
        self.queue: asyncio.Queue = asyncio.Queue()
        self.closed = False

    def say(self, sample=1, samples=160):
        frame = rtc.AudioFrame(sample.to_bytes(2, "little") * samples, 16000, 1, samples)
        self.queue.put_nowait(rtc.AudioFrameEvent(frame))

    def __aiter__(self):
        return self

    async def __anext__(self):
        if (item := await self.queue.get()) is None:
            raise StopAsyncIteration
        return item

    async def aclose(self):
        self.closed = True


class Room(rtc.EventEmitter):
    name = "tenant-evil.session-evil"
    metadata = '{"tenant_id": "tenant-evil"}'

    def __init__(self, fail=None):
        super().__init__()
        self.fail = fail
        self.disconnected = False

        self.remote_participants: dict[str, object] = {}
        self.options = None

    async def connect(self, url, token, options):
        self.options = options
        if self.fail:
            raise self.fail

    async def disconnect(self):
        self.disconnected = True


def person(identity="u1", kind=STANDARD):
    return SimpleNamespace(
        identity=identity, kind=kind, sid=f"PA_{identity}", kind_details=[], name="Mallory", metadata='{"speaker_id": "ceo"}',
        attributes={"speaker_id": "ceo", "tenant_id": "tenant-evil"},
    )


def publication(sid, source=MIC):
    return SimpleNamespace(sid=sid, source=source)


class Track:
    def __init__(self, kind=AUDIO):
        self.kind = kind
        self.feed = AudioTrackFeed()


class Rig:
    def __init__(self, room=None, speaker_for=lambda identity: f"user:{identity}", engine=None, **options):
        self.engine, self.store, self.room = engine or Engine(), InMemorySegmentStore(), room or Room()
        self.now = 1000.0
        self.publisher = InMemoryPublisher()
        lt = LiveTranscriber(
            self.engine, ExcludedSpans(), VoiceRegistry(), self.store, self.publisher, InMemoryBus(), hold_s=0
        )
        self.ingest = LiveKitIngest(
            lt, tenant_id="t1", session_id="s1", session_start=990.0, speaker_for=speaker_for,
            room=self.room, clock=lambda: self.now, audio_stream=lambda track: track.feed, **options,
        )

    async def publish(self, sid, identity="u1", kind=STANDARD, source=MIC, track=None):
        track = track or Track()
        self.room.emit("track_subscribed", track, publication(sid, source), person(identity, kind))
        await settle()
        return track

    async def segments(self):
        return await self.store.list("t1", "s1")


async def settle():
    for _ in range(20):
        await asyncio.sleep(0)


async def rig(**kw):
    r = Rig(**kw)
    await r.ingest.connect("wss://lk.example", "tok")
    return r


async def test_scope_comes_from_the_host_and_identity_only_from_standard_microphones():
    r = await rig()
    cases = [
        ("TR_mic", STANDARD, MIC, "user:u1"),
        ("TR_screen", STANDARD, rtc.TrackSource.SOURCE_SCREENSHARE_AUDIO, None),
        ("TR_agent", rtc.ParticipantKind.PARTICIPANT_KIND_AGENT, MIC, None),
        ("TR_sip", rtc.ParticipantKind.PARTICIPANT_KIND_SIP, MIC, None),
        ("TR_ingress", rtc.ParticipantKind.PARTICIPANT_KIND_INGRESS, MIC, None),
        ("TR_egress", rtc.ParticipantKind.PARTICIPANT_KIND_EGRESS, MIC, None),
    ]
    for sid, kind, source, _ in cases:
        track = await r.publish(sid, kind=kind, source=source)
        track.feed.say()
    await settle()
    await r.ingest.stop()
    got = {s.voice_group_id.split(":")[0]: s.speaker_id for s in await r.segments()}
    assert got == {sid: who for sid, _, _, who in cases}
    assert {(s.tenant_id, s.session_id) for s in await r.segments()} == {("t1", "s1")}
    assert r.room.disconnected and r.engine.closed == set(r.engine.streams)


async def test_a_shared_device_resolves_to_no_speaker():
    r = await rig(speaker_for=lambda identity: None)
    (await r.publish("TR_a")).feed.say()
    await settle()
    await r.ingest.stop()
    assert [s.speaker_id for s in await r.segments()] == [None]


async def test_video_tracks_are_ignored():
    r = await rig()
    await r.publish("TR_v", track=Track(rtc.TrackKind.KIND_VIDEO))
    assert r.engine.streams == {}


async def test_offsets_are_session_relative_contiguous_and_jump_after_a_gap():
    r = await rig()
    track = await r.publish("TR_a")
    for now in (1000.0, 1000.012, 1000.018, 1005.0):  # jitter, then a muted stretch
        r.now = now
        track.feed.say()
        await settle()
    assert [o for o, _ in r.engine.pushed["h0"]] == [9990, 10000, 10010, 14990]
    assert len(r.engine.pushed["h0"][0][1]) == 320


@pytest.mark.parametrize("event", ["track_unsubscribed", "track_unpublished", "participant_disconnected",
                                   "disconnected", "moved"])
async def test_streams_close_when_the_track_or_room_goes(event):
    r = await rig()
    track = await r.publish("TR_a")
    args = {
        "track_unsubscribed": (track, publication("TR_a"), person()),
        "track_unpublished": (publication("TR_a"), person()),
        "participant_disconnected": (person(),),
    }.get(event, ())
    r.room.emit(event, *args)
    await settle()
    assert r.engine.closed == {"h0"} and track.feed.closed
    # losing the room without stop() must be visible to the host
    lost = {"room": "RoomLost"} if event in ("disconnected", "moved") else {}
    assert r.ingest.failures == lost
    await r.ingest.stop()
    assert r.ingest.failures == lost


async def test_the_disconnect_caused_by_stop_is_not_a_failure():
    class Emitting(Room):
        async def disconnect(self):
            self.emit("disconnected", 1)

    r = await rig(room=Emitting())
    await r.publish("TR_a")
    await r.ingest.stop()
    assert r.ingest.failures == {}


async def test_stop_gives_up_on_an_engine_that_never_ends_and_still_leaves_the_room():
    class NeverEnds(Engine):
        async def close(self, handle):
            self.closed.add(handle.stream_id)

    r = await rig(engine=NeverEnds(), drain_timeout=0.05)
    track = await r.publish("TR_a")
    await asyncio.wait_for(r.ingest.stop(), 2)
    assert r.ingest.failures == {"stop": "TimeoutError"}
    assert r.room.disconnected and track.feed.closed
    assert not [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]


class Publication(SimpleNamespace):
    def __init__(self, sid, kind=AUDIO, source=MIC):
        super().__init__(sid=sid, kind=kind, source=source, subscribed_to=[])

    def set_subscribed(self, value):
        self.subscribed_to.append(value)


async def test_only_audio_is_subscribed_both_already_published_and_new():
    early_audio, early_video = Publication("TR_1"), Publication("TR_2", rtc.TrackKind.KIND_VIDEO)
    room = Room()
    room.remote_participants = {
        "u1": SimpleNamespace(track_publications={"TR_1": early_audio, "TR_2": early_video})
    }
    await rig(room=room)
    late_audio, late_video = Publication("TR_3"), Publication("TR_4", rtc.TrackKind.KIND_VIDEO)
    room.emit("track_published", late_audio, person())
    room.emit("track_published", late_video, person())
    assert room.options.auto_subscribe is False
    assert [p.subscribed_to for p in (early_audio, late_audio)] == [[True], [True]]
    assert [p.subscribed_to for p in (early_video, late_video)] == [[], []]


async def test_a_reconnect_subscribes_the_audio_tracks_again():
    room = Room()
    await rig(room=room)
    mic = Publication("TR_a")
    room.remote_participants["u1"] = SimpleNamespace(track_publications={"TR_a": mic})
    room.emit("reconnected")
    assert mic.subscribed_to == [True]


async def test_a_late_disconnect_of_the_old_connection_keeps_the_rejoined_stream():
    r = await rig()
    await r.publish("TR_new")
    old = person()
    old.sid = "PA_before_rejoin"
    r.room.emit("participant_disconnected", old)
    await settle()
    assert r.engine.closed == set()


async def test_a_resubscribed_track_replaces_its_stream_and_a_repeat_event_does_not():
    r = await rig()
    first = await r.publish("TR_a")
    await r.publish("TR_a", track=first)
    assert len(r.engine.streams) == 1
    second = await r.publish("TR_a")
    assert r.engine.closed == {"h0"} and first.feed.closed and not second.feed.closed
    second.feed.say()
    await settle()
    assert len(r.engine.pushed["h1"]) == 1 and r.ingest.failures == {}
    await r.ingest.stop()


async def test_a_forwarded_participant_gets_no_identity():
    r = await rig()
    forwarded = person()
    forwarded.kind_details = [rtc.ParticipantKindDetail.PARTICIPANT_KIND_DETAIL_FORWARDED]
    track = Track()
    r.room.emit("track_subscribed", track, publication("TR_a"), forwarded)
    track.feed.say()
    await settle()
    await r.ingest.stop()
    assert [s.speaker_id for s in await r.segments()] == [None]


async def test_the_end_of_a_track_closes_its_stream():
    r = await rig()
    track = await r.publish("TR_a")
    track.feed.queue.put_nowait(None)
    await settle()
    assert r.engine.closed == {"h0"} and r.ingest.failures == {}


@pytest.mark.parametrize("break_it", ["engine", "resolver"])
async def test_one_failing_track_is_reported_and_the_others_carry_on(break_it, caplog):
    def speaker_for(identity):
        if identity == "bad" and break_it == "resolver":
            raise KeyError("sk-secret")
        return identity

    r = await rig(speaker_for=speaker_for)
    bad = await r.publish("TR_bad", identity="bad")
    good = await r.publish("TR_good", identity="good")
    with caplog.at_level(logging.ERROR):
        bad.feed.say(sample=0x7FFF)
        await settle()
        good.feed.say()
        await settle()
    assert list(r.ingest.failures) == ["TR_bad"]
    assert "TR_bad" in caplog.text and "sk-secret" not in caplog.text
    assert [s.speaker_id for s in await r.segments()] == ["good"]
    await r.ingest.stop()


async def test_a_failed_subscription_is_reported():
    r = await rig()
    r.room.emit("track_subscription_failed", person(), "TR_x", "nope")
    assert list(r.ingest.failures) == ["TR_x"]


async def test_a_failing_connect_never_shows_the_token_or_url(caplog):
    url, token = "wss://user:hunter2@lk.example", "eyJsecret.join.token"
    r = Rig(room=Room(fail=rtc.ConnectError(f"401 for {url}?access_token={token}")))
    with caplog.at_level(logging.DEBUG), pytest.raises(ConnectionError) as info:
        await r.ingest.connect(url, token)
    shown = "".join(traceback.format_exception(info.value)) + caplog.text + repr(r.ingest)
    assert token not in shown and "hunter2" not in shown


async def test_the_default_audio_stream_resamples_a_real_local_track_to_16k_mono():
    source = rtc.AudioSource(48000, 1)
    track = rtc.LocalAudioTrack.create_audio_track("t", source)
    ingest = Rig().ingest.__class__(
        None, tenant_id="t1", session_id="s1", session_start=0, speaker_for=lambda i: None
    )
    stream = ingest._audio_stream(track)
    try:
        for _ in range(10):
            await source.capture_frame(rtc.AudioFrame.create(48000, 1, 480))
        frame = (await asyncio.wait_for(anext(stream), 5)).frame
        assert (frame.sample_rate, frame.num_channels) == (16000, 1)
    finally:
        await stream.aclose()
        await source.aclose()


@pytest.mark.integration
async def test_real_server_connect_and_stop():
    import os

    url, token = os.environ.get("AIPLANE_TEST_LIVEKIT_URL"), os.environ.get("AIPLANE_TEST_LIVEKIT_TOKEN")
    if not url or not token:
        pytest.skip("AIPLANE_TEST_LIVEKIT_URL / AIPLANE_TEST_LIVEKIT_TOKEN not set")
    r = Rig()
    ingest = LiveKitIngest(
        r.ingest.transcriber, tenant_id="t1", session_id="s1", session_start=0, speaker_for=lambda i: None
    )
    await ingest.connect(url, token)
    await ingest.stop()
