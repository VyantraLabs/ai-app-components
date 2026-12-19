"""Several audio tracks in one session: ids, voice groups, identity and excluded speech."""
import pytest
from test_speech_core import A, final, make_live

from aiplane.speech import (
    CorrectedPass,
    EngineResult,
    ExcludedSpans,
    InMemorySegmentStore,
    TrackRecording,
    VoiceRegistry,
    segment_id,
)


class NoMatching(VoiceRegistry):
    async def match(self, tenant_id, embedding):
        raise AssertionError("voice matching ran on an identified track")


def test_segment_id_without_a_track_is_unchanged_and_tracks_do_not_collide():
    assert segment_id("t", "s", "live", 0) == segment_id("t", "s", "live", 0, None)
    assert len({segment_id("t", "s", "live", 0, k) for k in (None, "TR_a", "TR_b")}) == 3


async def test_concurrent_tracks_keep_separate_segments_and_voice_groups():
    lt, _pub, store, _bus = make_live([final("hello", 0, 1000, "S0")])
    for track in ("TR_a", "TR_b"):
        await lt.run("t1", "s1", await lt.start("s1"), track=track)
    segs = await store.list("t1", "s1")
    assert len(segs) == 2
    assert {s.voice_group_id for s in segs} == {"TR_a:S0", "TR_b:S0"}


async def test_identified_track_takes_identity_without_voice_matching():
    lt, _pub, store, _bus = make_live([final("hi", 0, 1000, "S0", A)], voices=NoMatching())
    await lt.run("t1", "s1", await lt.start("s1"), track="TR_a", speaker_id="u1")
    assert [s.speaker_id for s in await store.list("t1", "s1")] == ["u1"]


def res(text, start, end, spk=None, emb=None):
    return EngineResult(text=text, start_ms=start, end_ms=end, engine_speaker=spk, speaker_embedding=emb)


class ByUri:
    def __init__(self, scripts):
        self.scripts = scripts
        self.calls = []

    async def transcribe(self, audio_uri, language_hint, *, diarize=True):
        self.calls.append((audio_uri, diarize))
        if audio_uri not in self.scripts:
            raise RuntimeError("no audio")
        return self.scripts[audio_uri]


async def two_tracks():
    voices, spans, store = VoiceRegistry(), ExcludedSpans(), InMemorySegmentStore()
    await voices.enroll("t1", "alice", A, consent=True)
    spans.add(10_000, 11_000, "reply")
    engine = ByUri({
        "own": [res("mine", 0, 1000), res("secret", 5000, 6000)],
        "room": [res("theirs", 0, 1000, "S0", A), res("other", 2000, 3000, "S1")],
    })
    cp = CorrectedPass(engine, voices, store, spans)
    tracks = [
        TrackRecording(audio_uri="own", track_key="TR_a", offset_ms=5000, speaker_id="u1"),
        TrackRecording(audio_uri="room", track_key="TR_b", offset_ms=20_000),
    ]
    return cp, store, engine, tracks


async def test_run_tracks_offsets_before_exclusion_and_names_each_kind_of_track():
    cp, _store, engine, tracks = await two_tracks()
    result = await cp.run_tracks("t1", "s1", tracks)
    segs = await cp.corrected_segments("t1", "s1")
    # "secret" is at 5000 in its file but 10000 in the session, inside the excluded span
    assert [(s.text, s.start_ms, s.speaker_id) for s in segs] == [
        ("mine", 5000, "u1"), ("theirs", 20_000, "alice"), ("other", 22_000, None),
    ]
    assert result.segment_count == 3
    assert result.unnamed_groups == ["vg-TR_b:S1"]
    assert engine.calls == [("own", False), ("room", True)]  # no diarization of an identified track


async def test_a_human_name_beats_identity_and_survives_a_rerun():
    cp, _store, _engine, tracks = await two_tracks()
    await cp.run_tracks("t1", "s1", tracks)
    assert await cp.name_group("t1", "s1", "vg-TR_a:unlabelled", "bob") == 1
    await cp.run_tracks("t1", "s1", tracks)
    assert (await cp.corrected_segments("t1", "s1"))[0].speaker_id == "bob"


async def test_identified_recording_never_runs_voice_matching():
    cp = CorrectedPass(ByUri({"own": [res("x", 0, 10, "S0", A)]}), NoMatching(), InMemorySegmentStore(),
                       ExcludedSpans())
    await cp.run_tracks("t1", "s1", [TrackRecording(audio_uri="own", track_key="a", speaker_id="u1")])


async def test_a_failing_recording_keeps_the_previous_corrected_transcript():
    cp, _store, _engine, tracks = await two_tracks()
    await cp.run_tracks("t1", "s1", tracks)
    with pytest.raises(RuntimeError):
        await cp.run_tracks("t1", "s1", [tracks[0], TrackRecording(audio_uri="gone", track_key="c")])
    assert len(await cp.corrected_segments("t1", "s1")) == 3


async def test_run_tracks_rejects_nothing_and_duplicate_keys():
    cp, _store, _engine, tracks = await two_tracks()
    for bad in ([], [tracks[0], tracks[0]]):
        with pytest.raises(ValueError):
            await cp.run_tracks("t1", "s1", bad)
