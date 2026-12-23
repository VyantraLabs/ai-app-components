import pytest

from aiplane.core.bus import InMemoryBus
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import (
    ConsentRequired,
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    LiveTranscriber,
    VoiceRegistry,
    segment_id,
)

A = [1.0, 0.0, 0.0]
B = [0.0, 1.0, 0.0]


def test_span_overlap_maths():
    sp = ExcludedSpans()
    sp.add(1000, 2000, "reply")
    assert sp.excluded(1000, 2000)
    assert sp.excluded(1200, 2400)       # 800/1200 inside
    assert sp.excluded(1500, 2500)       # half inside: any overlap excludes
    assert not sp.excluded(3000, 4000)
    assert sp.excluded(1500, 1500)       # zero-length segment inside the span


def test_overlapping_spans_are_merged_not_double_counted():
    sp = ExcludedSpans()
    sp.add(0, 600, "reply")
    sp.add(400, 1000, "reply")
    assert sp.excluded(0, 1000)
    assert sp.excluded(900, 2000)


def test_open_ended_span():
    sp = ExcludedSpans(max_open_ms=5000)
    sp.open(10_000, "wake_word")
    assert sp.excluded(11_000, 13_000)
    assert not sp.excluded(16_000, 18_000)  # past the max duration
    sp.close(12_000)
    assert sp.excluded(10_500, 11_500)
    assert not sp.excluded(13_000, 14_000)  # closed earlier than the max


def test_the_reason_of_the_span_covering_most_of_the_segment_is_returned():
    sp = ExcludedSpans()
    sp.add(0, 300, "wake_word")
    sp.add(300, 1000, "reply")
    assert sp.excluded(0, 1000) == "reply"
    assert sp.excluded(0, 400) == "wake_word"
    assert sp.excluded(2000, 3000) is None
    sp.open(5000, "off_record")
    sp.open(6000, "reply")  # closes the earlier one under its own reason
    assert sp.excluded(5000, 6000) == "off_record" and sp.excluded(6000, 7000) == "reply"


@pytest.mark.parametrize(("start", "end", "hit"), [
    (1900, 5000, True), (1999, 3000, True), (2000, 3000, False), (0, 1000, False),
])
def test_any_overlap_excludes_and_touching_an_edge_does_not(start, end, hit):
    sp = ExcludedSpans()
    sp.add(1000, 2000, "reply")
    assert (sp.excluded(start, end) is not None) is hit


def test_a_restored_row_without_an_end_excludes_everything_after_it():
    sp = ExcludedSpans(max_open_ms=5000)
    sp.restore([(0, 100), (10_000, None)])
    assert sp.excluded(50, 60) is not None
    assert sp.excluded(100, 10_000) is None
    assert sp.excluded(3_600_000, 3_601_000) is not None


async def test_voice_match_threshold_and_margin():
    reg = VoiceRegistry(threshold=0.8, min_margin=0.2)
    await reg.enroll("t1", "alice", A, consent=True)
    await reg.enroll("t1", "bob", B, consent=True)
    assert (await reg.match("t1", [0.99, 0.05, 0.0]))[0] == "alice"
    assert (await reg.match("t1", [0.0, 0.0, 1.0]))[0] is None            # below threshold
    assert (await reg.match("t1", [0.7, 0.7, 0.0]))[0] is None           # between two voices
    assert (await reg.match("t2", A)) == (None, 0.0)                      # other tenant sees nothing


async def test_margin_blocks_a_confident_but_ambiguous_match():
    reg = VoiceRegistry(threshold=0.5, min_margin=0.2)
    await reg.enroll("t1", "alice", [1.0, 0.1], consent=True)
    await reg.enroll("t1", "twin", [1.0, 0.12], consent=True)
    spk, score = await reg.match("t1", [1.0, 0.1])
    assert spk is None and score > 0.99


async def test_enrol_requires_consent_and_forget_deletes():
    reg = VoiceRegistry()
    with pytest.raises(ConsentRequired):
        await reg.enroll("t1", "alice", A, consent=False)
    assert await reg.store.all("t1") == {}
    await reg.enroll("t1", "alice", A, consent=True)
    await reg.forget("t1", "alice")
    assert (await reg.match("t1", A))[0] is None


def make_live(script, spans=None, voices=None):
    pub, store, bus = InMemoryPublisher(), InMemorySegmentStore(), InMemoryBus()
    lt = LiveTranscriber(
        FakeSpeechEngine(script), spans or ExcludedSpans(), voices or VoiceRegistry(), store, pub, bus, hold_s=0
    )
    return lt, pub, store, bus


def final(text, start, end, spk="S0", emb=None):
    return EngineResult(text=text, start_ms=start, end_ms=end, engine_speaker=spk, speaker_embedding=emb)


async def test_interim_is_ephemeral_only_and_final_is_stored_and_durable():
    script = [
        EngineResult(text="hel", start_ms=0, end_ms=500, is_final=False),
        final("hello", 0, 1000),
    ]
    lt, pub, store, bus = make_live(script)
    h = await lt.start("s1", "en")
    await lt.run("t1", "s1", h)
    assert [m.channel for m in pub.messages] == [
        "ephemeral:t1.session.s1.captions", "durable:t1.session.s1.transcript",
    ]
    segs = await store.list("t1", "s1")
    assert len(segs) == 1 and segs[0].pass_ == "live" and segs[0].voice_group_id == "S0"
    assert segs[0].speaker_id is None
    assert bus.published[0][0] == "ai.t1.session.s1.transcript"
    assert lt.engine.closed == [h.stream_id]


async def test_assistant_segments_stored_but_never_published():
    spans = ExcludedSpans()
    spans.add(0, 2000, "reply")
    script = [
        EngineResult(text="hey assi", start_ms=0, end_ms=800, is_final=False),
        final("hey assistant what slide", 0, 2000),
        final("we continue", 3000, 4000),
    ]
    lt, pub, store, bus = make_live(script, spans)
    await lt.run("t1", "s1", await lt.start("s1"))
    segs = await store.list("t1", "s1")
    assert [s.source for s in segs] == ["excluded", "primary"]
    assert [m.payload["text"] for m in pub.messages] == ["we continue"]
    assert all(m.type == "segment" for m in pub.messages)
    assert len(bus.published) == 1


async def test_known_voice_gets_name_unknown_keeps_group_only():
    voices = VoiceRegistry()
    await voices.enroll("t1", "alice", A, consent=True)
    script = [final("one", 0, 1000, "S0", A), final("two", 1000, 2000, "S1", [0, 0, 1.0])]
    lt, _pub, store, _bus = make_live(script, voices=voices)
    await lt.run("t1", "s1", await lt.start("s1"))
    s = await store.list("t1", "s1")
    assert (s[0].speaker_id, s[1].speaker_id) == ("alice", None)
    assert s[1].voice_group_id == "S1"


async def test_reprocessing_same_offsets_is_idempotent_and_resume_offset():
    script = [final("a", 0, 1000), final("b", 1000, 2500)]
    lt, pub, store, _ = make_live(script)
    assert await lt.resume_offset_ms("t1", "s1") == 0
    await lt.run("t1", "s1", await lt.start("s1"))
    await lt.run("t1", "s1", await lt.start("s1"))  # restarted worker re-reads the same audio
    segs = await store.list("t1", "s1")
    assert len(segs) == 2
    assert segs[0].segment_id == segment_id("t1", "s1", "live", 0)
    assert len(pub.messages) == 2  # no duplicate publishes either
    assert await lt.resume_offset_ms("t1", "s1") == 2500
    assert await lt.resume_offset_ms("t1", "other") == 0


def test_segment_ids_depend_on_tenant_session_and_offset():
    ids = {segment_id("t1", "s1", "live", 0), segment_id("t2", "s1", "live", 0),
           segment_id("t1", "s2", "live", 0), segment_id("t1", "s1", "live", 1)}
    assert len(ids) == 4
