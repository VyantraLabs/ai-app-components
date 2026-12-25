"""LIBRARY mode, FAKE engines (aiplane.speech.FakeSpeechEngine / FakeBatchEngine), in-memory store, recording publisher. No service is contacted.

Proves the documented event contract: finals vs partials, ordering, the hold, excluded speech and retractions, speaker fields,
the corrected pass, and that engine failures and timeouts end cleanly. The adopter's own engine (--speech-engine-module) is
checked at the port level at the end of this file.
"""
import asyncio
import logging

import pytest
from speech_kit import (
    LEAKS,
    TRANSCRIPT_KEYS,
    Rig,
    S,
    T,
    adopter_engine,
    durable,
    ephemeral,
    final,
    interim,
    run,
)

from aiplane.certify import NotCertifiable, ensure
from aiplane.core.events import session_subject
from aiplane.speech import (
    CorrectedPass,
    ExcludedSpans,
    FakeBatchEngine,
    InMemorySegmentStore,
    InMemoryVoiceStore,
    SpeechEngineError,
    VoiceRegistry,
    segment_id,
)
from aiplane.speech.store import visible_segments

pytestmark = pytest.mark.certify("functional")
SCRIPT = [interim("hel", 0, 300), interim("hello", 0, 500), final("hello world", 0, 1000), final("second line", 1000, 2000)]


def test_finals_are_published_durably_in_order_and_interims_only_as_ephemeral_captions():
    rig = Rig(SCRIPT)
    run(rig.run())
    segs = rig.of_type("segment")
    ensure([m.payload["text"] for m in segs] == ["hello world", "second line"], "durable transcript events are not the finals, in order")
    ensure(all(m.channel == durable() for m in segs), "a segment event is not on the durable transcript channel of its session")
    ensure(all(set(m.payload) == TRANSCRIPT_KEYS for m in segs), "a segment event does not carry exactly the Segment fields")
    ensure([m.payload["segment_id"] for m in segs] == [segment_id(T, S, "live", 0), segment_id(T, S, "live", 1000)], "segment ids are not the deterministic ids")
    interims = rig.of_type("caption.interim")
    ensure([m.payload["text"] for m in interims] == ["hel", "hello"], "interim captions missing or reordered")
    ensure(all(m.channel == ephemeral() for m in interims), "an interim caption is not on the ephemeral captions channel")
    stored = run(rig.store.list(T, S))
    ensure([s.text for s in stored] == ["hello world", "second line"], "an interim result was stored or a final was not")
    ensure(not any("hel" == m.payload.get("text") for m in rig.publisher.messages if m.channel == durable()), "an interim reached the durable channel")


def test_bus_gets_the_same_finals_on_the_session_transcript_subject():
    rig = Rig(SCRIPT)
    run(rig.run())
    ensure([(sub, p["text"]) for sub, p in rig.bus.published] == [(session_subject(T, S, "transcript"), "hello world"),
                                                                    (session_subject(T, S, "transcript"), "second line")], "bus events differ from the durable finals")


def test_a_final_is_stored_once_per_offset_even_when_the_engine_repeats_it():
    rig = Rig([final("same", 0, 500), final("same", 0, 500), final("same", 0, 500)])
    run(rig.run())
    ensure(len(run(rig.store.list(T, S))) == 1 and len(rig.of_type("segment")) == 1, "a repeated result was stored or published twice")


def test_the_hold_delays_publishing_and_a_recall_in_the_hold_means_it_is_never_published():
    async def go():
        rig = Rig([], hold_s=0.4)
        await rig.tr.handle_result(T, S, final("kept", 0, 1000))
        await rig.tr.handle_result(T, S, final("secret words", 2000, 3000))
        ensure(not rig.of_type("segment"), "a final was published before its hold ended")
        ensure(len(await rig.store.list(T, S)) == 2, "a held final is not stored at once")
        await rig.tr.exclude(T, S, 1900, 3100, "off_record")
        await rig.tr.flush()
        return rig
    rig = run(go())
    ensure([m.payload["text"] for m in rig.of_type("segment")] == ["kept"], "a recalled final was published, or the kept one was not")
    ensure(not any("secret words" in str(m.payload) for m in rig.publisher.messages if m.type != "segment.retracted"), "recalled text reached an event")


def test_excluded_speech_is_stored_never_published_and_is_retracted():
    rig = Rig([final("before", 0, 1000), final("private aside", 1000, 2000), final("after", 2000, 3000)])
    async def go():
        await rig.tr.exclude(T, S, 1000, 2000, "reply")   # span known before the words arrive
        await rig.run()
    run(go())
    ensure([m.payload["text"] for m in rig.of_type("segment")] == ["before", "after"], "excluded speech was published")
    rows = {s.text: s.source for s in run(rig.store.list(T, S))}
    ensure(rows == {"before": "primary", "private aside": "excluded", "after": "primary"}, "excluded speech is not kept as source=excluded")
    ensure(not any(s.text == "private aside" for s in run(visible_segments(rig.store, T, S))), "visible_segments shows excluded speech")
    ensure(not any("private aside" in str(sub_p) for sub_p in rig.bus.published), "excluded speech reached the bus")
    retracted = [m.payload for m in rig.of_type("caption.retracted")]
    ensure({"start_ms": 1000, "end_ms": 2000} in retracted, "no caption.retracted for the span")


def test_exclusion_after_the_fact_takes_back_published_text_with_an_empty_retraction():
    async def go():
        rig = Rig([final("oops said it", 0, 1000)])
        await rig.run()
        await rig.tr.exclude(T, S, 0, 1000, "reply")
        return rig
    rig = run(go())
    gone = rig.of_type("segment.retracted")
    ensure(len(gone) == 1 and gone[0].payload["text"] == "" and gone[0].payload["source"] == "excluded" and gone[0].channel == durable(),
           "no empty segment.retracted on the durable channel")
    ensure(rig.publisher.history_removed == [durable()], "channel history was not cleared on a recall that took a segment")
    ensure(run(visible_segments(rig.store, T, S)) == [], "a retracted segment is still visible")


def test_an_open_exclusion_covers_everything_until_closed_and_a_bad_close_is_refused():
    async def go():
        rig = Rig([])
        await rig.tr.open_exclusion(T, S, 5000, "wake_word")
        await rig.tr.handle_result(T, S, final("inside", 5000, 6000))
        try:
            await rig.tr.close_exclusion(T, S, 5000)
            refused = False
        except ValueError:
            refused = True
        await rig.tr.close_exclusion(T, S, 7000)
        await rig.tr.handle_result(T, S, final("later", 8000, 9000))
        await rig.tr.flush()
        return rig, refused
    rig, refused = run(go())
    ensure(refused, "close_exclusion at or before the start was accepted")
    ensure([m.payload["text"] for m in rig.of_type("segment")] == ["later"], "open exclusion did not cover its range, or did not end when closed")


def test_speaker_fields_label_only_what_is_known():
    rig = Rig([final("a", 0, 500, speaker="S0"), final("b", 500, 1000)])
    run(rig.run(track="mic1"))
    rows = {s.text: s for s in run(rig.store.list(T, S))}
    ensure(rows["a"].speaker_id is None and rows["a"].voice_group_id == "mic1:S0", "an unmatched speaker was named, or the engine label was not scoped to its track")
    ensure(rows["b"].speaker_id is None and rows["b"].voice_group_id is None, "a result without a label got one")


def test_one_transcriber_serves_one_session():
    async def go():
        rig = Rig([])
        await rig.tr.handle_result(T, S, final("x", 0, 10))
        with pytest.raises(ValueError):
            await rig.tr.handle_result(T, "other-session", final("y", 0, 10))
    run(go())


def test_corrected_pass_replaces_its_rows_drops_excluded_speech_and_leaves_live_rows():
    async def go():
        store = InMemorySegmentStore()
        live = Rig([final("live line", 0, 1000)], store=store)
        await live.run()
        await live.tr.exclude(T, S, 4000, 5000, "reply")
        batch = FakeBatchEngine([final("better line", 0, 1000, speaker="A"), final("hidden aside", 4000, 5000, speaker="A")])
        cp = CorrectedPass(batch, VoiceRegistry(InMemoryVoiceStore()), store, ExcludedSpans())
        first = await cp.run(T, S, "audio://x")
        second = await cp.run(T, S, "audio://x")
        return store, first, second
    store, first, second = run(go())
    corrected = run(store.list(T, S, "corrected"))
    ensure([s.text for s in corrected] == ["better line"], "the corrected pass kept excluded speech or duplicated rows on a re-run")
    ensure(first.unnamed_groups == ["vg-A"] and second.segment_count == 1, "unnamed voice groups are not reported")
    ensure([s.text for s in run(store.list(T, S, "live"))] == ["live line"], "the corrected pass touched live rows")


class Boom:
    """A FAKE engine that fails after one final; the message imitates a provider echoing a credential."""
    def __init__(self, hang=False):
        self.hang, self.closed = hang, []

    async def start_stream(self, session_id, language_hint):
        from aiplane.speech import StreamHandle
        return StreamHandle("h1", session_id, language_hint)

    async def push_audio(self, handle, pcm, offset_ms): ...

    async def results(self, handle):
        yield final("one", 0, 500)
        if self.hang:
            await asyncio.sleep(3600)
        raise SpeechEngineError("engine failed")

    async def close(self, handle):
        self.closed.append(handle.stream_id)


def test_an_engine_failure_surfaces_as_speech_engine_error_keeps_what_was_stored_and_closes_the_stream(caplog):
    caplog.set_level(logging.DEBUG)
    engine = Boom()
    rig = Rig([], engine=engine)
    with pytest.raises(SpeechEngineError):
        run(rig.run())
    ensure(engine.closed == ["h1"], "the failed stream was not closed")
    ensure([m.payload["text"] for m in rig.of_type("segment")] == ["one"], "the final before the failure was lost or published twice")
    ensure(len(run(rig.store.list(T, S))) == 1, "the stored transcript is not intact after an engine failure")
    ensure(not any(w in caplog.text.lower() for w in LEAKS), "an engine failure logged internals")


def test_an_engine_that_hangs_is_cut_by_the_caller_s_timeout_without_losing_the_stored_final():
    engine = Boom(hang=True)
    rig = Rig([], engine=engine)
    async def go():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(rig.run(), 0.5)
    run(go())
    ensure(engine.closed == ["h1"], "a timed-out stream was not closed")
    ensure(len(run(rig.store.list(T, S))) == 1, "the final before the timeout was lost")


def test_a_failed_batch_engine_leaves_the_earlier_corrected_transcript_in_place():
    class Down:
        async def transcribe(self, audio_uri, language_hint, *, diarize=True):
            raise SpeechEngineError("batch engine failed")
    async def go():
        store = InMemorySegmentStore()
        await CorrectedPass(FakeBatchEngine([final("good", 0, 500)]), VoiceRegistry(InMemoryVoiceStore()), store, ExcludedSpans()).run(T, S, "a://1")
        with pytest.raises(SpeechEngineError):
            await CorrectedPass(Down(), VoiceRegistry(InMemoryVoiceStore()), store, ExcludedSpans()).run(T, S, "a://1")
        return [s.text for s in await store.list(T, S, "corrected")]
    ensure(run(go()) == ["good"], "a failed batch run destroyed the corrected transcript")


def test_livekit_token_is_never_logged(cfg):
    raise NotCertifiable("needs a LiveKit room and the livekit extra: the package's own tests fake one (tests/speech/test_speech_livekit_ingest.py); this suite never contacts LiveKit")


def test_the_adopter_engine_honours_the_port_and_its_finals_become_unique_ordered_segments(cfg):
    engine = adopter_engine(cfg)    # not certified without --speech-engine-module
    rig = Rig([], engine=engine)
    run(rig.run())
    rows = run(rig.store.list(T, S))
    ensure(rows, "the adopter engine produced no final result for its sample")
    ensure(len({s.segment_id for s in rows}) == len(rows), "duplicate segment ids")
    ensure(all(s.end_ms >= s.start_ms >= 0 for s in rows), "a final has no usable timestamps (excluded spans could not be applied)")
    ensure([s.start_ms for s in rows] == sorted(s.start_ms for s in rows), "stored order is not by start time")
    ensure([m.payload["segment_id"] for m in rig.of_type("segment")] == [s.segment_id for s in rows if s.source == "primary"], "published segments differ from stored ones")
