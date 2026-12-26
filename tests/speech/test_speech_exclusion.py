"""Excluded speech found late: what was already stored or shown is taken back."""
import asyncio

import pytest

from aiplane.core.bus import InMemoryBus
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import (
    CorrectedPass,
    EngineResult,
    ExcludedSpans,
    FakeBatchEngine,
    FakeSpeechEngine,
    InMemorySegmentStore,
    LiveTranscriber,
    VoiceRegistry,
)


def make(store=None, **kw):
    pub, store, bus = InMemoryPublisher(), store or InMemorySegmentStore(), InMemoryBus()
    lt = LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(**kw), VoiceRegistry(), store, pub, bus, hold_s=0)
    return lt, pub, store, bus


def final(text, start, end):
    return EngineResult(text=text, start_ms=start, end_ms=end)


async def say(lt, text, start, end, session="s1", **kw):
    seg = await lt.handle_result("t1", session, final(text, start, end), **kw)
    await lt.flush()
    return seg


def sent(pub, type):
    return [m for m in pub.messages if m.type == type]


async def test_a_late_span_takes_back_what_was_already_shown():
    lt, pub, store, bus = make()
    seg = await say(lt, "hey assistant", 1000, 2000)
    taken = await lt.exclude("t1", "s1", 1900, 2500, "reply")
    assert [s.segment_id for s in taken] == [seg.segment_id]
    assert [(s.source, s.text) for s in await store.list("t1", "s1")] == [("excluded", "hey assistant")]
    (caption,) = sent(pub, "caption.retracted")
    assert caption.channel == "ephemeral:t1.session.s1.captions"
    assert caption.payload == {"start_ms": 1900, "end_ms": 2500}
    (retracted,) = sent(pub, "segment.retracted")
    assert retracted.channel == "durable:t1.session.s1.transcript"
    assert retracted.payload["segment_id"] == seg.segment_id
    assert retracted.payload["text"] == "" and retracted.payload["source"] == "excluded"
    assert bus.published[-1] == ("ai.t1.session.s1.transcript", retracted.payload)


async def test_an_interim_shown_before_the_span_opened_is_inside_the_retracted_range():
    lt, pub, _, _ = make()
    await lt.handle_result("t1", "s1", EngineResult(text="hey", start_ms=1000, end_ms=1500, is_final=False))
    await lt.open_exclusion("t1", "s1", 1200, "wake_word")
    interim, (caption,) = sent(pub, "caption.interim"), sent(pub, "caption.retracted")
    assert len(interim) == 1
    assert caption.payload == {"start_ms": 1200, "end_ms": None}


async def test_a_partial_overlap_after_opening_is_not_published():
    lt, pub, store, _ = make()
    await lt.open_exclusion("t1", "s1", 2000, "wake_word")
    await say(lt, "mostly before", 0, 2100)
    assert sent(pub, "segment") == []
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


async def test_a_restarted_transcriber_honours_saved_spans():
    lt, _, store, _ = make()
    await lt.exclude("t1", "s1", 0, 1000, "reply")
    await lt.open_exclusion("t1", "s1", 5000, "wake_word")
    again, pub, _, _ = make(store)
    await say(again, "closed span", 500, 1500)
    await say(again, "open span", 6000, 7000)
    await say(again, "free", 2000, 3000)
    assert [m.payload["text"] for m in pub.messages] == ["free"]


async def test_replaying_a_recalled_offset_does_not_publish_it_again():
    lt, pub, store, _ = make()
    await say(lt, "private words", 0, 2000)
    await lt.exclude("t1", "s1", 1500, 1600, "reply")
    pub.messages.clear()
    await say(lt, "private", 0, 1000)  # same id, no longer overlapping
    assert pub.messages == []
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


async def test_exclude_during_an_in_flight_final_stops_its_publish_and_retracts():
    class Slow(InMemorySegmentStore):
        def __init__(self):
            super().__init__()
            self.entered, self.release = asyncio.Event(), asyncio.Event()

        async def upsert(self, segment):
            self.entered.set()
            await self.release.wait()
            return await super().upsert(segment)

    store = Slow()
    lt, pub, _, _ = make(store)
    speaking = asyncio.create_task(say(lt, "private", 0, 1000))
    await store.entered.wait()
    excluding = asyncio.create_task(lt.exclude("t1", "s1", 0, 1000, "reply"))
    for _ in range(10):
        await asyncio.sleep(0)
    store.release.set()
    await speaking
    assert len(await excluding) == 1
    assert [m.type for m in pub.messages] == ["caption.retracted", "segment.retracted"]  # held, never shown


async def test_a_transcriber_serves_one_session():
    lt, *_ = make()
    await say(lt, "a", 0, 1)
    with pytest.raises(ValueError):
        await say(lt, "b", 0, 1, session="s2")
    with pytest.raises(ValueError):
        await lt.exclude("t2", "s1", 0, 1, "reply")


async def test_a_repeated_exclude_publishes_the_retraction_again():
    lt, pub, _, _ = make()
    await say(lt, "a", 0, 1000)
    first = await lt.exclude("t1", "s1", 0, 500, "reply")
    assert await lt.exclude("t1", "s1", 0, 500, "reply") == first
    assert len(sent(pub, "segment.retracted")) == 2


@pytest.mark.parametrize("restart", [False, True])
async def test_an_open_span_has_no_end_until_it_is_closed(restart):
    lt, pub, store, _ = make(max_open_ms=5000)
    await lt.open_exclusion("t1", "s1", 1000, "wake_word")
    if restart:
        lt, pub, _, _ = make(store, max_open_ms=5000)
    tail = await say(lt, "tail", 8000, 9000)
    assert tail.source == "excluded" and sent(pub, "segment") == []
    taken = await lt.close_exclusion("t1", "s1", 10_000)
    assert [s.segment_id for s in taken] == [tail.segment_id]
    assert sent(pub, "caption.retracted")[-1].payload == {"start_ms": 1000, "end_ms": 10_000}
    pub.messages.clear()
    await say(lt, "late inside", 8500, 9500)
    await say(lt, "after", 10_000, 11_000)
    assert [m.payload["text"] for m in pub.messages] == ["after"]


async def test_opening_again_closes_the_earlier_span_and_takes_back_its_tail():
    lt, _, _, _ = make(max_open_ms=5000)
    await lt.open_exclusion("t1", "s1", 0, "wake_word")
    tail = await say(lt, "tail", 7000, 8000)
    taken = await lt.open_exclusion("t1", "s1", 9000, "reply")
    assert [s.segment_id for s in taken] == [tail.segment_id]


async def test_a_close_that_failed_half_way_can_be_retried():
    class Flaky(InMemorySegmentStore):
        fail = False

        async def exclude_overlapping(self, *args):
            if self.fail:
                self.fail = False
                raise ConnectionError
            return await super().exclude_overlapping(*args)

    lt, _, store, _ = make(Flaky(), max_open_ms=5000)
    await lt.open_exclusion("t1", "s1", 0, "wake_word")
    await say(lt, "tail", 7000, 8000)
    store.fail = True
    with pytest.raises(ConnectionError):
        await lt.close_exclusion("t1", "s1", 10_000)
    assert len(await lt.close_exclusion("t1", "s1", 10_000)) == 1


def batch(*times):
    return [EngineResult(text=f"w{s}", start_ms=s, end_ms=e) for s, e in times]


async def test_corrected_pass_honours_spans_saved_only_in_the_store():
    store = InMemorySegmentStore()
    await store.add_span("t1", "s1", 900, 1100)
    await store.add_span("t1", "s1", 5000, None)
    engine = FakeBatchEngine(batch((0, 1000), (2000, 3000), (6000, 7000)))
    cp = CorrectedPass(engine, VoiceRegistry(), store, ExcludedSpans())
    await cp.run("t1", "s1", "uri")
    assert [s.text for s in await cp.corrected_segments("t1", "s1")] == ["w2000"]


async def test_corrected_pass_catches_a_span_saved_during_transcription():
    store = InMemorySegmentStore()

    class Late(FakeBatchEngine):
        async def transcribe(self, *args, **kw):
            found = await super().transcribe(*args, **kw)
            await store.add_span("t1", "s1", 500, None)
            return found

    cp = CorrectedPass(Late(batch((0, 400), (40_000, 41_000))), VoiceRegistry(), store, ExcludedSpans())
    await cp.run("t1", "s1", "uri")
    assert [s.text for s in await cp.corrected_segments("t1", "s1")] == ["w0"]


async def test_corrected_pass_catches_a_span_saved_while_it_writes():
    class Late(InMemorySegmentStore):
        async def upsert(self, segment):
            if not await self.excluded_spans("t1", "s1"):
                await self.add_span("t1", "s1", 500, None)
            return await super().upsert(segment)

    store = Late()
    cp = CorrectedPass(FakeBatchEngine(batch((0, 1000), (40_000, 41_000))), VoiceRegistry(), store, ExcludedSpans())
    await cp.run("t1", "s1", "uri")
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded", "excluded"]


async def test_closing_a_forgotten_span_lets_a_rerun_restore_what_came_after_it():
    lt, _, store, _ = make()
    await lt.open_exclusion("t1", "s1", 500, "wake_word")
    engine = FakeBatchEngine(batch((0, 400), (600, 900), (3_600_000, 3_601_000)))
    cp = CorrectedPass(engine, VoiceRegistry(), store, ExcludedSpans())
    await cp.run("t1", "s1", "uri")
    assert [s.text for s in await cp.corrected_segments("t1", "s1")] == ["w0"]
    again, *_ = make(store)
    await again.close_exclusion("t1", "s1", 1000)
    await cp.run("t1", "s1", "uri")
    assert [s.text for s in await cp.corrected_segments("t1", "s1")] == ["w0", "w3600000"]


class Failing(InMemorySegmentStore):
    fail: str | None = None

    def _maybe_fail(self, name):
        if self.fail == name:
            self.fail = None
            raise ConnectionError

    async def add_span(self, *args):
        self._maybe_fail("add_span")
        await super().add_span(*args)

    async def exclude_overlapping(self, *args):
        self._maybe_fail("exclude_overlapping")
        return await super().exclude_overlapping(*args)


@pytest.mark.parametrize("step", ["add_span", "exclude_overlapping"])
async def test_an_open_that_failed_half_way_can_be_retried(step):
    lt, _, store, _ = make(Failing(), max_open_ms=5000)
    await lt.open_exclusion("t1", "s1", 0, "wake_word")
    tail = await say(lt, "tail", 7000, 8000)
    store.fail = step
    with pytest.raises(ConnectionError):
        await lt.open_exclusion("t1", "s1", 9000, "reply")
    taken = await lt.open_exclusion("t1", "s1", 9000, "reply")
    assert [s.segment_id for s in taken] == [tail.segment_id]


async def test_a_span_whose_opening_was_never_saved_is_saved_when_closed():
    lt, _, store, _ = make(Failing())
    store.fail = "add_span"
    with pytest.raises(ConnectionError):
        await lt.open_exclusion("t1", "s1", 1000, "wake_word")
    await lt.close_exclusion("t1", "s1", 2000)
    assert await store.excluded_spans("t1", "s1") == [(1000, 2000)]


async def test_naming_a_group_applies_spans_saved_since_the_pass():
    store = InMemorySegmentStore()
    cp = CorrectedPass(FakeBatchEngine(batch((0, 1000), (2000, 3000))), VoiceRegistry(), store, ExcludedSpans())
    await cp.run("t1", "s1", "uri")
    await store.add_span("t1", "s1", 500, 600)
    await cp.name_group("t1", "s1", "vg-unlabelled", "bob")
    assert [s.text for s in await cp.corrected_segments("t1", "s1")] == ["w2000"]


async def test_a_span_saved_by_another_transcriber_is_honoured():
    worker, pub, store, _ = make()
    host, *_ = make(store)
    await say(worker, "before", 0, 500)
    await host.open_exclusion("t1", "s1", 1000, "wake_word")
    pub.messages.clear()
    await worker.handle_result("t1", "s1", EngineResult(text="hm", start_ms=1200, end_ms=1500, is_final=False))
    assert (await say(worker, "secret", 1200, 2000)).source == "excluded"
    assert pub.messages == []
    await host.close_exclusion("t1", "s1", 3000)
    await say(worker, "free", 3000, 4000)
    assert [m.payload["text"] for m in pub.messages] == ["free"]


async def test_a_span_saved_while_a_final_is_stored_stops_its_publish():
    class Late(InMemorySegmentStore):
        async def upsert(self, segment):
            if not await self.excluded_spans("t1", "s1"):
                await self.add_span("t1", "s1", 0, None)
            return await super().upsert(segment)

    lt, pub, store, bus = make(Late())
    assert (await say(lt, "secret", 100, 900)).source == "excluded"
    assert pub.messages == [] and bus.published == []
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


@pytest.mark.parametrize("end", [5000, 4000])
async def test_a_close_at_or_before_the_open_start_changes_nothing(end):
    lt, pub, store, _ = make()
    await lt.open_exclusion("t1", "s1", 5000, "wake_word")
    pub.messages.clear()
    with pytest.raises(ValueError):
        await lt.close_exclusion("t1", "s1", end)
    assert await store.excluded_spans("t1", "s1") == [(5000, None)] and pub.messages == []
    await say(lt, "secret late final", 5100, 6000)
    assert pub.messages == []


@pytest.mark.parametrize("start", [5000, 3000])
async def test_opening_again_no_later_than_the_open_span_keeps_it(start):
    lt, _, store, _ = make()
    await lt.open_exclusion("t1", "s1", 5000, "wake_word")
    await lt.open_exclusion("t1", "s1", start, "reply")
    assert (5000, None) in await store.excluded_spans("t1", "s1")
    with pytest.raises(ValueError):
        await lt.close_exclusion("t1", "s1", 5000)


async def test_opening_takes_back_everything_after_the_start():
    lt, _, _, _ = make(max_open_ms=5000)
    far = await say(lt, "far", 90_000, 91_000)
    taken = await lt.open_exclusion("t1", "s1", 0, "wake_word")
    assert [s.segment_id for s in taken] == [far.segment_id]


async def test_calling_the_transcriber_from_its_own_publish_raises():
    lt, _, _, bus = make()

    async def react(subject, payload):
        await lt.open_exclusion("t1", "s1", payload["end_ms"], "wake_word")

    bus.subscribe("ai.", react)
    with pytest.raises(RuntimeError, match="publish"):
        await asyncio.wait_for(say(lt, "hey assistant", 0, 1000), 2)


async def test_a_replay_reads_one_row_not_the_session():
    class NoList(InMemorySegmentStore):
        async def list(self, *args):
            raise AssertionError("whole-session read")

    lt, *_ = make(NoList())
    first = await say(lt, "a", 0, 1000)
    assert await say(lt, "a", 0, 1000) == first


@pytest.mark.parametrize("fails", ["upsert", "excluded_spans"])
async def test_a_corrected_pass_that_fails_while_writing_leaves_no_rows(fails):
    class Crash(InMemorySegmentStore):
        writes = 0

        async def upsert(self, segment):
            self.writes += 1
            if self.writes == 1:
                await self.add_span("t1", "s1", 500, 900)
            if self.writes == 2 and fails == "upsert":
                raise ConnectionError
            return await super().upsert(segment)

        async def excluded_spans(self, *args):
            if self.writes >= 2:
                raise ConnectionError
            return await super().excluded_spans(*args)

    store = Crash()
    cp = CorrectedPass(FakeBatchEngine(batch((0, 1000), (2000, 3000))), VoiceRegistry(), store, ExcludedSpans())
    with pytest.raises(ConnectionError):
        await cp.run("t1", "s1", "uri")
    assert await store.list("t1", "s1", "corrected") == []


class Overtaken(InMemoryPublisher):
    """Another process excludes while the first segment or interim is on the wire."""

    other: LiveTranscriber | None = None
    fail = False

    async def _overtake(self, type, send):
        other, self.other = self.other, None
        if other is not None and type in ("segment", "caption.interim"):
            await other.exclude("t1", "s1", 0, 2000, "reply")
            await send()
            if self.fail:
                raise ConnectionError  # the text went out, the acknowledgement did not
        else:
            self.other = other
            await send()

    async def publish_durable(self, t, s, suffix, type, payload):
        await self._overtake(type, lambda: InMemoryPublisher.publish_durable(self, t, s, suffix, type, payload))

    async def publish_ephemeral(self, t, s, suffix, type, payload):
        await self._overtake(type, lambda: InMemoryPublisher.publish_ephemeral(self, t, s, suffix, type, payload))


def two_processes():
    pub, store, bus = Overtaken(), InMemorySegmentStore(), InMemoryBus()
    worker, host = (
        LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
        for _ in range(2)
    )
    pub.other = host
    return worker, pub, store, bus


@pytest.mark.parametrize("fail", [False, True])
async def test_a_final_overtaken_by_another_process_is_retracted_after_it(fail):
    worker, pub, store, bus = two_processes()
    pub.fail = fail
    if fail:
        with pytest.raises(ConnectionError):
            await say(worker, "secret", 0, 1000)
    else:
        await say(worker, "secret", 0, 1000)
    durable = [m.type for m in pub.messages if m.channel.startswith("durable:")]
    assert durable[-2:] == ["segment", "segment.retracted"]
    assert bus.published[-1][1]["source"] == "excluded" and bus.published[-1][1]["text"] == ""
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


@pytest.mark.parametrize("fail", [False, True])
async def test_an_interim_overtaken_by_another_process_is_retracted_after_it(fail):
    worker, pub, _, _ = two_processes()
    pub.fail = fail
    interim = EngineResult(text="secret", start_ms=100, end_ms=900, is_final=False)
    if fail:
        with pytest.raises(ConnectionError):
            await worker.handle_result("t1", "s1", interim)
    else:
        await worker.handle_result("t1", "s1", interim)
    last = pub.messages[-1]
    assert [m.type for m in pub.messages][-2:] == ["caption.interim", "caption.retracted"]
    assert last.payload == {"start_ms": 100, "end_ms": 900}


async def test_a_late_span_is_audited_with_counts_and_no_text(telem):
    lt, *_ = make()
    await say(lt, "secret words", 1000, 2000)
    await lt.exclude("t1", "s1", 1900, 2500, "reply")
    (span,) = await telem.events("speech.span_excluded")
    assert (span.tenant_id, span.target, span.outcome, span.attributes) == ("t1", {"session_id": "s1"}, "success", {"segments_affected": 1})
    (retracted,) = [e for e in telem.sunk if e.action == "speech.segments_retracted"]
    assert retracted.target == {"session_id": "s1"} and retracted.attributes == {"count": 1}
    assert "secret" not in span.model_dump_json() + retracted.model_dump_json() and "reply" not in span.model_dump_json()


async def test_a_span_that_takes_nothing_back_has_no_retraction_event(telem):
    lt, *_ = make()
    await lt.exclude("t1", "s1", 0, 100, "reply")
    (span,) = await telem.events("speech.span_excluded")
    assert span.attributes == {"segments_affected": 0}
    assert [e for e in telem.sunk if e.action == "speech.segments_retracted"] == []
