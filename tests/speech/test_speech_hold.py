"""A final is held before it is published, so a span found within the hold stops it."""
import asyncio

import pytest

from aiplane.core.bus import InMemoryBus
from aiplane.core.models import Segment
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    LiveTranscriber,
    VoiceRegistry,
)
from aiplane.speech.store import visible_segments

HOLD = 0.05


class Logged(InMemoryPublisher):
    """Records the order of publishes and history clears; can fail on demand."""

    def __init__(self):
        super().__init__()
        self.log: list[str] = []
        self.fail_segment = 0
        self.fail_clear = 0

    async def publish(self, channel, type, payload):
        if type == "segment" and self.fail_segment:
            self.fail_segment -= 1
            raise ConnectionError("down")
        self.log.append(type)
        await super().publish(channel, type, payload)

    async def history_remove(self, channel):
        if self.fail_clear:
            self.fail_clear -= 1
            raise ConnectionError("down")
        self.log.append("clear")
        await super().history_remove(channel)


def make(hold_s=HOLD, script=()):
    pub, store, bus = Logged(), InMemorySegmentStore(), InMemoryBus()
    lt = LiveTranscriber(
        FakeSpeechEngine(list(script)), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=hold_s
    )
    return lt, pub, store, bus


async def say(lt, text, start, end):
    return await lt.handle_result("t1", "s1", EngineResult(text=text, start_ms=start, end_ms=end))


def texts(pub):
    return [m.payload["text"] for m in pub.messages if m.type == "segment"]


async def test_a_final_recalled_within_the_hold_is_never_published():
    lt, pub, store, bus = make()
    await say(lt, "secret", 0, 1000)
    assert pub.messages == []
    await lt.exclude("t1", "s1", 500, 600, "reply")
    await lt.flush()
    assert "segment" not in pub.log
    assert all(payload["text"] == "" for _, payload in bus.published)
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


async def test_held_finals_keep_their_order():
    lt, pub, _, _ = make()
    for i, word in enumerate(["a", "b", "c"]):
        await say(lt, word, i * 1000, i * 1000 + 900)
    await lt.flush()
    assert texts(pub) == ["a", "b", "c"]


async def test_flush_waits_out_the_hold_and_loses_nothing():
    lt, pub, store, _ = make(hold_s=0.1)
    loop = asyncio.get_running_loop()
    began = loop.time()
    await say(lt, "hello", 0, 1000)
    assert [s.text for s in await store.list("t1", "s1")] == ["hello"]  # stored at once
    assert pub.messages == []
    await lt.flush()
    assert loop.time() - began >= 0.09
    assert texts(pub) == ["hello"]


async def test_run_ends_only_after_the_release():
    final = EngineResult(text="hello", start_ms=0, end_ms=1000)
    lt, pub, _, _ = make(script=[final])
    await lt.run("t1", "s1", await lt.start("s1"))
    assert texts(pub) == ["hello"]


async def test_a_failed_release_stays_raised_keeps_the_offset_below_it_and_a_restart_publishes_it():
    lt, pub, store, bus = make()
    pub.fail_segment = 1
    await say(lt, "a", 0, 900)
    await say(lt, "b", 1000, 1900)
    for _ in range(2):  # sticky
        with pytest.raises(ConnectionError):
            await lt.flush()
    assert texts(pub) == [] and len(await store.list("t1", "s1")) == 2
    assert await store.last_acked_offset_ms("t1", "s1") == 0
    with pytest.raises(ConnectionError):
        await say(lt, "c", 2000, 2900)
    again = LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
    await say(again, "a", 0, 900)  # the replay from the unacknowledged offset
    await say(again, "b", 1000, 1900)
    await again.flush()
    assert texts(pub) == ["a", "b"]


async def test_a_stored_failure_is_raised_by_the_next_result():
    lt, pub, _, _ = make(hold_s=0)
    pub.fail_segment = 1
    await say(lt, "a", 0, 900)
    await lt._release
    with pytest.raises(ConnectionError):
        await say(lt, "b", 1000, 1900)


async def test_a_recall_that_takes_segments_clears_history_before_retracting():
    lt, pub, _, _ = make(hold_s=0)
    await say(lt, "secret", 0, 1000)
    await lt.flush()
    pub.log.clear()
    await lt.exclude("t1", "s1", 500, 600, "reply")
    assert pub.log == ["clear", "caption.retracted", "segment.retracted"]
    assert pub.history_removed == ["durable:t1.session.s1.transcript"]


async def test_a_recall_that_takes_nothing_does_not_clear():
    lt, pub, _, _ = make()
    await lt.exclude("t1", "s1", 500, 600, "reply")
    assert pub.history_removed == [] and pub.log == ["caption.retracted"]


async def test_a_failed_clear_still_retracts_raises_and_clears_again_on_repeat():
    lt, pub, _, _ = make(hold_s=0)
    await say(lt, "secret", 0, 1000)
    await lt.flush()
    pub.log.clear()
    pub.fail_clear = 1
    with pytest.raises(ConnectionError):
        await lt.exclude("t1", "s1", 500, 600, "reply")
    assert pub.log == ["caption.retracted", "segment.retracted"]
    await lt.exclude("t1", "s1", 500, 600, "reply")
    assert pub.log.count("clear") == 1


async def test_the_recheck_after_publishing_clears_before_retracting():
    class Overtaken(Logged):
        other: LiveTranscriber | None = None

        async def publish(self, channel, type, payload):
            other, self.other = self.other, None
            if other is not None and type == "segment":
                await other.exclude("t1", "s1", 0, 2000, "reply")
            await super().publish(channel, type, payload)

    pub, store, bus = Overtaken(), InMemorySegmentStore(), InMemoryBus()
    worker, host = (
        LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
        for _ in range(2)
    )
    pub.other = host
    await say(worker, "secret", 0, 1000)
    await worker.flush()
    assert pub.log[-3:] == ["segment", "clear", "segment.retracted"]


async def test_visible_segments_drop_excluded_covered_and_corrected_rows():
    store = InMemorySegmentStore()

    def row(sid, start, end, **kw):
        return Segment(
            segment_id=sid, tenant_id="t1", session_id="s1", start_ms=start, end_ms=end, text=sid,
            language="en", pass_=kw.get("pass_", "live"), source=kw.get("source", "primary"),
        )

    for r in (
        row("keep", 0, 100), row("gone", 200, 300, source="excluded"), row("covered", 500, 600),
        row("fixed", 0, 100, pass_="corrected"),
    ):
        await store.upsert(r)
    await store.add_span("t1", "s1", 550, 560)
    assert [s.segment_id for s in await visible_segments(store, "t1", "s1")] == ["keep"]


async def test_a_failed_release_is_recorded_without_a_further_result_or_flush():
    lt, pub, store, _ = make()
    pub.fail_segment = 1
    await say(lt, "a", 0, 900)
    await lt._release
    with pytest.raises(ConnectionError):
        await lt.flush()
    assert await store.last_acked_offset_ms("t1", "s1") == 0


async def test_an_excluded_result_in_the_hold_is_acknowledged_when_the_queue_empties():
    lt, _, store, _ = make()
    await lt.exclude("t1", "s1", 3000, 4000, "reply")
    await say(lt, "a", 0, 900)
    await say(lt, "x", 3100, 3500)
    assert await store.last_acked_offset_ms("t1", "s1") == 0
    await lt.flush()
    assert await store.last_acked_offset_ms("t1", "s1") == 3500


async def test_the_offset_is_acknowledged_only_when_the_final_is_released():
    lt, _, store, _ = make()
    await say(lt, "a", 0, 900)
    assert await store.last_acked_offset_ms("t1", "s1") == 0
    await lt.flush()
    assert await store.last_acked_offset_ms("t1", "s1") == 900


async def test_a_replay_after_a_crash_in_the_hold_is_published_again():
    first, _, store, bus = make(hold_s=30)
    await say(first, "a", 0, 900)  # dies before the release; row stored, offset not acknowledged
    pub = Logged()
    second = LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
    await say(second, "a", 0, 900)
    await second.flush()
    assert texts(pub) == ["a"]
    await say(second, "a", 0, 900)  # now acknowledged: a replay is not published again
    await second.flush()
    assert texts(pub) == ["a"]
    first._release.cancel()


async def test_a_second_transcriber_recalling_in_the_hold_stops_the_publish():
    worker, pub, store, bus = make()
    host = LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
    await say(worker, "secret", 0, 1000)
    await host.exclude("t1", "s1", 0, 1000, "reply")
    await worker.flush()
    assert "segment" not in pub.log
    assert [s.source for s in await store.list("t1", "s1")] == ["excluded"]


async def test_a_failed_clear_in_the_recheck_still_retracts_and_does_not_fail_the_release(caplog):
    class ClearFailsAfterText(Logged):
        other: LiveTranscriber | None = None

        async def publish(self, channel, type, payload):
            other, self.other = self.other, None
            if other is not None and type == "segment":
                await other.exclude("t1", "s1", 0, 2000, "reply")
            await super().publish(channel, type, payload)

        async def history_remove(self, channel):
            if "segment" in self.log:
                raise ConnectionError("SECRET detail")
            await super().history_remove(channel)

    pub, store, bus = ClearFailsAfterText(), InMemorySegmentStore(), InMemoryBus()
    worker, host = (
        LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), store, pub, bus, hold_s=0)
        for _ in range(2)
    )
    pub.other = host
    await say(worker, "secret", 0, 1000)
    await worker.flush()  # does not raise
    assert pub.log[-2:] == ["segment", "segment.retracted"]
    assert "ConnectionError" in caplog.text and "SECRET" not in caplog.text
