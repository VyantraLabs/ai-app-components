"""The STT adapter against a fake built on the SDK's own STT, RecognizeStream and event types."""
import asyncio
import traceback

import pytest

pytest.importorskip("livekit.agents")

from livekit.agents import APIConnectionError, APIConnectOptions, stt

from aiplane.speech import LiveKitSttEngine, SpeechEngineError

PCM = b"\x01\x00" * 1600  # 100 ms
FINAL = stt.SpeechEventType.FINAL_TRANSCRIPT
INTERIM = stt.SpeechEventType.INTERIM_TRANSCRIPT


def event(kind, text="hi", start=0.1, end=0.5, **kw):
    data = stt.SpeechData(language="en", text=text, start_time=start, end_time=end, **kw)
    return stt.SpeechEvent(type=kind, alternatives=[data])


class Stream(stt.RecognizeStream):
    """Emits one scripted batch after the first frame; records what was pushed."""

    def __init__(self, owner, script, **kw):
        self.owner, self.script = owner, script
        self.frames = []
        super().__init__(stt=owner, **kw)

    async def _run(self):
        async for item in self._input_ch:
            if isinstance(item, self._FlushSentinel):
                continue
            self.frames.append(item)
            if len(self.frames) == 1:
                if isinstance(self.script, Exception):
                    raise self.script
                for ev in self.script:
                    self._event_ch.send_nowait(ev)


class FakeSTT(stt.STT):
    def __init__(self, *scripts, streaming=True):
        super().__init__(capabilities=stt.STTCapabilities(streaming=streaming, interim_results=True))
        self.scripts = list(scripts)
        self.streams: list[Stream] = []
        self.languages: list[object] = []

    async def _recognize_impl(self, *a, **kw):
        raise NotImplementedError

    def stream(self, *, language=None, conn_options=stt.stt.DEFAULT_API_CONNECT_OPTIONS):
        self.languages.append(language)
        self.streams.append(Stream(self, self.scripts.pop(0), conn_options=conn_options))
        return self.streams[-1]


async def collect(engine, handle):
    return [r async for r in engine.results(handle)]


def test_a_non_streaming_stt_is_rejected():
    with pytest.raises(ValueError, match="streaming"):
        LiveKitSttEngine(FakeSTT(streaming=False))


async def test_events_are_mapped_and_results_end_after_close():
    fake = FakeSTT([
        stt.SpeechEvent(type=stt.SpeechEventType.START_OF_SPEECH),
        event(INTERIM, "hel"),
        event(INTERIM, "untimed", start=0, end=0),
        event(FINAL, "  "),
        event(FINAL, "hello", confidence=0.9, speaker_id="0"),
    ])
    engine = LiveKitSttEngine(fake)
    handle = await engine.start_stream("s1", "fr")
    consumer = asyncio.create_task(collect(engine, handle))
    await engine.push_audio(handle, PCM, 7000)
    await engine.close(handle)
    await engine.close(handle)
    got = await asyncio.wait_for(consumer, 5)
    assert [(r.text, r.is_final, r.start_ms, r.end_ms) for r in got] == [
        ("hel", False, 7100, 7500), ("hello", True, 7100, 7500),
    ]
    assert (got[1].confidence, got[1].engine_speaker) == (0.9, "0")
    assert fake.languages == ["fr"]
    frame = fake.streams[0].frames[0]
    assert (frame.sample_rate, frame.num_channels, frame.samples_per_channel) == (16000, 1, 1600)


async def test_a_gap_in_the_audio_starts_a_new_stream_so_times_stay_in_session_time():
    fake = FakeSTT([event(FINAL, "one")], [event(FINAL, "two")])
    engine = LiveKitSttEngine(fake)
    handle = await engine.start_stream("s1", None)
    consumer = asyncio.create_task(collect(engine, handle))
    for offset in (1000, 1100, 60_000):  # contiguous, then a muted minute
        await engine.push_audio(handle, PCM, offset)
    await engine.close(handle)
    got = await asyncio.wait_for(consumer, 5)
    assert [(r.text, r.start_ms) for r in got] == [("one", 1100), ("two", 60_100)]
    assert [len(s.frames) for s in fake.streams] == [2, 1]


async def test_a_final_without_timestamps_fails_rather_than_dodging_excluded_spans():
    engine = LiveKitSttEngine(FakeSTT([event(FINAL, "secret words", start=0, end=0)]))
    handle = await engine.start_stream("s1", None)
    await engine.push_audio(handle, PCM, 0)
    with pytest.raises(SpeechEngineError, match="timestamps") as info:
        await asyncio.wait_for(collect(engine, handle), 5)
    assert "secret" not in str(info.value)


async def test_push_after_close_raises():
    engine = LiveKitSttEngine(FakeSTT([]))
    handle = await engine.start_stream("s1", None)
    await engine.close(handle)
    with pytest.raises(SpeechEngineError, match="closed"):
        await engine.push_audio(handle, PCM, 0)


async def test_a_failed_run_closes_the_runs_queued_behind_it():
    fake = FakeSTT(ValueError("boom"), [])
    engine = LiveKitSttEngine(fake)
    handle = await engine.start_stream("s1", None)
    await engine.push_audio(handle, PCM, 0)
    await engine.push_audio(handle, PCM, 60_000)
    with pytest.raises(SpeechEngineError):
        await asyncio.wait_for(collect(engine, handle), 5)
    assert all(s._task.done() for s in fake.streams)
    with pytest.raises(SpeechEngineError, match="closed"):
        await engine.push_audio(handle, PCM, 60_100)


async def test_times_stay_session_relative_after_a_plugin_retry():
    class Flaky(Stream):
        attempts = 0
        first_read = None

        async def _run(self):
            self.attempts += 1
            async for item in self._input_ch:
                if isinstance(item, self._FlushSentinel):
                    continue
                if self.attempts == 1:
                    raise APIConnectionError("dropped")
                if self.first_read is None:
                    self.first_read = item.data[0]  # frame number
                    # as plugins do: provider time (0 = first frame read) plus the offset
                    start = self.start_time_offset
                    self._event_ch.send_nowait(event(FINAL, "after", start, start + 0.1))

    class Retrying(FakeSTT):
        def stream(self, **kw):
            self.streams.append(
                Flaky(self, [], conn_options=APIConnectOptions(max_retry=1, retry_interval=0))
            )
            return self.streams[-1]

    fake = Retrying()
    engine = LiveKitSttEngine(fake)
    handle = await engine.start_stream("s1", None)
    consumer = asyncio.create_task(collect(engine, handle))
    for n in range(6):  # paced like live audio: the SDK re-anchors on wall-clock time
        await engine.push_audio(handle, n.to_bytes(2, "little") * 1600, 5000 + 100 * n)
        await asyncio.sleep(0.1)
    await engine.close(handle)
    [result] = await asyncio.wait_for(consumer, 5)
    stream = fake.streams[0]
    assert stream.attempts == 2 and stream.first_read > 0
    assert result.start_ms == pytest.approx(5000 + 100 * stream.first_read, abs=60)


async def test_engine_errors_surface_without_their_message():
    engine = LiveKitSttEngine(FakeSTT(ValueError("401 for api_key=sk-secret")))
    handle = await engine.start_stream("s1", None)
    await engine.push_audio(handle, PCM, 0)
    with pytest.raises(SpeechEngineError, match="ValueError") as info:
        await asyncio.wait_for(collect(engine, handle), 5)
    assert "sk-secret" not in "".join(traceback.format_exception(info.value))
    await engine.close(handle)
