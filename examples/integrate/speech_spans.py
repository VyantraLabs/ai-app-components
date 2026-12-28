"""Excluded speech never becomes a published segment: a fake engine, an excluded span, in-memory stores."""
import asyncio

from aiplane.core.bus import InMemoryBus
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    LiveTranscriber,
    VoiceRegistry,
)


class PrintPublisher:  # a SegmentPublisher: in a deployment, aiplane.realtime.RealtimePublisher
    def __init__(self):
        self.durable = []

    async def publish_durable(self, tenant_id, session_id, suffix, type, payload):
        self.durable.append(payload.get("text"))

    async def publish_ephemeral(self, tenant_id, session_id, suffix, type, payload):
        pass

    async def clear_history(self, tenant_id, session_id, suffix):
        pass


async def main():
    spans = ExcludedSpans()
    spans.add(2000, 4000, "reply")  # for example the assistant speaking
    script = [EngineResult(text="hello team", start_ms=0, end_ms=1500), EngineResult(text="assistant answer", start_ms=2000, end_ms=3800)]
    store, publisher = InMemorySegmentStore(), PrintPublisher()
    live = LiveTranscriber(FakeSpeechEngine(script), spans, VoiceRegistry(), store, publisher, InMemoryBus(), hold_s=0)
    handle = await live.start("s1", "en")
    await live.run("acme", "s1", handle)
    print("stored:", [(s.text, s.source) for s in await store.list("acme", "s1")])
    print("published:", publisher.durable)


asyncio.run(main())
