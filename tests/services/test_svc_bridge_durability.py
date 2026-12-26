"""The bridge's events.durability modes, with a fake NATS client: jetstream sets the stream up, core never touches it."""
import pytest

from aiplane.core import durable
from aiplane.core.bus import NatsBus
from aiplane.services import bridge, compose
from aiplane.services.health import readiness
from aiplane.services.settings import StartupError


class FakeNats:
    is_closed = False

    def __init__(self):
        self.js_calls, self.subscriptions = [], []

    def jetstream(self):
        outer = self

        class Js:
            async def streams_info(self, offset=0):
                outer.js_calls.append("streams_info")
                return []

            async def stream_info(self, name):
                from nats.js.errors import NotFoundError
                raise NotFoundError

            async def add_stream(self, config):
                outer.js_calls.append("add_stream")

            async def add_consumer(self, stream, config):
                outer.js_calls.append("add_consumer")

            async def pull_subscribe(self, subject, durable, stream):
                outer.js_calls.append("pull_subscribe")

                class Sub:
                    async def fetch(self, n, timeout):
                        import asyncio
                        await asyncio.sleep(10)
                return Sub()

        return Js()

    async def subscribe(self, subject, queue="", cb=None):
        self.subscriptions.append((subject, queue))

    async def flush(self, timeout=1):
        pass

    async def drain(self):
        pass


@pytest.fixture
def nats(monkeypatch):
    fake = FakeNats()

    async def connect_bus(res):
        return NatsBus(fake)

    monkeypatch.setattr(compose, "connect_bus", connect_bus)
    return fake


@pytest.mark.usefixtures("session_member")
async def test_jetstream_mode_creates_the_stream_and_a_durable_consumer(dev_settings, nats):
    _, res = await bridge.build(dev_settings(redis_url=None))
    try:
        assert nats.js_calls == ["streams_info", "add_stream", "add_consumer", "pull_subscribe"]
        assert nats.subscriptions == [("ai.*.job.>", "aiplane-bridge")]  # partials stay on the core queue group, job subjects only
        assert (await readiness(res))[1]["events_durability"] == "jetstream"
    finally:
        await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_core_mode_uses_no_jetstream(dev_settings, nats):
    _, res = await bridge.build(dev_settings(redis_url=None, events_durability="core"))
    try:
        assert nats.js_calls == []
        assert (await readiness(res))[1]["events_durability"] == "core"
    finally:
        await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_a_long_lived_transcript_stream_stops_the_bridge(dev_settings, nats, monkeypatch):
    async def refuse(js):
        raise durable.DurableStreamError("stream x captures session subjects with max_age 3600s")

    monkeypatch.setattr(durable, "ensure_stream", refuse)
    with pytest.raises(StartupError, match="max_age"):
        await bridge.build(dev_settings(redis_url=None))
