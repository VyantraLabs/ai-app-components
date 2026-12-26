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


@pytest.mark.usefixtures("session_member")
async def test_a_completed_event_reaches_the_user_once_through_the_durable_consumer(dev_settings, nats, monkeypatch):
    """`ai.*.job.>` also carries completed/failed on core NATS; only the durable consumer may deliver them."""
    import asyncio
    import json

    core_cb, made = [], {}

    async def subscribe(subject, queue="", cb=None):
        core_cb.append(cb)

    nats.subscribe = subscribe

    class Msg:
        def __init__(self, subject, kind):
            self.subject, self.data = subject, json.dumps({"tenant_id": "t1", "job_id": "j1", "kind": kind, "percent": 100}).encode()
            self.acked = False

        async def ack(self):
            self.acked = True

    completed, progress = Msg("ai.t1.job.j1.completed", "completed"), Msg("ai.t1.job.j1.progress", "progress")
    fetched = asyncio.Event()

    class Sub:
        async def fetch(self, n, timeout):
            if fetched.is_set():
                await asyncio.sleep(10)
            fetched.set()
            return [completed]

    real_js = nats.jetstream

    def js():
        j = real_js()
        j.pull_subscribe = lambda *a, **k: _async(Sub())
        return j

    async def _async(v):
        return v

    nats.jetstream = js
    real_publisher = compose.build_publisher
    monkeypatch.setattr(compose, "build_publisher", lambda res: made.setdefault("p", real_publisher(res)))

    async def lookup(tenant, job):
        return ["u1"]

    monkeypatch.setattr(bridge.jobwatch, "lookup", lambda *a: lookup)
    monkeypatch.setattr(compose, "open_redis", lambda res: object())
    _, res = await bridge.build(dev_settings(redis_url="redis://x"))
    try:
        for _ in range(100):  # the durable consumer acks after the handler returns
            if completed.acked:
                break
            await asyncio.sleep(0.01)
        assert completed.acked
        for m in (completed, progress):  # the core subscription sees both
            await core_cb[0](m)
        assert [m.type for m in made["p"].messages] == ["job.completed", "job.progress"]  # completed once, not twice
    finally:
        await res.aclose()
