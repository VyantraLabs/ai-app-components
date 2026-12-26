import builtins

import pytest

from aiplane.core.bus import InMemoryBus, NatsBus
from aiplane.core.ports import EventBus


async def test_in_memory_bus_prefix_dispatch():
    bus = InMemoryBus()
    assert isinstance(bus, EventBus)
    got = []

    async def h(subject, payload):
        got.append((subject, payload))

    bus.subscribe("ai.t1.", h)
    await bus.publish("ai.t1.job.j.done", {"a": 1})
    await bus.publish("ai.t2.job.j.done", {"a": 2})
    assert got == [("ai.t1.job.j.done", {"a": 1})]
    assert len(bus.published) == 2


async def test_nats_missing_raises_clear_import_error(monkeypatch):
    real = builtins.__import__

    def fake(name, *a, **k):
        if name == "nats":
            raise ImportError("no nats")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake)
    with pytest.raises(ImportError, match="nats-py"):
        await NatsBus.connect("nats://x")


async def test_nats_publish_serialises_json():
    sent = []

    class Client:
        async def publish(self, subject, data, headers=None):
            sent.append((subject, data, headers))

    bus = NatsBus(Client())
    assert isinstance(bus, EventBus)
    await bus.publish("s", {"k": 1})
    assert sent[0][:2] == ("s", b'{"k": 1}') and set(sent[0][2]) == {"aiplane-published-at"}


async def test_nats_connect_reconnects_forever(monkeypatch):
    # the default (60 attempts, about 2 minutes) closes the client for good after a longer NATS outage; the pod then stays unready
    import nats

    seen = {}

    async def fake_connect(url, **kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(nats, "connect", fake_connect)
    await NatsBus.connect("nats://x")
    assert seen["max_reconnect_attempts"] == -1


async def test_nats_publish_sets_the_message_id_header_only_with_an_event_id():
    sent = []

    class Client:
        async def publish(self, subject, data, headers=None):
            sent.append(headers)

    bus = NatsBus(Client())
    await bus.publish("s", {"event_id": "run/7"})
    await bus.publish("s", {"event_id": ""})
    await bus.publish("s", {"k": 1})
    assert [h.get("Nats-Msg-Id") for h in sent] == ["run/7", None, None]
