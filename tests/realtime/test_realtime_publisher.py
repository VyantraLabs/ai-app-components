import json

import httpx
import pytest

from aiplane.core.bus import InMemoryBus
from aiplane.core.events import job_subject
from aiplane.core.models import JobEvent
from aiplane.realtime import (
    BusToRealtimeBridge,
    InMemoryPublisher,
    PublishError,
    RealtimePublisher,
)


def make(handler, **kw):
    sleeps: list[float] = []

    async def sleep(s):
        sleeps.append(s)

    pub = RealtimePublisher(
        "http://cf:8000", "key", httpx.MockTransport(handler), sleep=sleep, clock=lambda: 5.0, **kw
    )
    return pub, sleeps


async def test_envelope_and_auth_header():
    seen = []

    def handler(req: httpx.Request):
        seen.append(req)
        return httpx.Response(200, json={"result": {"offset": 1, "epoch": "e"}})

    pub, _ = make(handler)
    await pub.publish_durable("t1", "s1", "transcript", "segment", {"text": "hi"})
    req = seen[0]
    assert req.url.path == "/api/publish" and req.headers["X-API-Key"] == "key"
    body = json.loads(req.content)
    assert body["channel"] == "durable:t1.session.s1.transcript"
    assert body["data"] == {
        "channel": "durable:t1.session.s1.transcript", "type": "segment", "payload": {"text": "hi"}, "ts": 5.0,
    }


async def test_ephemeral_and_user_channels():
    pub = InMemoryPublisher()
    await pub.publish_ephemeral("t1", "s1", "captions", "interim", {"t": "x"})
    await pub.notify_user("t1", "u1", "job.completed", {})
    assert [m.channel for m in pub.messages] == ["ephemeral:t1.session.s1.captions", "durable:t1.user.u1"]


async def test_retry_on_5xx_with_same_idempotency_key_and_backoff():
    keys = []

    def handler(req):
        keys.append(json.loads(req.content)["idempotency_key"])
        if len(keys) < 3:
            return httpx.Response(503)
        return httpx.Response(200, json={"result": {}})

    pub, sleeps = make(handler)
    await pub.publish("durable:t1.session.s1.chat", "m", {})
    assert len(keys) == 3 and len(set(keys)) == 1
    assert sleeps == [0.2, 0.4]


async def test_gives_up_after_three_attempts():
    pub, _ = make(lambda r: httpx.Response(500))
    with pytest.raises(PublishError):
        await pub.publish("durable:t1.session.s1.chat", "m", {})


async def test_4xx_and_permanent_body_errors_do_not_retry():
    calls = []

    def h401(req):
        calls.append(1)
        return httpx.Response(401)

    pub, _ = make(h401)
    with pytest.raises(PublishError):
        await pub.publish("c", "m", {})
    assert len(calls) == 1

    def h_err(req):
        calls.append(1)
        return httpx.Response(200, json={"error": {"code": 102, "message": "unknown channel"}})

    pub, _ = make(h_err)
    with pytest.raises(PublishError):
        await pub.publish("c", "m", {})
    assert len(calls) == 2


async def test_temporary_body_error_retries():
    n = []

    def handler(req):
        n.append(1)
        if len(n) == 1:
            return httpx.Response(200, json={"error": {"code": 100, "message": "x", "temporary": True}})
        return httpx.Response(200, json={"result": {}})

    pub, _ = make(handler)
    await pub.publish("c", "m", {})
    assert len(n) == 2


async def test_bridge_maps_job_events_to_user_notifications():
    bus, pub = InMemoryBus(), InMemoryPublisher()

    async def lookup(tenant, job):
        return ["u1", "u2"] if job == "j1" else []

    await BusToRealtimeBridge(bus.subscribe, pub, lookup).start()
    ev = JobEvent(tenant_id="t1", job_id="j1", kind="progress", percent=40, detail={"x": 1})
    await bus.publish("ai.t1.job.j1.progress", ev.model_dump())
    await bus.publish("ai.t1.job.j9.progress", ev.model_copy(update={"job_id": "j9"}).model_dump())
    await bus.publish("ai.t1.session.s1.transcript", {"junk": 1})
    assert [m.channel for m in pub.messages] == ["durable:t1.user.u1", "durable:t1.user.u2"]
    first = pub.messages[0]
    assert first.type == "job.progress"
    assert first.payload == {"job_id": "j1", "kind": "progress", "percent": 40, "detail": {"x": 1}}


async def test_bridge_keeps_notifying_when_one_user_fails(caplog):
    import logging

    class Flaky(InMemoryPublisher):
        async def notify_user(self, tenant_id, user_id, type, payload):
            if user_id == "bad.user@secret":
                raise RuntimeError("boom bad.user@secret")
            await super().notify_user(tenant_id, user_id, type, payload)

    bus, pub = InMemoryBus(), Flaky()

    async def lookup(tenant, job):
        return ["ok1", "bad.user@secret", "ok2"]

    bridge = BusToRealtimeBridge(bus.subscribe, pub, lookup)
    await bridge.start()
    ev = JobEvent(tenant_id="t1", job_id="j1", kind="progress", percent=1, detail={})
    with caplog.at_level(logging.DEBUG):
        await bus.publish("ai.t1.job.j1.progress", ev.model_dump())
    assert [m.channel for m in pub.messages] == ["durable:t1.user.ok1", "durable:t1.user.ok2"]
    assert bridge.failed_notifications == 1
    text = "\n".join(r.getMessage() + str(r.exc_info) for r in caplog.records)
    assert "bad.user" not in text and "secret" not in text and "RuntimeError" in text


async def test_bridge_lets_cancellation_propagate():
    import asyncio

    class Cancelling(InMemoryPublisher):
        async def notify_user(self, tenant_id, user_id, type, payload):
            raise asyncio.CancelledError

    async def lookup(tenant, job):
        return ["u1", "u2"]

    bridge = BusToRealtimeBridge(InMemoryBus().subscribe, Cancelling(), lookup)
    ev = JobEvent(tenant_id="t1", job_id="j1", kind="progress", percent=1, detail={})
    with pytest.raises(asyncio.CancelledError):
        await bridge.handle("ai.t1.job.j1.progress", ev.model_dump())
    assert bridge.failed_notifications == 0


async def test_bridge_lookup_failure_propagates():
    async def lookup(tenant, job):
        raise RuntimeError("db down")

    bridge = BusToRealtimeBridge(InMemoryBus().subscribe, InMemoryPublisher(), lookup)
    ev = JobEvent(tenant_id="t1", job_id="j1", kind="progress", percent=1, detail={})
    with pytest.raises(RuntimeError):
        await bridge.handle("ai.t1.job.j1.progress", ev.model_dump())


async def test_history_remove_body_header_and_fake():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, json={})

    pub, _ = make(handler)
    await pub.clear_history("t1", "s1", "transcript")
    assert seen[0].url.path == "/api/history_remove" and seen[0].headers["X-API-Key"] == "key"
    assert json.loads(seen[0].content) == {"channel": "durable:t1.session.s1.transcript"}
    fake = InMemoryPublisher()
    await fake.clear_history("t1", "s1", "transcript")
    assert fake.history_removed == ["durable:t1.session.s1.transcript"] and fake.messages == []


async def test_history_remove_retries_then_fails_and_reports_error_objects():
    calls = []

    def flaky(req):
        calls.append(1)
        return httpx.Response(503 if len(calls) < 3 else 200, json={})

    pub, sleeps = make(flaky)
    await pub.history_remove("c")
    assert len(calls) == 3 and sleeps == [0.2, 0.4]

    pub, _ = make(lambda r: httpx.Response(200, json={"error": {"code": 102, "message": "no"}}))
    with pytest.raises(PublishError):
        await pub.history_remove("c")
    pub, _ = make(lambda r: httpx.Response(500))
    with pytest.raises(PublishError):
        await pub.history_remove("c")


async def test_bridge_only_reads_the_fixed_type_segment_and_matching_tenant(caplog):
    import logging

    pub = InMemoryPublisher()

    async def lookup(tenant, job):
        return ["u1"]

    bridge = BusToRealtimeBridge(InMemoryBus().subscribe, pub, lookup)
    ev = JobEvent(tenant_id="t1", job_id="j1", kind="progress", percent=1, detail={"secret": "S3CR3T"}).model_dump()
    await bridge.handle("ai.t1.session.job.transcript", ev)  # `job` is a session id here
    await bridge.handle("ai.job.audit.connector", ev)  # `job` is a tenant here
    assert pub.messages == [] and bridge.dropped_events == 0
    with caplog.at_level(logging.DEBUG):
        await bridge.handle("ai.other.job.j1.progress", ev)  # payload says t1, subject says other
    assert pub.messages == [] and bridge.dropped_events == 1
    assert "S3CR3T" not in "\n".join(r.getMessage() for r in caplog.records)
    await bridge.handle(job_subject("t.1", "j1", "progress"), {**ev, "tenant_id": "t.1"})  # dotted tenant matches encoded form
    assert len(pub.messages) == 1


async def test_unsubscribe_body_retries_and_surfaces_failure(caplog):
    calls = []

    def handler(req):
        calls.append(req)
        return httpx.Response(503 if len(calls) < 2 else 200, json={})

    pub, sleeps = make(handler)
    await pub.unsubscribe("durable:t1.session.s1.transcript", "u1")
    assert calls[-1].url.path == "/api/unsubscribe" and calls[-1].headers["X-API-Key"] == "key"
    assert json.loads(calls[-1].content) == {"channel": "durable:t1.session.s1.transcript", "user": "u1"}
    assert len(calls) == 2 and sleeps == [0.2]
    pub, _ = make(lambda r: httpx.Response(500))
    with pytest.raises(PublishError) as exc:
        await pub.unsubscribe("c", "u-secret-id")
    assert "u-secret-id" not in str(exc.value)
    fake = InMemoryPublisher()
    await fake.unsubscribe("c", "u1")
    assert fake.unsubscribed == [("c", "u1")] and fake.messages == []
