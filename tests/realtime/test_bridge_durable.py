"""The bridge's durable path: a stable key per event and user, a raise when any user's publish failed."""
import hashlib

import pytest

from aiplane.core.events import job_subject, user_channel
from aiplane.realtime import BusToRealtimeBridge, InMemoryPublisher


class Flaky(InMemoryPublisher):
    def __init__(self, failing=()):
        super().__init__()
        self.failing = set(failing)

    async def notify_user(self, tenant_id, user_id, type, payload, **kw):
        if user_id in self.failing:
            raise OSError("centrifugo down")
        await super().notify_user(tenant_id, user_id, type, payload, **kw)


def event(kind="completed", event_id="run1/act1"):
    body = {"tenant_id": "t", "job_id": "j", "kind": kind, "percent": 100}
    return job_subject("t", "j", kind), {**body, **({"event_id": event_id} if event_id else {})}


def bridge(publisher, users=("u1", "u2"), **kw):
    async def lookup(tenant, job):
        return list(users)

    return BusToRealtimeBridge(lambda *a: None, publisher, lookup, **kw)


async def test_the_key_is_stable_per_event_and_user_and_differs_between_users():
    pub = InMemoryPublisher()
    b = bridge(pub)
    await b.handle(*event(), strict=True)
    await b.handle(*event(), strict=True)  # a redelivery
    expected = [hashlib.sha256(f"run1/act1|{u}".encode()).hexdigest() for u in ("u1", "u2")]
    assert pub.keys == expected + expected
    assert expected[0] != expected[1]
    assert all(m.payload["event_id"] == "run1/act1" for m in pub.messages)


async def test_a_failed_user_raises_after_the_others_were_told():
    pub = Flaky(failing={"u1"})
    with pytest.raises(OSError):
        await bridge(pub).handle(*event(), strict=True)
    assert [m.channel for m in pub.messages] == [user_channel("t", "u2")]


async def test_core_handling_counts_a_failure_and_does_not_raise():
    b = bridge(Flaky(failing={"u1"}))
    await b.handle(*event("progress"))
    assert b.failed_notifications == 1


async def test_without_an_event_id_there_is_no_key():
    pub = InMemoryPublisher()
    await bridge(pub).handle(*event(event_id=None), strict=True)
    assert pub.keys == [None, None]


async def test_the_core_path_leaves_durable_kinds_to_the_consumer_but_not_progress():
    pub = InMemoryPublisher()
    b = bridge(pub, users=("u1",), durable_kinds=("completed", "failed"))
    await b.handle(*event("completed"))
    await b.handle(*event("progress"))
    assert [m.type for m in pub.messages] == ["job.progress"]
    await b.handle(*event("completed"), strict=True)
    assert [m.type for m in pub.messages] == ["job.progress", "job.completed"]


async def test_bridge_counts_delivered_ignored_and_failed_without_ids(telem):
    pub = Flaky(failing={"u1"})
    b = bridge(pub)
    await b.handle(*event("progress"))
    await b.handle("ai.t.job.j.progress", {"x": 1})  # not a progress event
    await bridge(InMemoryPublisher()).handle(*event("progress"))
    pts = {p.attributes["outcome"]: p.value for p in telem.points("aiplane.bridge.events")}
    assert pts == {"failed": 1, "ignored": 1, "delivered": 1}
    (fail,) = telem.points("aiplane.realtime.publish_failures")
    assert fail.value == 1 and not fail.attributes
