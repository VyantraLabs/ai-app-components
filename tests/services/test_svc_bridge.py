"""Job API to bridge, in process: who asked is recorded in Redis, the event reaches that user."""
from __future__ import annotations

import logging

import fakeredis
import httpx
import pytest
import redis.asyncio
from genflow.fake_temporal import FakeTemporalClient

from aiplane.core.events import job_subject
from aiplane.core.models import Identity, JobEvent
from aiplane.genflow.policies import event_job_id
from aiplane.services import bridge, compose, job_api, jobwatch

BEARER = {"Authorization": "Bearer dev-token"}
JOB_ID = "t1:agenda:k1"


@pytest.fixture
def shared_redis(monkeypatch):
    server = fakeredis.FakeServer()
    monkeypatch.setattr(redis.asyncio, "from_url", lambda url, **kw: fakeredis.FakeAsyncRedis(server=server))
    return server


@pytest.fixture
def captured(monkeypatch):
    """The bus and publisher the real builders made, so the test can drive and read them."""
    made = {}

    async def bus_spy(res):
        made["bus"] = await real_bus(res)
        return made["bus"]

    def publisher_spy(res):
        made["publisher"] = real_publisher(res)
        return made["publisher"]

    real_bus, real_publisher = compose.connect_bus, compose.build_publisher
    monkeypatch.setattr(compose, "connect_bus", bus_spy)
    monkeypatch.setattr(compose, "build_publisher", publisher_spy)
    return made


async def start_job(dev_settings) -> None:
    app, res = await job_api.build_app(dev_settings(redis_url="redis://job-watch"), temporal=FakeTemporalClient())
    body = {"type": "agenda", "idempotency_key": "k1", "inputs": {"doc_ids": ["d1"]}}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
        assert (await client.post("/v1/jobs", json=body, headers=BEARER)).status_code == 202
        assert (await client.post("/v1/jobs", json=body, headers=BEARER)).status_code == 202  # repeat: same job
    await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_job_event_reaches_the_user_who_started_the_job(dev_settings, shared_redis, captured):
    await start_job(dev_settings)
    _, res = (await bridge.build(dev_settings(redis_url="redis://job-watch")))
    event = JobEvent(tenant_id="t1", job_id=JOB_ID, kind="progress", percent=40)
    await captured["bus"].publish(job_subject("t1", event_job_id(JOB_ID), "progress"), event.model_dump(mode="json"))

    [message] = captured["publisher"].messages
    assert message.channel == "durable:t1.user.u1" and message.type == "job.progress"
    assert message.payload["job_id"] == JOB_ID and message.payload["percent"] == 40
    await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_a_pack_outlined_payload_makes_no_message_and_no_warning(dev_settings, shared_redis, captured, caplog):
    await start_job(dev_settings)
    _, res = await bridge.build(dev_settings(redis_url="redis://job-watch"))
    outlined = {"event": "pack.outlined", "tenant_id": "t1", "job_id": JOB_ID, "doc_id": "d1", "sections": 3}
    with caplog.at_level(logging.WARNING):
        await captured["bus"].publish(job_subject("t1", event_job_id(JOB_ID), "outlined"), outlined)
    assert captured["publisher"].messages == []
    assert [r for r in caplog.records if "malformed" in r.getMessage()] == []
    await res.aclose()


async def watch_session_job(shared_redis):
    client = fakeredis.FakeAsyncRedis(server=shared_redis)
    for user in ("u1", "u2"):
        await jobwatch.remember(client)(Identity(tenant_id="t1", user_id=user, session_id="s1"), JOB_ID, None)


@pytest.mark.parametrize(("member", "channels"), [(True, ["durable:t1.user.u1"]), (False, [])])
async def test_a_session_job_event_goes_only_to_watchers_still_in_the_session(
    dev_settings, shared_redis, captured, request, member, channels
):
    if member:
        request.getfixturevalue("session_member")  # the audience port lists u1 and not u2
    await watch_session_job(shared_redis)
    _, res = await bridge.build(dev_settings(redis_url="redis://job-watch"))
    event = JobEvent(tenant_id="t1", job_id=JOB_ID, kind="completed")
    await captured["bus"].publish(job_subject("t1", event_job_id(JOB_ID), "completed"), event.model_dump(mode="json"))
    assert [m.channel for m in captured["publisher"].messages] == channels
    await res.aclose()


async def test_a_job_nobody_recorded_notifies_no_one(dev_settings, shared_redis, captured):
    _, res = await bridge.build(dev_settings(redis_url="redis://job-watch"))
    event = JobEvent(tenant_id="t1", job_id="t1:agenda:other", kind="completed")
    await captured["bus"].publish(job_subject("t1", event_job_id(event.job_id), "completed"), event.model_dump(mode="json"))
    assert captured["publisher"].messages == []
    await res.aclose()


async def test_without_redis_in_dev_the_bridge_tells_nobody(dev_settings, captured):
    _, res = await bridge.build(dev_settings())
    assert any(name.startswith("redis") for name in res.in_memory)
    event = JobEvent(tenant_id="t1", job_id=JOB_ID, kind="completed")
    await captured["bus"].publish(job_subject("t1", event_job_id(JOB_ID), "completed"), event.model_dump(mode="json"))
    assert captured["publisher"].messages == []
    await res.aclose()


async def test_jobwatch_records_each_requester_once_with_a_week_long_expiry():
    redis_client = fakeredis.FakeAsyncRedis()
    remember, lookup = jobwatch.remember(redis_client), jobwatch.lookup(redis_client, None)
    await remember(Identity(tenant_id="t1", user_id="u2"), JOB_ID, None)
    await remember(Identity(tenant_id="t1", user_id="u1"), JOB_ID, None)
    await remember(Identity(tenant_id="t1", user_id="u1"), JOB_ID, None)
    await remember(Identity(tenant_id="t2", user_id="u9"), JOB_ID, None)
    assert await lookup("t1", JOB_ID) == ["u1", "u2"]
    assert await lookup("t2", JOB_ID) == ["u9"] and await lookup("t3", JOB_ID) == []
    assert 0 < await redis_client.ttl(jobwatch._key("t1", JOB_ID)) <= jobwatch.TTL_S
    assert 0 < await redis_client.ttl(f"{jobwatch._key('t1', JOB_ID)}:session") <= jobwatch.TTL_S

