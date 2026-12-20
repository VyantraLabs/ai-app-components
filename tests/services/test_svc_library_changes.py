"""The small library changes the service layer needed."""
from __future__ import annotations

import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from genflow.fake_temporal import FakeTemporalClient

from aiplane.agents import api as agents_api
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.bus import InMemoryBus, NatsBus
from aiplane.core.config import load_config
from aiplane.core.models import Identity, JobEvent
from aiplane.genflow import api as genflow_api
from aiplane.genflow.policies import ALL_QUEUES, BULK_QUEUE
from aiplane.genflow.worker import build_workers
from aiplane.realtime import BusToRealtimeBridge, InMemoryPublisher
from aiplane.retrieval import api as retrieval_api
from aiplane_packs.meetings import CONFIG_PATH


class FakeNats:
    def __init__(self):
        self.subscriptions = []
        self.is_closed = False
        self.flushed_with = None

    async def subscribe(self, subject, queue="", cb=None):
        self.subscriptions.append((subject, queue, cb))

    async def flush(self, timeout):
        self.flushed_with = timeout


# ------------------------------------------------------------------ NatsBus

async def test_nats_subscribe_maps_a_prefix_to_a_wildcard_subject_and_a_queue_group():
    nc, received = FakeNats(), []

    async def handler(subject, payload):
        received.append((subject, payload))

    await NatsBus(nc).subscribe("ai.", handler, queue="aiplane-bridge")
    subject, queue, deliver = nc.subscriptions[0]
    assert (subject, queue) == ("ai.>", "aiplane-bridge")
    await deliver(SimpleNamespace(subject="ai.t1.job.j1.progress", data=json.dumps({"kind": "progress"}).encode()))
    assert received == [("ai.t1.job.j1.progress", {"kind": "progress"})]


async def test_nats_subscribe_without_a_queue_group_gets_every_message():
    nc = FakeNats()
    await NatsBus(nc).subscribe("ai.", lambda s, p: None)
    assert nc.subscriptions[0][1] == ""


@pytest.mark.parametrize("data", [b"not json", b"[1, 2]", b'"text"'])
async def test_nats_drops_messages_that_are_not_json_objects(data, caplog):
    nc, received = FakeNats(), []

    async def handler(subject, payload):
        received.append(payload)

    await NatsBus(nc).subscribe("ai.", handler)
    await nc.subscriptions[0][2](SimpleNamespace(subject="ai.t1.job.j1.progress", data=data))
    assert received == [] and "not a JSON object" in caplog.text


async def test_nats_prefix_must_end_with_a_dot():
    with pytest.raises(ValueError, match="end with '.'"):
        await NatsBus(FakeNats()).subscribe("ai", lambda s, p: None)


async def test_nats_exposes_flush_and_closed_for_health_checks():
    nc = FakeNats()
    bus = NatsBus(nc)
    await bus.flush(1.0)
    assert nc.flushed_with == 1.0 and bus.closed is False
    nc.is_closed = True
    assert bus.closed is True


# ------------------------------------------------------------------ bridge

async def test_bridge_start_awaits_an_async_subscribe_and_still_accepts_a_sync_one():
    nc, publisher = FakeNats(), InMemoryPublisher()

    async def nobody(tenant, job):
        return ["u1"]

    await BusToRealtimeBridge(NatsBus(nc).subscribe, publisher, nobody).start()
    assert [s[0] for s in nc.subscriptions] == ["ai.>"]  # a coroutine that was never awaited would leave this empty

    bus = InMemoryBus()
    await BusToRealtimeBridge(bus.subscribe, publisher, nobody).start()
    event = JobEvent(tenant_id="t1", job_id="j1", kind="completed")
    await bus.publish("ai.t1.job.j1.completed", event.model_dump())
    assert len(publisher.messages) == 1


CONFIG = load_config(Path(__file__).parents[2] / "config" / "default.yaml", CONFIG_PATH)


# ------------------------------------------------------------------ job API hook

def job_client(hook):
    verifier = InMemoryTokenVerifier({"tok": Identity(tenant_id="t1", user_id="u1")})
    app = genflow_api.create_app(FakeTemporalClient(), verifier, CONFIG, None, on_job_created=hook)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc")


async def test_on_job_created_runs_after_every_accepted_start_including_a_repeated_key():
    seen = []

    async def hook(identity, job_id, start):
        seen.append((identity.user_id, job_id, start))

    body = {"type": "agenda", "idempotency_key": "k1", "inputs": {"doc_ids": ["d1"]}}
    async with job_client(hook) as client:
        for _ in range(2):
            assert (await client.post("/v1/jobs", json=body, headers={"Authorization": "Bearer tok"})).status_code == 202
    start = seen[0][2]
    assert isinstance(start, str) and seen == [("u1", "t1:agenda:k1", start)] * 2


async def test_on_job_created_is_not_called_for_a_rejected_request():
    seen = []

    async def hook(identity, job_id, start):
        seen.append(job_id)

    async with job_client(hook) as client:
        bad = {"type": "nope", "idempotency_key": "k1"}
        assert (await client.post("/v1/jobs", json=bad, headers={"Authorization": "Bearer tok"})).status_code == 422
    assert seen == []


# ------------------------------------------------------------------ worker and health routes

def test_build_workers_passes_the_activity_cap_to_each_worker(monkeypatch):
    created = []
    monkeypatch.setattr("aiplane.genflow.worker.Worker", lambda client, **kw: created.append(kw) or kw)
    monkeypatch.setattr("aiplane.genflow.worker.sandbox_runner", lambda: None)
    monkeypatch.setattr("aiplane.genflow.worker.GenflowActivities", lambda deps: SimpleNamespace(all=list))
    build_workers(object(), SimpleNamespace(config=CONFIG), (BULK_QUEUE,), 5)
    build_workers(object(), SimpleNamespace(config=CONFIG), (BULK_QUEUE,))
    assert [c["max_concurrent_activities"] for c in created] == [5, None]


def test_build_workers_passes_the_graceful_shutdown_timeout_to_each_worker(monkeypatch):
    created = []
    monkeypatch.setattr("aiplane.genflow.worker.Worker", lambda client, **kw: created.append(kw) or kw)
    monkeypatch.setattr("aiplane.genflow.worker.sandbox_runner", lambda: None)
    monkeypatch.setattr("aiplane.genflow.worker.GenflowActivities", lambda deps: SimpleNamespace(all=list))
    build_workers(object(), SimpleNamespace(config=CONFIG), ALL_QUEUES, graceful_shutdown_timeout=timedelta(seconds=90))
    build_workers(object(), SimpleNamespace(config=CONFIG), (BULK_QUEUE,))
    assert [c["graceful_shutdown_timeout"] for c in created] == [timedelta(seconds=90)] * len(ALL_QUEUES) + [timedelta(0)]


def test_the_component_apis_no_longer_serve_healthz():
    verifier = InMemoryTokenVerifier({})
    paths = {
        route.path
        for app in (retrieval_api.create_app(object(), verifier), agents_api.create_app(object(), verifier))
        for route in app.routes
    }
    assert "/healthz" not in paths
