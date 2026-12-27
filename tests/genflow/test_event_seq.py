"""Job events carry an optional per-job `seq` (>= 1): assigned by the workflow, so it needs no cache and survives republish."""
from __future__ import annotations

import pytest
from conftest import TENANT
from pydantic import ValidationError
from shim import install
from temporalio.testing import ActivityEnvironment

from aiplane.core.bus import InMemoryBus
from aiplane.core.models import JobEvent
from aiplane.genflow.orchestration import StatusTracker
from aiplane.genflow.types import PackIngestInput
from aiplane.genflow.workflows import PackIngestWorkflow
from aiplane.realtime import BusToRealtimeBridge, InMemoryPublisher


def test_an_event_without_seq_is_still_valid_and_old_payloads_load():
    assert JobEvent(tenant_id="t", job_id="j", kind="progress").seq is None
    assert JobEvent.model_validate({"tenant_id": "t", "job_id": "j", "kind": "failed", "future": 1}).seq is None
    assert JobEvent(tenant_id="t", job_id="j", kind="progress", seq=1).seq == 1


@pytest.mark.parametrize("bad", [0, -1])
def test_seq_below_one_is_refused(bad):
    with pytest.raises(ValidationError):
        JobEvent(tenant_id="t", job_id="j", kind="progress", seq=bad)


def test_a_tracker_counts_from_one_and_trackers_are_independent():
    a, b = StatusTracker(), StatusTracker()
    assert [a.next_seq(), a.next_seq(), b.next_seq(), a.next_seq()] == [1, 2, 1, 3]


def seqs_of(stack, job_id):
    return [p["seq"] for _, p in stack.bus.published if p.get("kind") and p["job_id"] == job_id]


async def test_a_workflows_events_have_strictly_increasing_seq_across_kinds(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:pack_ingest:k1")
    await PackIngestWorkflow().run(PackIngestInput(tenant_id=TENANT, doc_ids=["docA", "docB"]))
    got = seqs_of(stack, "t1:pack_ingest:k1")
    assert len(got) >= 2 and got == list(range(1, len(got) + 1))
    assert [p["kind"] for _, p in stack.bus.published if p.get("kind")][-1] == "completed"


async def test_two_jobs_count_independently(monkeypatch, acts, stack):
    for job in ("t1:pack_ingest:k1", "t1:pack_ingest:k2"):
        install(monkeypatch, acts, job)
        await PackIngestWorkflow().run(PackIngestInput(tenant_id=TENANT, doc_ids=["docA"]))
    assert seqs_of(stack, "t1:pack_ingest:k1") == seqs_of(stack, "t1:pack_ingest:k2") != []


async def test_a_republished_event_keeps_its_seq(acts, stack):
    event = JobEvent(tenant_id=TENANT, job_id="t1:insights:k", kind="completed", seq=7)
    env = ActivityEnvironment()
    await env.run(acts.publish_progress, event)
    await env.run(acts.publish_progress, event)  # an activity retry
    assert [p["seq"] for _, p in stack.bus.published] == [7, 7]


async def test_the_bridge_carries_seq_to_the_client_and_omits_it_when_absent():
    bus, pub = InMemoryBus(), InMemoryPublisher()

    async def lookup(tenant, job):
        return ["u1"]

    await BusToRealtimeBridge(bus.subscribe, pub, lookup).start()
    await bus.publish("ai.t1.job.j1.progress", JobEvent(tenant_id="t1", job_id="j1", kind="progress", seq=3).model_dump())
    await bus.publish("ai.t1.job.j1.progress", JobEvent(tenant_id="t1", job_id="j1", kind="progress").model_dump())
    assert pub.messages[0].payload["seq"] == 3 and "seq" not in pub.messages[1].payload
