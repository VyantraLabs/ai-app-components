"""Scheduled source sync: activity, workflow (in-process shim), SourceService adapter, schedules.

The workflow runs through the shim, so retries and event publishing are exercised with real
activities; determinism and the real Schedule API against a server are covered only by the
integration test, which skips when no Temporal server can be started.
"""
from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from shim import WorkflowShim
from temporalio.client import (
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleOverlapPolicy,
)
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

import aiplane.genflow.source_sync as ss
from aiplane.connectors.contracts import Connection, OperationResult
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.genflow import workflows
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import INGEST_QUEUE, sandbox_runner, tenant_priority
from aiplane.genflow.source_sync import (
    SourceSyncActivities,
    SourceSyncInput,
    SourceSyncWorkflow,
    SyncOutcome,
    SyncPlanned,
    SyncRefused,
    ensure_schedule,
    remove_schedule,
    schedule_id,
    source_sync_activities,
)
from aiplane.retrieval.sources import (
    ConnectorLinkAdapter,
    IntakePolicy,
    SourceRef,
    SourceService,
)
from aiplane.wiring import SourceServiceSyncer

# The source tests' world builder lives next to them and is not a package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sources"))
from src_fakes import md
from src_world import ALICE, FOLDER_URL, World

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "connectors"))
from connectors_helpers import StubBroker

TENANT = "t1"


class ScriptedSyncer:
    """Raises or returns the next scripted item on every call."""

    def __init__(self, *script):
        self.script = list(script)
        self.calls = 0

    async def plan(self, tenant_id, source_id, owner):  # the per-item path, for a run that has nothing to do
        return SyncPlanned(status="planned")

    async def next_items(self, tenant_id, source_id, owner, after, limit):
        return []

    async def finish(self, tenant_id, source_id, owner):
        return await self.sync(tenant_id, source_id)

    async def sync(self, tenant_id, source_id):
        self.calls += 1
        step = self.script.pop(0) if len(self.script) > 1 else self.script[0]
        if isinstance(step, Exception):
            raise step
        return step


def run_workflow(monkeypatch, stack, syncer, source_id="s1", tenant_id=TENANT):
    """Run SourceSyncWorkflow in-process with the real sync activity and publish_progress."""
    acts = SimpleNamespace(
        sync_source=SourceSyncActivities(syncer).sync_source,
        publish_progress=GenflowActivities(stack.deps).publish_progress,
    )
    shim = WorkflowShim(acts, schedule_id(tenant_id, source_id))
    shim.unpatched.add("t51-source-sync-items")  # these tests cover the single-activity path of runs started earlier
    monkeypatch.setattr(ss, "workflow", shim)
    monkeypatch.setattr(workflows, "workflow", shim)  # the job slot lives there
    wf = SourceSyncWorkflow()
    return shim, wf, wf.run(SourceSyncInput(tenant_id=tenant_id, source_id=source_id))


def events(stack, kind):
    return [p for s, p in stack.bus.published if s.endswith(f".{kind}")]


# ------------------------------------------------------------------ activity

async def test_activity_returns_the_outcome():
    outcome = SyncOutcome(counts={"ingested": 2, "unchanged": 1}, cursor_stored=True)
    got = await ActivityEnvironment().run(SourceSyncActivities(ScriptedSyncer(outcome)).sync_source, TENANT, "s1")
    assert got == outcome and got.failed == 0


async def test_activity_turns_a_refusal_into_a_non_retryable_error():
    acts = SourceSyncActivities(ScriptedSyncer(SyncRefused("not_authorised")))
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(acts.sync_source, TENANT, "s1")
    assert err.value.non_retryable and err.value.type == "SyncRefused"
    assert "not_authorised" in str(err.value)


async def test_a_run_from_before_per_item_sync_fails_clearly_on_an_image_without_docling(monkeypatch):
    import importlib.util

    real = importlib.util.find_spec
    monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "docling" else real(name, *a))
    syncer = ScriptedSyncer(SyncOutcome(counts={"ingested": 1}))
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(SourceSyncActivities(syncer).sync_source, TENANT, "s1")
    assert err.value.non_retryable and err.value.type == "SyncRefused" and "restart" in str(err.value)
    assert syncer.calls == 0


async def test_activity_lets_other_errors_through_for_retry():
    acts = SourceSyncActivities(ScriptedSyncer(ConnectionError("upstream down")))
    with pytest.raises(ConnectionError):
        await ActivityEnvironment().run(acts.sync_source, TENANT, "s1")


async def test_activity_heartbeats_while_the_sync_runs(monkeypatch):
    import asyncio

    monkeypatch.setattr(ss, "HEARTBEAT_INTERVAL_S", 0.01)

    class Slow:
        async def sync(self, tenant_id, source_id):
            await asyncio.sleep(0.05)
            return SyncOutcome()

    beats = []
    env = ActivityEnvironment()
    env.on_heartbeat = lambda *details: beats.append(details)
    await env.run(SourceSyncActivities(Slow()).sync_source, TENANT, "s1")
    assert len(beats) >= 2 and beats[0] == ("s1",)


def test_worker_gets_the_bound_activity():
    from temporalio import activity

    names = [activity._Definition.must_from_callable(fn).name for fn in source_sync_activities(ScriptedSyncer(SyncOutcome()))]
    assert names == ["sync_source", "plan_sync", "next_sync_items", "stage_sync_item", "commit_sync_item", "finish_sync"]


# ------------------------------------------------------------------ workflow

async def test_success_records_the_outcome_and_publishes_completed(monkeypatch, stack):
    outcome = SyncOutcome(counts={"ingested": 2, "deleted": 1}, cursor_stored=True)
    _, wf, run = run_workflow(monkeypatch, stack, ScriptedSyncer(outcome))
    res = await run
    assert res.state == "completed" and res.outcome == outcome and res.error is None
    assert wf.status().state == "completed" and wf.status().tenant_id == TENANT
    (done,) = events(stack, "completed")
    assert done["detail"]["outcome"]["counts"] == {"ingested": 2, "deleted": 1}
    assert done["job_id"] == schedule_id(TENANT, "s1")


async def test_frozen_source_completes_without_ingesting(monkeypatch, stack):
    _, _, run = run_workflow(monkeypatch, stack, ScriptedSyncer(SyncOutcome(frozen=True)))
    res = await run
    assert res.state == "completed" and res.outcome.frozen and res.outcome.counts == {}


async def test_item_failures_make_the_run_completed_with_gaps(monkeypatch, stack):
    outcome = SyncOutcome(counts={"ingested": 1, "failed": 2})
    _, wf, run = run_workflow(monkeypatch, stack, ScriptedSyncer(outcome))
    res = await run
    assert res.state == "completed_with_gaps" and res.outcome.failed == 2
    assert wf.status().items[0].error == "2 item(s) failed"


async def test_refused_sync_is_not_retried(monkeypatch, stack):
    syncer = ScriptedSyncer(SyncRefused("not_authorised"))
    shim, _, run = run_workflow(monkeypatch, stack, syncer)
    res = await run
    assert syncer.calls == 1 and shim.attempts["sync_source"] == 1
    assert res.state == "failed" and res.outcome is None and "not_authorised" in res.error
    assert events(stack, "failed")[0]["detail"]["error"] == res.error


async def test_transient_errors_are_retried_then_succeed(monkeypatch, stack):
    syncer = ScriptedSyncer(ConnectionError("blip"), ConnectionError("blip"), SyncOutcome(counts={"ingested": 1}))
    shim, _, run = run_workflow(monkeypatch, stack, syncer)
    res = await run
    assert res.state == "completed" and syncer.calls == 3 and shim.attempts["sync_source"] == 3


async def test_transient_errors_stop_at_the_attempt_limit(monkeypatch, stack):
    syncer = ScriptedSyncer(ConnectionError("down"))
    _, _, run = run_workflow(monkeypatch, stack, syncer)
    res = await run
    assert res.state == "failed" and syncer.calls == 3


async def test_lost_progress_event_does_not_fail_a_finished_sync(monkeypatch, stack):
    async def boom(*_):
        raise ConnectionError("bus down")

    stack.bus.publish = boom
    _, _, run = run_workflow(monkeypatch, stack, ScriptedSyncer(SyncOutcome(counts={"ingested": 1})))
    assert (await run).state == "completed"


# ------------------------------------------------------------------ adapter with the real SourceService

def link_ref() -> SourceRef:
    return SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365")


async def registered_world():
    world = World()
    world.folder()
    src = await world.service.register(link_ref(), ALICE)
    await world.service.ingest(src.source_id, ALICE)
    return world, src, SourceServiceSyncer(world.service, world.store)


def spy_on(world) -> list[tuple[str, str | None]]:
    """Record the identity and user token of every connector call from here on."""
    seen: list[tuple[str, str | None]] = []
    original = world.harness.invoke

    async def spy(identity, *args, user_token=None, **kw):
        seen.append((identity.user_id, user_token))
        return await original(identity, *args, user_token=user_token, **kw)

    world.harness.invoke = spy
    return seen


async def test_sync_runs_as_the_sync_identity_without_a_user_token(monkeypatch, stack):
    world, src, syncer = await registered_world()
    h = world.harness
    h.update("f1", md("Revenue changed"), "e-f1-2")
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    seen = spy_on(world)
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "completed" and res.outcome.counts.get("ingested") == 1
    assert seen and set(seen) == {("__source_sync__", None)}  # never the registering user
    assert await world.has(ALICE, "Revenue changed")


async def test_a_service_on_the_interactive_harness_fails_closed_without_any_token(monkeypatch, stack):
    """A mis-wired syncer has no roles and no user token, so the real harness refuses it."""
    world, src, _ = await registered_world()
    manifest = load_manifest(Path(__file__).parents[2] / "config" / "connectors" / "m365.yaml")
    registry = ManifestRegistry()
    registry.approve(manifest, "admin")
    broker, audit = StubBroker(), InMemoryAuditSink()
    harness = DefaultConnectorHarness(registry, InMemoryConnectionStore([Connection(
        connection_id="c-m365", tenant_id=TENANT, connector="m365", version="1", allowed_roles=["member"],
    )]), broker, audit)
    service = SourceService(world.retrieval, {"link": ConnectorLinkAdapter(harness)}, world.store, world.map,
                            IntakePolicy())
    shim, _, run = run_workflow(monkeypatch, stack, SourceServiceSyncer(service, world.store), src.source_id)
    res = await run
    assert res.state == "failed" and shim.attempts["sync_source"] >= 1
    assert broker.calls == [] and all(r.outcome == "denied" for r in audit.records)


async def test_denied_access_is_refused_not_retried(monkeypatch, stack):
    world, src, syncer = await registered_world()
    world.harness.denied_users.add("__source_sync__")
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "failed" and "not_authorised" in res.error
    assert shim.attempts["sync_source"] == 1


async def test_unknown_source_is_refused(monkeypatch, stack):
    _, _, syncer = await registered_world()
    _, _, run = run_workflow(monkeypatch, stack, syncer, "nope")
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error


async def test_another_tenants_source_id_is_refused_as_not_found(monkeypatch, stack):
    world, src, syncer = await registered_world()
    calls_before = len(world.harness.calls)
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id, tenant_id="t2")  # src belongs to t1
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error
    assert shim.attempts["sync_source"] == 1
    assert len(world.harness.calls) == calls_before  # no connector called


async def test_a_source_deleted_mid_run_is_refused_not_retried(monkeypatch, stack):
    world, src, syncer = await registered_world()
    calls_before = len(world.harness.calls)
    original = world.store.get_source

    async def read_then_delete(tenant_id, source_id):
        found = await original(tenant_id, source_id)
        await world.store.delete_source(tenant_id, source_id)  # gone before SourceService.get reads it again
        return found

    world.store.get_source = read_then_delete
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error
    assert shim.attempts["sync_source"] == 1 and len(world.harness.calls) == calls_before


async def test_frozen_source_is_not_read(monkeypatch, stack):
    world, src, syncer = await registered_world()
    await world.service.freeze(src.source_id, ALICE)
    calls_before = len(world.harness.calls)
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "completed" and res.outcome.frozen and len(world.harness.calls) == calls_before


async def test_failed_sync_keeps_the_cursor_until_a_sync_succeeds(monkeypatch, stack):
    world, src, syncer = await registered_world()
    h = world.harness
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"

    h.update("f1", md("Revenue changed again"), "e-f1-2")
    h.fail_items["f1"] = RuntimeError("download failed")
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.outcome.failed == 1 and not res.outcome.cursor_stored
    assert res.state != "completed"
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"

    del h.fail_items["f1"]
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "completed" and res.outcome.cursor_stored
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-2"


# ------------------------------------------------------------------ schedules

class FakeScheduleHandle:
    def __init__(self, client, id):
        self.client, self.id = client, id

    async def update(self, updater):
        self.client.updates.append((self.id, updater(None)))

    async def delete(self):
        if self.id in self.client.missing:
            raise RPCError("not found", RPCStatusCode.NOT_FOUND, b"")
        self.client.deleted.append(self.id)


class FakeClient:
    """Exposes only the client methods the schedule helpers call."""

    def __init__(self, existing=()):
        self.existing = set(existing)
        self.created, self.updates, self.deleted, self.missing = [], [], [], set()

    async def create_schedule(self, id, schedule):
        if id in self.existing:
            raise ScheduleAlreadyRunningError()
        self.created.append((id, schedule))

    def get_schedule_handle(self, id):
        return FakeScheduleHandle(self, id)


async def test_ensure_schedule_spec():
    client = FakeClient()
    await ensure_schedule(client, TENANT, "s1", 900)
    ((sid, sched),) = client.created
    action = sched.action
    assert isinstance(action, ScheduleActionStartWorkflow)
    assert sid == action.id == schedule_id(TENANT, "s1")
    assert action.workflow == "SourceSyncWorkflow" and action.task_queue == INGEST_QUEUE
    assert action.priority == tenant_priority(TENANT, INGEST_QUEUE)
    assert action.priority.priority_key == 3
    assert action.args == [SourceSyncInput(tenant_id=TENANT, source_id="s1")]
    assert [i.every for i in sched.spec.intervals] == [timedelta(seconds=900)]
    assert sched.policy.overlap == ScheduleOverlapPolicy.SKIP
    assert not sched.state.paused


async def test_ensure_schedule_updates_an_existing_schedule():
    client = FakeClient(existing={schedule_id(TENANT, "s1")})
    await ensure_schedule(client, TENANT, "s1", 60)
    ((sid, update),) = client.updates
    assert sid == schedule_id(TENANT, "s1") and client.created == []
    assert [i.every for i in update.schedule.spec.intervals] == [timedelta(seconds=60)]


@pytest.mark.parametrize("interval", [0, -5])
async def test_ensure_schedule_rejects_a_non_positive_interval(interval):
    client = FakeClient()
    with pytest.raises(ValueError):
        await ensure_schedule(client, TENANT, "s1", interval)
    assert client.created == []


async def test_remove_schedule_deletes_and_tolerates_a_missing_one():
    client = FakeClient()
    await remove_schedule(client, TENANT, "s1")
    assert client.deleted == [schedule_id(TENANT, "s1")]
    client.missing.add(schedule_id(TENANT, "s2"))
    await remove_schedule(client, TENANT, "s2")  # already gone: no error


async def test_remove_schedule_surfaces_other_server_errors():
    class Broken(FakeClient):
        def get_schedule_handle(self, id):
            handle = FakeScheduleHandle(self, id)

            async def delete():
                raise RPCError("down", RPCStatusCode.UNAVAILABLE, b"")

            handle.delete = delete
            return handle

    with pytest.raises(RPCError):
        await remove_schedule(Broken(), TENANT, "s1")


def test_schedule_ids_are_per_tenant_and_source():
    assert schedule_id("t1", "s1") == schedule_id("t1", "s1")
    assert len({schedule_id("t1", "s1"), schedule_id("t1", "s2"), schedule_id("t2", "s1")}) == 3


def test_ids_containing_the_old_separator_cannot_collide():
    # Under f"{tenant}:source-sync:{source}" both pairs gave "a:source-sync:b:source-sync:c".
    assert schedule_id("a", "b:source-sync:c") != schedule_id("a:source-sync:b", "c")
    assert schedule_id("a:b", "c") != schedule_id("a", "b:c")


# ------------------------------------------------------------------ Temporal definitions

def test_activity_and_workflow_definitions_are_valid():
    from temporalio.worker import Replayer

    Replayer(workflows=[SourceSyncWorkflow], data_converter=pydantic_data_converter)


async def test_workflow_imports_inside_the_temporal_sandbox():
    from temporalio import workflow
    from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

    for runner in (SandboxedWorkflowRunner(), sandbox_runner()):
        runner.prepare_workflow(workflow._Definition.must_from_class(SourceSyncWorkflow))


@pytest.mark.integration
async def test_schedule_runs_a_sync_on_a_real_server(stack):
    try:
        # The time-skipping test server has no Schedule API; the dev server does.
        env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal dev server unavailable: {exc!s:.120}")
    outcome = SyncOutcome(counts={"ingested": 1})
    syncer = ScriptedSyncer(outcome)
    acts = [*GenflowActivities(stack.deps).all(), *source_sync_activities(syncer)]
    try:
        async with Worker(env.client, task_queue=INGEST_QUEUE, workflows=[SourceSyncWorkflow],
                          activities=acts, workflow_runner=sandbox_runner()):
            await ensure_schedule(env.client, TENANT, "s1", 3600)
            handle = env.client.get_schedule_handle(schedule_id(TENANT, "s1"))
            await handle.trigger(overlap=ScheduleOverlapPolicy.SKIP)
            await env.sleep(timedelta(seconds=5))
            assert syncer.calls >= 1
            await remove_schedule(env.client, TENANT, "s1")
    finally:
        await env.shutdown()
