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
from aiplane.connectors.contracts import OperationResult
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import INGEST_QUEUE, sandbox_runner
from aiplane.genflow.source_sync import (
    SourceSyncActivities,
    SourceSyncInput,
    SourceSyncWorkflow,
    SyncOutcome,
    SyncRefused,
    ensure_schedule,
    remove_schedule,
    schedule_id,
    source_sync_activities,
)
from aiplane.retrieval.sources import SourceRef
from aiplane.wiring import SourceServiceSyncer

# The source tests' world builder lives next to them and is not a package.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sources"))
from src_fakes import md
from src_world import ALICE, FOLDER_URL, World

TENANT = "t1"


class ScriptedSyncer:
    """Raises or returns the next scripted item on every call."""

    def __init__(self, *script):
        self.script = list(script)
        self.calls = 0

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
    monkeypatch.setattr(ss, "workflow", shim)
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
    acts = SourceSyncActivities(ScriptedSyncer(SyncRefused("no_user_token")))
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(acts.sync_source, TENANT, "s1")
    assert err.value.non_retryable and err.value.type == "SyncRefused"
    assert "no_user_token" in str(err.value)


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

    (fn,) = source_sync_activities(ScriptedSyncer(SyncOutcome()))
    assert activity._Definition.must_from_callable(fn).name == "sync_source"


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


async def registered_world(tokens: dict[str, str | None]):
    world = World()
    world.folder()
    src = await world.service.register(link_ref(), ALICE)
    await world.service.ingest(src.source_id, ALICE)
    asked: list[tuple[str, str]] = []

    async def lookup(tenant_id, user_id):
        asked.append((tenant_id, user_id))
        return tokens.get(user_id)

    return world, src, SourceServiceSyncer(world.service, world.store, lookup), asked


async def test_sync_runs_as_the_registering_user_with_their_token(monkeypatch, stack):
    world, src, syncer, asked = await registered_world({"alice": "tok-alice", "bob": "tok-bob"})
    h = world.harness
    h.update("f1", md("Revenue changed"), "e-f1-2")
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    seen = []
    original = world.harness.invoke

    async def spy(identity, *args, user_token=None, **kw):
        seen.append((identity.user_id, user_token))
        return await original(identity, *args, user_token=user_token, **kw)

    world.harness.invoke = spy
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "completed" and res.outcome.counts.get("ingested") == 1
    assert asked == [("t1", "alice")]
    assert seen and set(seen) == {("alice", "tok-alice")}
    assert await world.has(ALICE, "Revenue changed")


async def test_no_user_token_fails_closed_without_touching_the_source(monkeypatch, stack):
    world, src, syncer, asked = await registered_world({"bob": "tok-bob"})  # no token for alice
    calls_before = len(world.harness.calls)
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "failed" and "no_user_token" in res.error
    assert shim.attempts["sync_source"] == 1
    assert asked == [("t1", "alice")]  # never asked for anyone else's token
    assert len(world.harness.calls) == calls_before  # no connector call was made


async def test_denied_access_is_refused_not_retried(monkeypatch, stack):
    world, src, syncer, _ = await registered_world({"alice": "tok-alice"})
    world.harness.denied_users.add("alice")
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "failed" and "not_authorised" in res.error
    assert shim.attempts["sync_source"] == 1


async def test_unknown_source_is_refused(monkeypatch, stack):
    _, _, syncer, _ = await registered_world({"alice": "tok-alice"})
    _, _, run = run_workflow(monkeypatch, stack, syncer, "nope")
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error


async def test_another_tenants_source_id_is_refused_as_not_found(monkeypatch, stack):
    world, src, syncer, asked = await registered_world({"alice": "tok-alice"})
    calls_before = len(world.harness.calls)
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id, tenant_id="t2")  # src belongs to t1
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error
    assert shim.attempts["sync_source"] == 1
    assert asked == [] and len(world.harness.calls) == calls_before  # no token asked, no connector called


async def test_a_source_deleted_mid_run_is_refused_not_retried(monkeypatch, stack):
    world, src, _, _ = await registered_world({"alice": "tok-alice"})

    async def lookup_then_delete(tenant_id, user_id):
        await world.store.delete_source(tenant_id, src.source_id)  # gone between the first read and SourceService.get
        return "tok-alice"

    syncer = SourceServiceSyncer(world.service, world.store, lookup_then_delete)
    shim, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "failed" and "source_not_found" in res.error
    assert shim.attempts["sync_source"] == 1


async def test_frozen_source_needs_no_token(monkeypatch, stack):
    world, src, syncer, asked = await registered_world({})
    await world.service.freeze(src.source_id, ALICE)
    _, _, run = run_workflow(monkeypatch, stack, syncer, src.source_id)
    res = await run
    assert res.state == "completed" and res.outcome.frozen and asked == []


async def test_failed_sync_keeps_the_cursor_until_a_sync_succeeds(monkeypatch, stack):
    world, src, syncer, _ = await registered_world({"alice": "tok"})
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
