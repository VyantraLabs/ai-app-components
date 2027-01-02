"""Source sync as per-item steps (plan, stage, parse, commit, finish), run through the workflow shim
with the real SourceService, staging and activities. The old single-activity path is covered in
test_source_sync.py; the real-server tests are in test_source_sync_server.py."""
from __future__ import annotations

import dataclasses
import json
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from shim import WorkflowShim, run_continuing
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

import aiplane.genflow.source_sync as ss
from aiplane.connectors.contracts import AccessEntry, AuthorizationRequired
from aiplane.genflow import workflows
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import INGEST_QUEUE, PARSE_QUEUE
from aiplane.genflow.source_sync import (
    SourceSyncActivities,
    SourceSyncInput,
    SourceSyncWorkflow,
    SyncOutcome,
    SyncPlanned,
    SyncRefused,
    SyncStep,
    source_sync_activities,
)
from aiplane.retrieval.parsing import ParseLimitExceeded
from aiplane.retrieval.sources import SourceRef
from aiplane.retrieval.sources.pgstore import PostgresStagingStore
from aiplane.wiring import RetrievalIngestor, SourceServiceSyncer, SyncStagingAdapter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sources"))
from src_world import ALICE, FOLDER_URL, World

pytest_plugins = ["support.pg"]
TENANT = "t1"
LOCKED_PDF = b"%PDF-1.7\ntrailer<</Encrypt 1 0 R>>"
SECRET = "Bearer SECRET-TOKEN-123"


@pytest.fixture(autouse=True)
def parse_in_process(monkeypatch):
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)


def activities_for(stack, syncer, concurrency=4):
    every = [*GenflowActivities(stack.deps).all(), *source_sync_activities(syncer, concurrency)]
    return SimpleNamespace(**{a.__name__: a for a in every})


async def make_rig(monkeypatch, stack, n, source_id=None, conninfo=None):
    world = World()
    world.staging = world.service._staging
    if conninfo:  # sources and staging rows in PostgreSQL (one class serves both)
        world.staging = world.store = world.service._store = world.service._staging = PostgresStagingStore(conninfo)
        await world.staging.create_schema()
    sid = source_id or "s-" + uuid.uuid4().hex[:12]
    world.service._new_id = lambda: sid
    h = world.harness
    perms = [AccessEntry(principal_type="group", principal_id="grp-fin")]
    h.link(FOLDER_URL, h.add("m365", "root", "Report", folder=True))
    for i in range(n):
        h.add("m365", f"f{i:04}", f"n{i:04}.md", f"# Notes\n\nTopic number {i:04} alpha.\n".encode(), parent="root", perms=perms)
    src = await world.service.register(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", options={"max_items": 5000}), ALICE)
    stack.deps.ingestor = RetrievalIngestor(world.retrieval)
    stack.deps.staging = SyncStagingAdapter(world.staging)
    shim = WorkflowShim(activities_for(stack, SourceServiceSyncer(world.service, world.store)), "run-1")
    shim.task_queue = INGEST_QUEUE
    for module in (ss, workflows):
        monkeypatch.setattr(module, "workflow", shim)
    rig = SimpleNamespace(world=world, src=src, shim=shim, wf=None, stack=stack)

    async def run(workflow_id="run-1"):
        shim.workflow_id = workflow_id

        def make():
            rig.wf = SourceSyncWorkflow()
            return rig.wf

        return await run_continuing(shim, make, SourceSyncInput(tenant_id=TENANT, source_id=sid))

    rig.run = run
    return rig


async def cursor(rig):
    return (await rig.world.service.get(rig.src.source_id, ALICE)).cursor


def die_once(monkeypatch, obj, name):
    """Make the first call of `obj.name` raise before it does anything, as a killed process would."""
    original, died = getattr(obj, name), []

    async def wrapper(*args, **kwargs):
        if not died:
            died.append(1)
            raise ConnectionError("killed")
        return await original(*args, **kwargs)

    monkeypatch.setattr(obj, name, wrapper)
    return died


async def nothing_left(rig):
    assert await rig.world.staging.doc_ids(TENANT, rig.src.source_id) == []
    assert await rig.world.staging.page(TENANT, rig.src.source_id, "run-1", None, 10) == []


# ------------------------------------------------------------------ big library

async def test_a_thousand_items_take_several_runs_keep_the_slot_and_parse_on_the_parse_queue(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 1000)
    slots, released = stack.deps.slots, []
    real_release = slots.release

    async def release(tenant_id, workflow_id):
        released.append(await slots.running(tenant_id))  # who held a slot just before this release
        await real_release(tenant_id, workflow_id)

    monkeypatch.setattr(slots, "release", release)
    res, runs = await rig.run()
    assert runs == 6  # five full pages, then the run that finds nothing left and finishes
    assert res.state == "completed" and res.outcome.counts == {"ingested": 1000} and res.outcome.cursor_stored
    assert released == [["run-1"]] and await slots.running(TENANT) == []  # one release, at the very end
    parses = [q for name, _, q in rig.shim.calls if name == "parse_sync_item"]
    assert len(parses) == 1000 and set(parses) == {PARSE_QUEUE}
    assert {q for name, _, q in rig.shim.calls if name != "parse_sync_item"} == {INGEST_QUEUE}
    assert len(await rig.world.store.list_items(TENANT, rig.src.source_id)) == 1000
    assert await cursor(rig) == "cur-next"
    assert await rig.world.has(ALICE, "number 0999")
    await nothing_left(rig)


async def test_the_page_size_sets_the_run_length_and_the_slot_survives_each_continue(monkeypatch, stack):
    monkeypatch.setattr(ss, "SYNC_PAGE", 2)
    rig = await make_rig(monkeypatch, stack, 5)
    res, runs = await rig.run()
    assert runs == 3 and res.outcome.counts == {"ingested": 5}  # pages of 2, 2, then the last one
    assert rig.shim.attempts["release_job_slot"] == 1 and rig.shim.attempts["finish_sync"] == 1


@pytest.mark.integration
async def test_the_steps_run_on_postgres_staging_and_leave_no_rows(monkeypatch, stack, pg_app_conninfo):
    rig = await make_rig(monkeypatch, stack, 30, conninfo=pg_app_conninfo)
    rig.world.harness.add("m365", "locked", "locked.pdf", LOCKED_PDF, parent="root")
    res, _ = await rig.run()
    assert res.state == "completed" and res.outcome.counts == {"ingested": 30, "rejected": 1} and res.outcome.cursor_stored
    assert await cursor(rig) == "cur-next"
    await nothing_left(rig)
    await rig.world.service.remove(rig.src.source_id, ALICE)


# ------------------------------------------------------------------ crashes

@pytest.mark.parametrize("where", ["stage", "parse", "commit", "after_index_tree"])
async def test_a_step_killed_once_is_retried_and_leaves_the_same_index(monkeypatch, stack, where):
    sid = "s-fixed"
    reference = await make_rig(monkeypatch, stack, 6, sid)
    await reference.run()

    rig = await make_rig(monkeypatch, stack, 6, sid)
    target = {
        "stage": (rig.world.service, "stage"), "parse": (rig.world.retrieval, "parse_and_outline"),
        "commit": (rig.world.service, "commit"), "after_index_tree": (rig.world.store, "commit_item"),
    }[where]
    died = die_once(monkeypatch, *target)
    res, _ = await rig.run()
    assert died and res.state == "completed" and res.outcome.counts == {"ingested": 6}
    def by_key(items):
        return sorted(items, key=lambda i: i.item_key)

    assert by_key(await rig.world.store.list_items(TENANT, sid)) == by_key(await reference.world.store.list_items(TENANT, sid))
    assert rig.world.chunks._doc_acl == reference.world.chunks._doc_acl
    await nothing_left(rig)


async def test_a_parse_that_stored_its_tree_before_dying_is_not_run_again(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 1)
    owner = "run-1"
    await rig.world.service.plan(rig.src.source_id, ALICE, owner)
    await rig.world.service.stage(rig.src.source_id, ALICE, owner, "d1:f0000")
    parsed = []
    real = rig.world.retrieval.parse_and_outline

    async def counting(blob):
        parsed.append(blob.doc_id)
        return await real(blob)

    monkeypatch.setattr(rig.world.retrieval, "parse_and_outline", counting)
    acts = GenflowActivities(stack.deps)
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, workflow_id=owner)
    await env.run(acts.parse_sync_item, TENANT, rig.src.source_id, "d1:f0000")
    await env.run(acts.parse_sync_item, TENANT, rig.src.source_id, "d1:f0000")
    assert len(parsed) == 1
    row = await rig.world.staging.get(TENANT, rig.src.source_id, owner, "d1:f0000")
    assert row.status == "parsed" and row.tree is not None


# ------------------------------------------------------------------ cursor

async def test_a_failed_item_keeps_the_cursor_and_the_next_run_does_only_the_rest(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 8)
    rig.world.harness.fail_items["f0003"] = RuntimeError("download failed")
    res, _ = await rig.run("run-1")
    assert res.state == "completed_with_gaps" and res.outcome.failed == 1 and not res.outcome.cursor_stored
    assert await cursor(rig) is None
    assert [i.item_id for i in rig.wf.status().items] == ["d1:f0003"]  # only failures are tracked
    assert rig.shim.attempts["stage_sync_item"] == 7 + 5  # seven landed once, the failing one used its five tries
    await nothing_left(rig)

    del rig.world.harness.fail_items["f0003"]
    downloads = rig.world.harness.op_count("download")
    res, _ = await rig.run("run-2")
    assert rig.world.harness.op_count("download") - downloads == 1  # committed items are skipped by etag
    assert res.state == "completed" and res.outcome.counts.get("ingested") == 1 and res.outcome.cursor_stored
    assert await cursor(rig) == "cur-next"
    assert len(await rig.world.store.list_items(TENANT, rig.src.source_id)) == 8


async def test_a_rejected_item_does_not_block_the_cursor(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 3)
    rig.world.harness.add("m365", "locked", "locked.pdf", LOCKED_PDF, parent="root")
    res, _ = await rig.run()
    assert res.state == "completed" and res.outcome.counts == {"ingested": 3, "rejected": 1}
    assert res.outcome.cursor_stored and await cursor(rig) == "cur-next"


async def test_a_file_over_a_parse_limit_is_recorded_not_raised_and_commit_rejects_it(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 2)

    async def too_big(blob):
        raise ParseLimitExceeded("too many pages")

    monkeypatch.setattr(rig.world.retrieval, "parse_and_outline", too_big)
    res, _ = await rig.run()
    assert rig.shim.attempts["parse_sync_item"] == 2  # not retried
    assert res.outcome.counts == {"rejected": 2} and res.outcome.cursor_stored


async def failing_blob(monkeypatch, rig, exc):
    async def blob(tenant_id, source_id, item_key, owner):
        if item_key.endswith("f0000"):
            raise exc
        return await real(tenant_id, source_id, item_key, owner)

    real = rig.stack.deps.staging.blob
    monkeypatch.setattr(rig.stack.deps.staging, "blob", blob)
    res, _ = await rig.run()
    return res


async def test_a_staged_object_that_cannot_be_read_ends_its_item_failed_after_the_retries(monkeypatch, stack):
    class NoSuchKey(Exception):
        pass

    rig = await make_rig(monkeypatch, stack, 2)
    res = await failing_blob(monkeypatch, rig, NoSuchKey(f"missing {SECRET}"))
    assert rig.shim.attempts["parse_sync_item"] == 5 + 1  # the lost object five times, the other item once
    assert [i.item_id for i in rig.wf.status().items] == ["d1:f0000"]
    assert res.state == "completed_with_gaps" and res.outcome.counts.get("ingested") == 1 and not res.outcome.cursor_stored
    assert SECRET not in json.dumps(rig.wf.status().items[0].error or "")


async def test_a_refused_staging_key_is_not_retried(monkeypatch, stack):
    from aiplane.retrieval.sources.staging_blobs import StagingKeyRefused

    rig = await make_rig(monkeypatch, stack, 2)
    res = await failing_blob(monkeypatch, rig, StagingKeyRefused("outside"))
    assert rig.shim.attempts["parse_sync_item"] == 2  # one try each
    assert [i.item_id for i in rig.wf.status().items] == ["d1:f0000"] and res.state == "completed_with_gaps"


# ------------------------------------------------------------------ freeze and remove

async def test_freeze_mid_run_stops_new_items_and_leaves_no_rows_or_orphans(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 30)
    svc, committed = rig.world.service, []
    real = svc.commit

    async def commit(*args, **kwargs):
        done = await real(*args, **kwargs)
        committed.append(done)
        if len(committed) == 3:
            await svc.freeze(rig.src.source_id, ALICE)
        return done

    monkeypatch.setattr(svc, "commit", commit)
    res, runs = await rig.run()
    items = await rig.world.store.list_items(TENANT, rig.src.source_id)
    assert runs == 1 and res.state == "completed" and res.outcome.frozen and not res.outcome.cursor_stored
    assert 3 <= len(items) < 30 and await cursor(rig) is None
    assert set(rig.world.chunks._doc_acl) == {(TENANT, i.doc_id) for i in items}  # no document without an item
    assert rig.shim.attempts["stage_sync_item"] < 30  # the rest was never started
    await nothing_left(rig)


async def test_remove_mid_run_stops_the_run_and_leaves_nothing_behind(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 30)
    svc, committed = rig.world.service, []
    real = svc.commit

    async def commit(*args, **kwargs):
        done = await real(*args, **kwargs)
        committed.append(done)
        if len(committed) == 3:
            await svc.remove(rig.src.source_id, ALICE)
        return done

    monkeypatch.setattr(svc, "commit", commit)
    res, _ = await rig.run()
    assert res.state == "failed" and "superseded" in res.error
    assert rig.shim.attempts["stage_sync_item"] < 30
    assert await rig.world.store.get_source(TENANT, rig.src.source_id) is None
    assert not rig.world.chunks._doc_acl
    await nothing_left(rig)


# ------------------------------------------------------------------ refusals

async def test_a_refused_plan_is_not_retried(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 2)
    rig.world.harness.denied_users.add("__source_sync__")
    res, _ = await rig.run()
    assert res.state == "failed" and "not_authorised" in res.error
    assert rig.shim.attempts == {"acquire_job_slot": 1, "plan_sync": 1, "release_job_slot": 1, "publish_progress": 1}


async def test_a_refused_item_fails_that_item_without_retries(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 3)

    async def refused(*args, **kwargs):
        raise AuthorizationRequired("needs the user")

    monkeypatch.setattr(rig.world.service, "stage", refused)
    res, _ = await rig.run()
    assert rig.shim.attempts["stage_sync_item"] == 3  # once each
    assert res.state == "failed" and res.outcome.failed == 3 and not res.outcome.cursor_stored
    assert {i.error for i in rig.wf.status().items} == {"SyncRefused: sync refused: not_authorised"}


async def test_a_frozen_source_completes_without_listing_anything(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 3)
    await rig.world.service.freeze(rig.src.source_id, ALICE)
    res, _ = await rig.run()
    assert res.state == "completed" and res.outcome.frozen
    assert "next_sync_items" not in rig.shim.attempts


# ------------------------------------------------------------------ what crosses to Temporal

async def test_activity_arguments_and_results_hold_only_ids_keys_and_counters(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 5)
    rig.world.harness.fail_items["f0002"] = RuntimeError(f"download failed {SECRET}")
    res, _ = await rig.run()
    keys = {f"d1:f{i:04}" for i in range(5)}
    allowed = {TENANT, rig.src.source_id, None, *keys}
    for name, args, _ in rig.shim.calls:
        if name in ("acquire_job_slot", "release_job_slot", "publish_progress"):
            continue
        assert all(a in allowed for a in args), (name, args)
    for name, result in rig.shim.results:
        assert isinstance(result, (type(None), SyncPlanned, SyncStep, SyncOutcome, list)), name
    everything = json.dumps(
        [rig.shim.calls, [(n, repr(r)) for n, r in rig.shim.results], res.model_dump(),
         rig.wf.status().model_dump(), [p for _, p in stack.bus.published]], default=repr)
    assert SECRET not in everything and "SECRET-TOKEN" not in everything
    assert res.outcome.failed == 1


async def test_activity_errors_leave_as_their_class_name(stack):
    class Leaky:
        async def commit(self, *args):
            raise ConnectionError(f"https://x/?token={SECRET}")

    acts = SourceSyncActivities(Leaky())
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(acts.commit_sync_item, TENANT, "s1", "k1")
    assert err.value.message == "ConnectionError" and err.value.type == "ConnectionError" and not err.value.non_retryable
    assert err.value.__cause__ is None and err.value.__suppress_context__


async def test_a_refusal_in_a_step_is_non_retryable():
    class Refusing:
        async def plan(self, *args):
            raise SyncRefused("not_authorised")

    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(SourceSyncActivities(Refusing()).plan_sync, TENANT, "s1")
    assert err.value.non_retryable and err.value.type == "SyncRefused"


async def test_plan_reports_the_configured_concurrency():
    class Planner:
        async def plan(self, tenant_id, source_id, owner):
            assert owner == "wf-7"
            return SyncPlanned(status="planned", count=9)

    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, workflow_id="wf-7")
    got = await env.run(SourceSyncActivities(Planner(), concurrency=6).plan_sync, TENANT, "s1")
    assert (got.count, got.concurrency) == (9, 6)


async def test_parse_without_staging_fails_without_retries(stack):
    stack.deps.staging = None
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(GenflowActivities(stack.deps).parse_sync_item, TENANT, "s1", "k")
    assert err.value.non_retryable


async def test_parse_failures_leave_as_their_class_name(stack):
    class Row:
        async def blob(self, *args):
            from aiplane.genflow.fakes import blob_for
            return blob_for(TENANT, "d", "# x")

    class Broken:
        async def parse_and_outline(self, blob):
            raise OSError(f"cannot read {SECRET}")

    stack.deps.staging, stack.deps.ingestor = Row(), Broken()
    with pytest.raises(ApplicationError) as err:
        await ActivityEnvironment().run(GenflowActivities(stack.deps).parse_sync_item, TENANT, "s1", "k")
    assert err.value.message == "OSError" and not err.value.non_retryable


# ------------------------------------------------------------------ old histories

async def test_a_history_recorded_before_the_change_replays_through_the_single_activity(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 4)
    rig.shim.unpatched.add("t51-source-sync-items")
    res, runs = await rig.run()
    assert runs == 1 and res.state == "completed" and res.outcome.counts == {"ingested": 4}
    assert rig.shim.attempts["sync_source"] == 1
    assert not {"plan_sync", "stage_sync_item", "parse_sync_item"} & set(rig.shim.attempts)


async def test_the_staging_adapter_hands_out_bytes_only_while_they_wait_for_a_parse(monkeypatch, stack):
    rig = await make_rig(monkeypatch, stack, 1)
    svc, sid, key, owner = rig.world.service, rig.src.source_id, "d1:f0000", "run-1"
    adapter = SyncStagingAdapter(rig.world.staging)
    await svc.plan(sid, ALICE, owner)
    assert await adapter.blob(TENANT, sid, key, owner) is None  # planned, not staged
    await svc.stage(sid, ALICE, owner, key)
    blob = await adapter.blob(TENANT, sid, key, owner)
    assert blob is not None and blob.tenant_id == TENANT and blob.acl_principals == ["g:finance"]
    assert await adapter.blob(TENANT, sid, key, "someone-else") is None
    tree, _ = await RetrievalIngestor(rig.world.retrieval).parse_and_outline(blob)
    assert await adapter.put_tree(TENANT, sid, key, owner, tree, "")
    assert await adapter.blob(TENANT, sid, key, owner) is None  # parsed
    assert not await adapter.put_tree(TENANT, sid, key, "someone-else", tree, "")
