"""Per-tenant cap on running bulk and ingest jobs: the slot store (memory and PostgreSQL alike),
its activities and how the workflows hold a slot."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import uuid
from datetime import timedelta
from types import SimpleNamespace

import pytest
from conftest import SESSION, TENANT, default_responder, override
from shim import install
from temporalio.client import WorkflowExecutionStatus
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import ActivityEnvironment
from temporalio.workflow import ActivityCancellationType

import aiplane.genflow.source_sync as ss
from aiplane.core.config import load_config
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.cache import InMemoryJobSlotStore
from aiplane.genflow.policies import (
    BULK_QUEUE,
    INGEST_QUEUE,
    INTERACTIVE_QUEUE,
    slot_release_opts,
    slot_wait_opts,
)
from aiplane.genflow.recipes import recipes
from aiplane.genflow.types import MapReduceInput, PackIngestInput, TranslateInput
from aiplane.genflow.workflows import (
    MapReduceWorkflow,
    PackIngestWorkflow,
    TranslateWorkflow,
)
from aiplane_packs.meetings import CONFIG_PATH

pytest_plugins = ["support.pg"]


@pytest.fixture(scope="module")
def pg_slots(pg_app_conninfo):
    from aiplane.genflow.pgstore import PostgresJobSlotStore

    asyncio.run(PostgresJobSlotStore(pg_app_conninfo).create_schema())
    return pg_app_conninfo


class Clock:
    now = 0.0

    def __call__(self):
        self.now += 0.001
        return self.now


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
def store(request):
    """(store, age) where `age(tenant, workflow_id)` makes a row look unseen for 121 s."""
    if request.param == "memory":
        clock = Clock()
        memory = InMemoryJobSlotStore(clock)

        async def age_memory(tenant, workflow_id):
            clock.now += 121

        return memory, age_memory
    import psycopg

    from aiplane.genflow.pgstore import PostgresJobSlotStore

    conninfo = request.getfixturevalue("pg_slots")

    async def age_pg(tenant, workflow_id):
        async with await psycopg.AsyncConnection.connect(conninfo) as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
            await conn.execute(
                "UPDATE ai_job_slots SET seen_at = seen_at - interval '121 seconds' WHERE workflow_id = %s",
                (workflow_id,),
            )

    return PostgresJobSlotStore(conninfo), age_pg


@pytest.fixture
def tenant() -> str:
    return f"t-{uuid.uuid4().hex[:8]}"


# ------------------------------------------------------------------ store

async def test_cap_fifo_release_and_no_double_count(store, tenant):
    slots, _ = store
    assert await slots.acquire(tenant, "a", 2) and await slots.acquire(tenant, "b", 2)
    assert await slots.acquire(tenant, "a", 2)  # a retry of a granted job
    assert not await slots.acquire(tenant, "c", 2)
    assert not await slots.acquire(tenant, "d", 2)
    assert sorted(await slots.running(tenant)) == ["a", "b"]
    await slots.release(tenant, "a")
    await slots.release(tenant, "a")  # idempotent
    assert not await slots.acquire(tenant, "d", 2)  # c arrived first
    assert await slots.acquire(tenant, "c", 2)
    assert not await slots.acquire(tenant, "d", 2)
    assert sorted(await slots.running(tenant)) == ["b", "c"]


async def test_a_free_slot_goes_to_each_of_the_first_waiters(store, tenant):
    slots, _ = store
    assert await slots.acquire(tenant, "a", 1)
    assert not await slots.acquire(tenant, "b", 1)
    assert not await slots.acquire(tenant, "c", 1)
    await slots.release(tenant, "a")
    assert await slots.acquire(tenant, "c", 2)  # two free: b's place does not block c


async def test_a_waiter_not_seen_for_two_minutes_loses_its_place(store, tenant):
    slots, age = store
    assert await slots.acquire(tenant, "a", 1)
    assert not await slots.acquire(tenant, "dead", 1)
    assert not await slots.acquire(tenant, "c", 1)
    await age(tenant, "dead")
    await slots.release(tenant, "a")
    assert await slots.acquire(tenant, "c", 1)


async def test_other_tenants_are_unaffected(store, tenant):
    slots, _ = store
    assert await slots.acquire(tenant, "a", 1)
    assert await slots.acquire(tenant + "-b", "a", 1)
    await slots.release(tenant + "-b", "a")
    assert await slots.running(tenant) == ["a"] and await slots.running(tenant + "-b") == []


@pytest.mark.integration
async def test_concurrent_acquires_from_two_pools_never_exceed_the_cap(pg_slots, tenant):
    from psycopg_pool import AsyncConnectionPool

    from aiplane.genflow.pgstore import PostgresJobSlotStore

    async with (
        AsyncConnectionPool(pg_slots, min_size=4, max_size=4, open=False) as one,
        AsyncConnectionPool(pg_slots, min_size=4, max_size=4, open=False) as two,
    ):
        stores = [PostgresJobSlotStore(connection_factory=p.connection) for p in (one, two)]
        for round_ in range(5):
            names = [f"w{round_}-{i}" for i in range(16)]
            granted = await asyncio.gather(*(stores[i % 2].acquire(tenant, n, 3) for i, n in enumerate(names)))
            assert len(await stores[0].running(tenant)) == sum(granted) <= 3
            for name in names:
                await stores[0].release(tenant, name)


@pytest.mark.integration
async def test_slots_are_hidden_from_other_tenants(pg_slots, tenant):
    import psycopg
    from support.tenant_backstop import (
        assert_tenant_backstop,
        shared_connection_factory,
    )

    from aiplane.genflow.pgstore import PostgresJobSlotStore

    async with await psycopg.AsyncConnection.connect(pg_slots) as conn:
        await PostgresJobSlotStore(connection_factory=shared_connection_factory(conn)).acquire(tenant, "a", 1)
        await assert_tenant_backstop(
            conn,
            ["ai_job_slots"],
            "INSERT INTO ai_job_slots (tenant_id, workflow_id, state, queued_at, seen_at)"
            " VALUES ('', 'x', 'waiting', now(), now())",
        )


async def test_holders_are_listed_only_for_the_oldest_waiter(store, tenant):
    slots, _ = store
    assert await slots.acquire(tenant, "a", 1)
    assert not await slots.acquire(tenant, "b", 1)
    assert not await slots.acquire(tenant, "c", 1)
    assert await slots.running(tenant, "b") == ["a"]
    assert await slots.running(tenant, "c") == []
    assert await slots.running(tenant) == ["a"]


@pytest.mark.integration
async def test_a_busy_tenant_lock_denies_quickly_and_keeps_the_place_in_line(pg_slots, tenant):
    import psycopg

    from aiplane.genflow.pgstore import PostgresJobSlotStore

    slots = PostgresJobSlotStore(pg_slots)
    assert await slots.acquire(tenant, "a", 1)
    async with await psycopg.AsyncConnection.connect(pg_slots) as other, other.transaction():
        await other.execute("SELECT pg_advisory_xact_lock(hashtextextended('aiplane.job_slot:' || %s, 0))", (tenant,))
        async with asyncio.timeout(6):
            assert not await slots.acquire(tenant, "first", 1)  # denied, not an error
        async with asyncio.timeout(1):
            await slots.release(tenant, "a")  # never waits for the lock
    assert not await slots.acquire(tenant, "later", 1)
    assert await slots.acquire(tenant, "first", 1)


# ------------------------------------------------------------------ activities

class Describes:
    """A Temporal client whose executions are whatever `status[workflow_id]` says."""

    def __init__(self, status):
        self.status = status

    def get_workflow_handle(self, workflow_id):
        async def describe(**_):
            found = self.status[workflow_id]
            if isinstance(found, Exception):
                raise found
            return SimpleNamespace(status=found)

        return SimpleNamespace(describe=describe)


async def acquire(acts, workflow_id, tenant=TENANT, client=None):
    env = ActivityEnvironment(client=client)
    env.info = dataclasses.replace(env.info, workflow_id=workflow_id)
    await env.run(acts.acquire_job_slot, tenant)


@pytest.fixture
def capped(stack):
    stack.deps.tenant_job_cap = 1
    return GenflowActivities(stack.deps)


async def test_a_full_tenant_retries_later_under_the_workflows_own_id(stack, capped):
    await acquire(capped, "first")
    with pytest.raises(ApplicationError) as err:
        await acquire(capped, "second", client=Describes({"first": WorkflowExecutionStatus.RUNNING}))
    assert err.value.type == "TenantAtCapacity" and not err.value.non_retryable
    assert err.value.next_retry_delay == timedelta(seconds=30)
    assert await stack.deps.slots.running(TENANT) == ["first"]


@pytest.mark.parametrize("gone", [
    RPCError("no such workflow", RPCStatusCode.NOT_FOUND, b""),
    WorkflowExecutionStatus.COMPLETED,
    WorkflowExecutionStatus.TERMINATED,
])
async def test_a_holder_that_no_longer_runs_is_reaped(stack, capped, gone):
    await acquire(capped, "first")
    await acquire(capped, "second", client=Describes({"first": gone}))
    assert await stack.deps.slots.running(TENANT) == ["second"]
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, workflow_id="second")
    await env.run(capped.release_job_slot, TENANT)
    await env.run(capped.release_job_slot, TENANT)
    assert await stack.deps.slots.running(TENANT) == []


@pytest.mark.parametrize("error", [RPCError("busy", RPCStatusCode.UNAVAILABLE, b""), OSError("down")])
async def test_a_holder_that_cannot_be_described_keeps_its_slot(stack, capped, caplog, error):
    await acquire(capped, "first")
    with pytest.raises(ApplicationError, match="capacity"):
        await acquire(capped, "second", client=Describes({"first": error}))
    assert await stack.deps.slots.running(TENANT) == ["first"]
    assert type(error).__name__ in caplog.text


async def test_a_paused_holder_keeps_its_slot(stack, capped):
    await acquire(capped, "first")
    with pytest.raises(ApplicationError, match="capacity"):
        await acquire(capped, "second", client=Describes({"first": WorkflowExecutionStatus.PAUSED}))
    assert await stack.deps.slots.running(TENANT) == ["first"]


class Counting(InMemoryJobSlotStore):
    acquires = 0

    async def acquire(self, tenant_id, workflow_id, cap):
        self.acquires += 1
        return await super().acquire(tenant_id, workflow_id, cap)


@pytest.mark.parametrize(("waiter", "status", "described", "acquires"), [
    ("head", WorkflowExecutionStatus.RUNNING, ["first"], 1),
    ("head", WorkflowExecutionStatus.COMPLETED, ["first"], 2),
    ("behind", WorkflowExecutionStatus.COMPLETED, [], 1),
])
async def test_only_the_head_of_the_queue_checks_the_holders(stack, capped, waiter, status, described, acquires):
    slots = stack.deps.slots = Counting()
    await slots.acquire(TENANT, "first", 1)
    await slots.acquire(TENANT, "head", 1)
    slots.acquires, seen = 0, []

    class Recording(Describes):
        def get_workflow_handle(self, workflow_id):
            seen.append(workflow_id)
            return super().get_workflow_handle(workflow_id)

    with contextlib.suppress(ApplicationError):
        await acquire(capped, waiter, client=Recording({"first": status}))
    assert (seen, slots.acquires) == (described, acquires)


# ------------------------------------------------------------------ workflows

def recording(shim):
    execute, names = shim.execute_activity_method, []

    async def record(method, **opts):
        names.append(method.__name__)
        return await execute(method, **opts)

    shim.execute_activity_method = record
    return names


def bulk(monkeypatch, acts, queue=BULK_QUEUE, workflow_id="t1:pack_ingest:k"):
    shim = install(monkeypatch, acts, workflow_id)
    shim.task_queue = queue
    shim.client = Describes({"other": WorkflowExecutionStatus.RUNNING})
    return shim


def pack():
    return PackIngestInput(tenant_id=TENANT, doc_ids=["docA"])


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.parametrize("queue", [BULK_QUEUE, INGEST_QUEUE])
async def test_a_bulk_or_ingest_job_takes_the_slot_first_and_releases_it(monkeypatch, acts, stack, queue):
    names = recording(bulk(monkeypatch, acts, queue))
    wf = PackIngestWorkflow()
    assert (await wf.run(pack())).state == "completed" and wf.status().state == "completed"
    assert names[0] == "acquire_job_slot" and names[-1] == "release_job_slot"
    assert await stack.deps.slots.running(TENANT) == []


async def test_an_interactive_job_takes_no_slot(monkeypatch, acts):
    names = recording(bulk(monkeypatch, acts, INTERACTIVE_QUEUE))
    await PackIngestWorkflow().run(pack())
    assert "acquire_job_slot" not in names and "release_job_slot" not in names


async def test_a_job_that_fails_releases_its_slot(monkeypatch, acts, stack):
    bulk(monkeypatch, acts)
    wf = PackIngestWorkflow()

    def bug(*_):
        raise ValueError("boom")

    wf._t.progress = bug
    with pytest.raises(ValueError):
        await wf.run(pack())
    assert await stack.deps.slots.running(TENANT) == []


async def test_releasing_is_retried_until_it_succeeds(monkeypatch, acts, stack):
    shim = bulk(monkeypatch, acts)
    shim.unlimited_cap = 100
    release, failures = stack.deps.slots.release, [ConnectionError("db down")] * 20

    async def flaky(tenant_id, workflow_id):
        if failures:
            raise failures.pop()
        await release(tenant_id, workflow_id)

    stack.deps.slots.release = flaky
    await PackIngestWorkflow().run(pack())
    assert await stack.deps.slots.running(TENANT) == []


def test_slot_activity_options():
    assert slot_release_opts()["retry_policy"].maximum_attempts == 0
    assert slot_wait_opts()["cancellation_type"] == ActivityCancellationType.WAIT_CANCELLATION_COMPLETED


async def test_a_queued_job_says_so_and_runs_when_the_slot_frees(monkeypatch, acts, stack):
    stack.deps.tenant_job_cap = 1
    names = recording(bulk(monkeypatch, acts))
    await stack.deps.slots.acquire(TENANT, "other", 1)
    wf = PackIngestWorkflow()
    job = asyncio.create_task(wf.run(pack()))
    await until(lambda: wf.status().state == "queued" and names)
    assert wf.status().tenant_id == TENANT and names == ["acquire_job_slot"]
    await stack.deps.slots.release(TENANT, "other")
    assert (await job).state == "completed"


@pytest.mark.parametrize("how", ["signal", "temporal"])
async def test_cancelling_a_queued_job_releases_its_place(monkeypatch, acts, stack, how):
    stack.deps.tenant_job_cap = 1
    names = recording(bulk(monkeypatch, acts))
    await stack.deps.slots.acquire(TENANT, "other", 1)
    wf = PackIngestWorkflow()
    job = asyncio.create_task(wf.run(pack()))
    await until(lambda: names)
    if how == "signal":
        wf.cancel()
        assert (await job).state == "cancelled" and wf.status().state == "cancelled"
        assert names == ["acquire_job_slot", "publish_progress", "release_job_slot"]
    else:
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        assert names == ["acquire_job_slot", "release_job_slot"]
    assert stack.ingestor.parsed == []
    await stack.deps.slots.release(TENANT, "other")
    assert await stack.deps.slots.acquire(TENANT, "next", 1)  # the cancelled waiter is not ahead


async def test_a_translate_job_holds_a_slot_of_its_own(monkeypatch, acts):
    names = recording(bulk(monkeypatch, acts, workflow_id="t1:translation:k"))
    await TranslateWorkflow().run(TranslateInput(tenant_id=TENANT, artifacts=[], language="fr"))
    assert names[0] == "acquire_job_slot" and names[-1] == "release_job_slot"


async def test_source_sync_takes_a_slot(monkeypatch, stack):
    async def sync(tenant_id, source_id):
        return ss.SyncOutcome()

    both = GenflowActivities(stack.deps)
    both.sync_source = ss.SourceSyncActivities(SimpleNamespace(sync=sync)).sync_source
    shim = bulk(monkeypatch, both, INGEST_QUEUE, "source-sync:x")
    shim.unpatched.add("t51-source-sync-items")  # the single-activity path of runs started earlier
    monkeypatch.setattr(ss, "workflow", shim)
    names = recording(shim)
    res = await ss.SourceSyncWorkflow().run(ss.SourceSyncInput(tenant_id=TENANT, source_id="s1"))
    assert res.state == "completed"
    assert names == ["acquire_job_slot", "sync_source", "publish_progress", "release_job_slot"]


def map_reduce(stack, retry_window_s, languages=()):
    stack.deps.config = load_config("config/default.yaml", CONFIG_PATH)
    return MapReduceInput(
        tenant_id=TENANT, session_id=SESSION, user_id="u1", artifact_type="insights",
        spec=recipes(stack.deps.config)["insights"], doc_ids=["docA"], persona_ids=["risk"],
        items=[{"id": "1", "title": "Budget"}], languages=list(languages), retry_window_s=retry_window_s,
    )


async def test_map_reduce_releases_while_idle_and_takes_a_slot_again_to_retry(monkeypatch, stack):
    stack.deps.tenant_job_cap = 1
    broken = [True]

    def reply(messages):
        if broken.pop() if broken else False:
            raise ApplicationError("bad", type="NonRetryable", non_retryable=True)
        return default_responder(messages, "m", {"required": ["insights"]})

    override(stack, "insights", reply)
    inp = map_reduce(stack, retry_window_s=30)
    acts = GenflowActivities(stack.deps)
    names = recording(bulk(monkeypatch, acts, workflow_id="t1:insights:k"))
    wf = MapReduceWorkflow()
    job = asyncio.create_task(wf.run(inp))
    await until(lambda: "release_job_slot" in names)
    assert names.count("acquire_job_slot") == 1 and wf.status().state == "failed"
    # `names` gets the release when it starts, not when it has run: wait until the slot is really free
    async with asyncio.timeout(5):
        while not await stack.deps.slots.acquire(TENANT, "other", 1):  # the idle job holds nothing
            await asyncio.sleep(0.005)
    wf.retry_item("risk:1")
    await until(lambda: wf.status().state == "queued")
    await stack.deps.slots.release(TENANT, "other")
    res = await job
    assert res.state == "completed" and names.count("acquire_job_slot") == 2
    assert names[-1] == "release_job_slot" and await stack.deps.slots.running(TENANT) == []


async def test_map_reduce_children_take_no_slot_so_a_cap_of_one_completes(monkeypatch, stack):
    stack.deps.tenant_job_cap = 1
    inp = map_reduce(stack, retry_window_s=0, languages=["fr"])
    names = recording(bulk(monkeypatch, GenflowActivities(stack.deps), workflow_id="t1:insights:k"))
    async with asyncio.timeout(5):
        res = await MapReduceWorkflow().run(inp)
    assert res.translated_ids and names.count("acquire_job_slot") == 1
