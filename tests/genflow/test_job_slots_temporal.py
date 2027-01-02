"""The per-tenant job cap with the real workflows, sandbox and worker on a real Temporal dev server.
Opt-in (AIPLANE_TEST_TEMPORAL_SLOTS=1): the first run downloads the server."""
from __future__ import annotations

import asyncio
import contextlib
import os
from datetime import timedelta

import pytest
from conftest import SESSION, TENANT, default_responder, give_audience
from temporalio.client import WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.genflow import activities, workflows
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.correlation import CorrelationInterceptor
from aiplane.genflow.fakes import FakeIngestor, blob_for, make_fake_stack
from aiplane.genflow.policies import BULK_QUEUE, PARSE_QUEUE, sandbox_runner
from aiplane.genflow.recipes import recipes
from aiplane.genflow.types import MapReduceInput, PackIngestInput
from aiplane.genflow.workflows import (
    ALL_WORKFLOWS,
    MapReduceWorkflow,
    PackIngestWorkflow,
)
from aiplane_packs.meetings import CONFIG_PATH

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("AIPLANE_TEST_TEMPORAL_SLOTS") != "1",
                       reason="set AIPLANE_TEST_TEMPORAL_SLOTS=1 to run against a real dev server"),
]

SERVER = "v1.11.0"
OTHER = "t2"


class Gated(FakeIngestor):
    """Parsing a document named in `gates` waits until its gate opens."""

    def __init__(self):
        super().__init__()
        self.gates: dict[str, asyncio.Event] = {}

    async def parse_and_outline(self, blob):
        if gate := self.gates.get(blob.doc_id):
            await gate.wait()
        return await super().parse_and_outline(blob)


class Harness:
    def __init__(self, env):
        self.client = env.client
        stack = make_fake_stack(load_config("config/default.yaml", CONFIG_PATH), FakeLLM(responder=default_responder))
        give_audience(stack)
        stack.deps.ingestor = self.ingestor = Gated()
        stack.deps.tenant_job_cap = 1
        self.stack, self.slots = stack, stack.deps.slots

    @contextlib.asynccontextmanager
    async def workers(self):
        # no workflow cache: every workflow task replays from the start and is then evicted
        acts = GenflowActivities(self.stack.deps).all()
        async with contextlib.AsyncExitStack() as stack:
            for queue in (BULK_QUEUE, PARSE_QUEUE):
                await stack.enter_async_context(Worker(
                    self.client, task_queue=queue, workflows=ALL_WORKFLOWS, activities=acts,
                    workflow_runner=sandbox_runner(), interceptors=[CorrelationInterceptor()],
                    max_cached_workflows=0, max_heartbeat_throttle_interval=timedelta(seconds=1),
                ))
            yield

    async def ingest(self, tenant, doc, *, gated=False):
        self.stack.documents.add(blob_for(tenant, doc, f"# {doc}\ntext of {doc}\n"))
        if gated:
            self.ingestor.gates[doc] = asyncio.Event()
        return await self.client.start_workflow(
            PackIngestWorkflow.run, PackIngestInput(tenant_id=tenant, doc_ids=[doc]),
            id=f"{tenant}:pack_ingest:{doc}", task_queue=BULK_QUEUE,
        )

    def rows(self):
        """Every row, waiting or running."""
        return list(self.slots._rows.get(TENANT, {}))

    def open(self, doc):
        self.ingestor.gates[doc].set()

    async def state(self, handle, wanted):
        async with asyncio.timeout(30):
            while (await handle.query("status", result_type=dict))["state"] != wanted:
                await asyncio.sleep(0.1)

    async def holds(self, handle, tenant=TENANT):
        async with asyncio.timeout(30):
            while await self.slots.running(tenant) != [handle.id]:
                await asyncio.sleep(0.1)


@pytest.fixture
async def harness(monkeypatch):
    monkeypatch.setattr(activities, "SLOT_RETRY_DELAY", timedelta(seconds=1))
    async with await WorkflowEnvironment.start_local(
        dev_server_download_version=SERVER, data_converter=pydantic_data_converter
    ) as env:
        yield Harness(env)


async def result(handle):
    async with asyncio.timeout(60):
        return await handle.result()


async def test_a_second_job_queues_and_another_tenant_does_not(harness):
    async with harness.workers():
        first = await harness.ingest(TENANT, "a1", gated=True)
        await harness.holds(first)
        second = await harness.ingest(TENANT, "a2")
        await harness.state(second, "queued")
        assert (await result(await harness.ingest(OTHER, "b1"))).state == "completed"
        await asyncio.sleep(2)  # several retries of the waiter
        await harness.state(second, "queued")
        assert "a2" not in harness.ingestor.parsed
        harness.open("a1")
        assert (await result(first)).state == "completed"
        assert (await result(second)).state == "completed"
    assert await harness.slots.running(TENANT) == []


async def test_a_terminated_holder_is_reaped(harness):
    async with harness.workers():
        first = await harness.ingest(TENANT, "a1", gated=True)
        await harness.holds(first)
        second = await harness.ingest(TENANT, "a2")
        await harness.state(second, "queued")
        await first.terminate()
        assert (await result(second)).state == "completed"
    assert await harness.slots.running(TENANT) == []


async def test_temporal_and_cooperative_cancel_of_holder_and_waiter(harness):
    async with harness.workers():
        first = await harness.ingest(TENANT, "a1", gated=True)
        await harness.holds(first)
        native = await harness.ingest(TENANT, "a2")
        signalled = await harness.ingest(TENANT, "a3")
        last = await harness.ingest(TENANT, "a4")
        for waiter in (native, signalled, last):
            await harness.state(waiter, "queued")
        await native.cancel()
        with pytest.raises(WorkflowFailureError) as err:
            await result(native)
        assert isinstance(err.value.cause, CancelledError)
        await signalled.signal("cancel")
        assert (await result(signalled)).state == "cancelled"
        await harness.holds(first)
        await first.cancel()
        with pytest.raises(WorkflowFailureError):
            await result(first)
        assert (await result(last)).state == "completed"  # well within the waiters' 120 s expiry
    assert harness.ingestor.parsed == ["a4"]
    assert await harness.slots.running(TENANT) == []


async def test_cancel_between_retries_ends_at_once(harness, monkeypatch):
    monkeypatch.setattr(activities, "SLOT_RETRY_DELAY", timedelta(seconds=90))
    async with harness.workers():
        first = await harness.ingest(TENANT, "a1", gated=True)
        await harness.holds(first)
        native = await harness.ingest(TENANT, "a2")
        signalled = await harness.ingest(TENANT, "a3")
        for waiter in (native, signalled):
            await harness.state(waiter, "queued")
            async with asyncio.timeout(30):
                while not any(p.attempt > 1 for p in (await waiter.describe()).raw_description.pending_activities):
                    await asyncio.sleep(0.1)  # the first attempt was denied; the next is 90 s away
        async with asyncio.timeout(15):
            await native.cancel()
            with pytest.raises(WorkflowFailureError):
                await native.result()
            await signalled.signal("cancel")
            assert (await signalled.result()).state == "cancelled"
        harness.open("a1")
        await result(first)
    assert harness.rows() == []


@pytest.mark.parametrize("how", ["native", "signal"])
@pytest.mark.parametrize("granted", [True, False])
async def test_cancel_during_an_attempt_releases_only_after_it(harness, how, granted):
    """The attempt does not heartbeat, so it never learns of the cancel and writes its row late."""
    entered, finish, acquire = asyncio.Event(), asyncio.Event(), harness.slots.acquire
    attempts = []

    async def slow(tenant_id, workflow_id, cap):
        attempts.append(workflow_id)
        entered.set()
        await finish.wait()
        return await acquire(tenant_id, workflow_id, cap)

    async with harness.workers():
        holder = None
        if not granted:
            holder = await harness.ingest(TENANT, "a0", gated=True)
            await harness.holds(holder)
        harness.slots.acquire = slow
        job = await harness.ingest(TENANT, "a1")
        async with asyncio.timeout(30):
            await entered.wait()
        if how == "native":
            await job.cancel()
        else:
            await job.signal("cancel")
        ended = asyncio.create_task(result(job))
        await asyncio.sleep(2)
        assert not ended.done()  # waits for the attempt in flight
        finish.set()
        if how == "native":
            with pytest.raises(WorkflowFailureError) as err:
                await ended
            assert isinstance(err.value.cause, CancelledError)
        else:
            assert (await ended).state == "cancelled"
        assert harness.ingestor.parsed == []
        assert harness.rows() == ([holder.id] if holder else [])
        assert set(attempts) == {job.id}
        if holder:
            harness.open("a0")
            await result(holder)


async def test_a_worker_restart_mid_job_leaks_no_slot(harness):
    async with harness.workers():
        first = await harness.ingest(TENANT, "a1", gated=True)
        await harness.holds(first)
        second = await harness.ingest(TENANT, "a2")
        await harness.state(second, "queued")
    assert await harness.slots.running(TENANT) == [first.id]  # stopping the worker released nothing
    harness.open("a1")
    async with harness.workers():
        assert (await result(first)).state == "completed"
        assert (await result(second)).state == "completed"
    assert await harness.slots.running(TENANT) == []


async def test_map_reduce_with_a_child_translation_completes_under_a_cap_of_one(harness):
    stack = harness.stack
    stack.documents.add(blob_for(TENANT, "report", "# Budget\nThe budget raises capex.\n"))
    inp = MapReduceInput(
        tenant_id=TENANT, session_id=SESSION, user_id="u1", artifact_type="insights",
        spec=recipes(stack.deps.config)["insights"], doc_ids=["report"], persona_ids=["risk"],
        items=[{"id": "1", "title": "Budget"}], languages=["fr"], retry_window_s=0,
    )
    async with harness.workers():
        handle = await harness.client.start_workflow(
            MapReduceWorkflow.run, inp, id=f"{TENANT}:insights:k", task_queue=BULK_QUEUE)
        res = await result(handle)
    assert res.state == "completed" and res.translated_ids
    assert await harness.slots.running(TENANT) == []


async def test_a_history_from_before_the_cap_replays(harness, monkeypatch):
    def pre_change(self, t):
        self._t, self._wanted, self._held = t, False, False

    with monkeypatch.context() as before:
        before.setattr(workflows._JobSlot, "__init__", pre_change)
        async with harness.workers():
            handle = await harness.ingest(TENANT, "a1")
            await result(handle)
    history = await handle.fetch_history()
    assert "job_slot" not in history.to_json()
    await Replayer(
        workflows=[PackIngestWorkflow], workflow_runner=sandbox_runner(), data_converter=pydantic_data_converter,
    ).replay_workflow(history)
