"""Per-item source sync against a real Temporal server: continue-as-new keeps the job slot, parsing
runs on the parse queue, and a history recorded before per-item steps still replays.

Set AIPLANE_TEST_TEMPORAL=host:port to run the server tests (they skip otherwise). The replay test
needs no server."""
from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowHistory
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Replayer, Worker

from aiplane.connectors.contracts import AccessEntry
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import INGEST_QUEUE, PARSE_QUEUE, sandbox_runner
from aiplane.genflow.source_sync import (
    SourceSyncInput,
    SourceSyncWorkflow,
    source_sync_activities,
)
from aiplane.retrieval.sources import SourceRef
from aiplane.wiring import RetrievalIngestor, SourceServiceSyncer, SyncStagingAdapter

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sources"))
from src_world import ALICE, FOLDER_URL, World

TENANT = "t1"
HISTORY = Path(__file__).parent / "data" / "source_sync_before_per_item.json"


async def test_a_history_recorded_before_per_item_steps_replays_with_the_new_workflow():
    """Recorded from the code before this change (one sync_source activity, no t51 marker)."""
    history = WorkflowHistory.from_json("source-sync:recorded", HISTORY.read_text())
    await Replayer(workflows=[SourceSyncWorkflow], data_converter=pydantic_data_converter,
                   workflow_runner=sandbox_runner()).replay_workflow(history)


@pytest.fixture
async def client():
    address = os.environ.get("AIPLANE_TEST_TEMPORAL")
    if not address:
        pytest.skip("set AIPLANE_TEST_TEMPORAL=host:port to run against a Temporal server")
    try:
        return await Client.connect(address, data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - no server there
        pytest.skip(f"no Temporal server at {address}: {type(exc).__name__}")


@pytest.mark.integration
async def test_450_items_continue_as_new_keep_the_slot_and_parse_on_the_parse_queue(client, stack, monkeypatch):
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)
    world = World()
    h = world.harness
    perms = [AccessEntry(principal_type="group", principal_id="grp-fin")]
    h.link(FOLDER_URL, h.add("m365", "root", "Report", folder=True))
    for i in range(450):
        h.add("m365", f"f{i:04}", f"n{i:04}.md", f"# Notes\n\nTopic number {i:04} alpha.\n".encode(), parent="root", perms=perms)
    src = await world.service.register(
        SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", options={"max_items": 5000}), ALICE)

    parsed_on, slots = [], stack.deps.slots
    ingestor = RetrievalIngestor(world.retrieval)

    class Recording:
        async def parse_and_outline(self, blob):
            parsed_on.append(activity.info().task_queue)
            return await ingestor.parse_and_outline(blob)

    taken, released = [], []
    real_acquire, real_release = slots.acquire, slots.release

    async def acquire(tenant_id, workflow_id, cap):
        taken.append(workflow_id)
        return await real_acquire(tenant_id, workflow_id, cap)

    async def release(tenant_id, workflow_id):
        released.append(await slots.running(tenant_id))
        await real_release(tenant_id, workflow_id)

    monkeypatch.setattr(slots, "acquire", acquire)
    monkeypatch.setattr(slots, "release", release)
    stack.deps.ingestor, stack.deps.staging = Recording(), SyncStagingAdapter(world.service._staging)
    acts = [*GenflowActivities(stack.deps).all(), *source_sync_activities(SourceServiceSyncer(world.service, world.store))]
    workflow_id = "source-sync:" + uuid.uuid4().hex
    async with (
        Worker(client, task_queue=INGEST_QUEUE, workflows=[SourceSyncWorkflow], activities=acts,
               workflow_runner=sandbox_runner()),
        Worker(client, task_queue=PARSE_QUEUE, activities=GenflowActivities(stack.deps).all()),
    ):
        handle = await client.start_workflow(
            SourceSyncWorkflow.run, SourceSyncInput(tenant_id=TENANT, source_id=src.source_id),
            id=workflow_id, task_queue=INGEST_QUEUE,
        )
        result = await handle.result()  # follows the continued runs

    assert result.state == "completed" and result.outcome.counts == {"ingested": 450}
    assert result.outcome.cursor_stored and (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"
    assert taken == [workflow_id] * 3  # pages of 200, 200 and 50: three runs, one workflow id
    assert released == [[workflow_id]] and await slots.running(TENANT) == []  # held throughout, released once
    assert len(parsed_on) == 450 and set(parsed_on) == {PARSE_QUEUE}
    assert len(await world.store.list_items(TENANT, src.source_id)) == 450
