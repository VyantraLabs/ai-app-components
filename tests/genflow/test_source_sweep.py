"""The hourly orphan sweep, on a real Temporal dev server: a document a crash left behind is removed
by the scheduled run, and the schedule is created once however often a worker starts.

The dev server is downloaded on first use; the tests skip when it cannot start."""
from __future__ import annotations

import asyncio
import sys
from datetime import timedelta
from pathlib import Path

import pytest
from temporalio.client import ScheduleOverlapPolicy
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from aiplane.genflow.policies import INGEST_QUEUE, sandbox_runner
from aiplane.genflow.source_sweep import (
    SWEEP_SCHEDULE_ID,
    SourceSweepWorkflow,
    ensure_sweep_schedule,
    source_sweep_activities,
)
from aiplane.retrieval.sources import SourceRef
from aiplane.retrieval.sources.staging import STALE_AFTER
from aiplane.wiring import SourceServiceSyncer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sources"))
from src_world import ALICE, FOLDER_URL, World


class Crash(BaseException):
    """The process dying: nothing in the service may catch it."""


@pytest.fixture
async def env():
    try:
        e = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal dev server unavailable: {exc!s:.120}")
    yield e
    await e.shutdown()


@pytest.fixture(autouse=True)
def parse_in_process(monkeypatch):
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)


def sweep_worker(env, world):
    return Worker(
        env.client, task_queue=INGEST_QUEUE, workflows=[SourceSweepWorkflow],
        activities=source_sweep_activities(SourceServiceSyncer(world.service, world.store)),
        workflow_runner=sandbox_runner(),
    )


@pytest.mark.integration
async def test_the_scheduled_sweep_removes_a_document_a_crash_left_behind(env, monkeypatch):
    world = World()
    world.folder()
    src = await world.service.register(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365"), ALICE)
    real = world.retrieval.index_tree

    async def index_then_die(*args, **kw):
        await real(*args, **kw)
        monkeypatch.setattr(world.retrieval, "index_tree", real)
        raise Crash

    monkeypatch.setattr(world.retrieval, "index_tree", index_then_die)
    with pytest.raises(Crash):
        await world.service.ingest(src.source_id, ALICE)
    assert world.chunks._doc_acl and not await world.has(ALICE, "revenue")  # stored, hidden, named by no item
    world.now += STALE_AFTER + 1  # the run that wrote it is long gone

    async with sweep_worker(env, world):
        await ensure_sweep_schedule(env.client)
        await env.client.get_schedule_handle(SWEEP_SCHEDULE_ID).trigger(overlap=ScheduleOverlapPolicy.SKIP)
        for _ in range(100):
            if not world.chunks._doc_acl:
                break
            await asyncio.sleep(0.1)
    assert not world.chunks._doc_acl
    assert not await world.store.list_pending("t1")


@pytest.mark.integration
async def test_the_schedule_is_hourly_skips_overlap_and_is_made_once(env):
    await ensure_sweep_schedule(env.client)
    await ensure_sweep_schedule(env.client)  # a second worker starting: no error, no second schedule
    ids = [s.id async for s in await env.client.list_schedules()]
    assert ids == [SWEEP_SCHEDULE_ID]
    desc = await env.client.get_schedule_handle(SWEEP_SCHEDULE_ID).describe()
    assert [i.every for i in desc.schedule.spec.intervals] == [timedelta(hours=1)]
    assert desc.schedule.policy.overlap == ScheduleOverlapPolicy.SKIP
    assert desc.schedule.policy.catchup_window <= timedelta(minutes=10)
    assert desc.schedule.action.task_queue == INGEST_QUEUE
    assert not desc.schedule.state.paused
