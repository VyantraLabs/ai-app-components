"""Fairness and priority on a real Temporal dev server: a tenant's small backlog is not stuck behind
another's, and interactive work goes first. Opt-in (AIPLANE_TEST_TEMPORAL_FAIRNESS=1): the first run
downloads the server."""
from __future__ import annotations

import asyncio
import os
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.common import Priority
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from aiplane.genflow.policies import (
    BULK_QUEUE,
    INTERACTIVE_QUEUE,
    PARSE_QUEUE,
    tenant_priority,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("AIPLANE_TEST_TEMPORAL_FAIRNESS") != "1",
                       reason="set AIPLANE_TEST_TEMPORAL_FAIRNESS=1 to run against a real dev server"),
]

SERVER = "v1.11.0"  # the CLI in deploy/compose, which embeds Temporal Server 1.33.0
WORKFLOWS = "fairness-workflows"
ran: list[str] = []


@activity.defn
async def record(label: str) -> None:
    ran.append(label)


@workflow.defn
class Backlog:
    @workflow.run
    async def run(self, label: str, count: int) -> None:
        await asyncio.gather(*(
            workflow.execute_activity(record, f"{label}{i}", task_queue=PARSE_QUEUE,
                                      start_to_close_timeout=timedelta(seconds=30))
            for i in range(count)))


async def enqueue(env: WorkflowEnvironment, label: str, count: int, priority: Priority) -> object:
    """Returns once all its activities are on the parse queue, which nothing polls yet."""
    handle = await env.client.start_workflow(
        Backlog.run, args=[label, count], id=f"backlog-{label}", task_queue=WORKFLOWS, priority=priority)
    async with asyncio.timeout(30):
        while len((await handle.describe()).raw_description.pending_activities) < count:
            await asyncio.sleep(0.1)
    return handle


@pytest.mark.parametrize("fairness", [True, False])
async def test_parse_backlogs_of_two_tenants(fairness: bool):
    args = ["--dynamic-config-value", "matching.numTaskqueueReadPartitions=1",
            "--dynamic-config-value", "matching.numTaskqueueWritePartitions=1",
            "--dynamic-config-value", f"matching.enableFairness={str(fairness).lower()}"]
    ran.clear()
    async with (
        await WorkflowEnvironment.start_local(dev_server_download_version=SERVER, dev_server_extra_args=args) as env,
        Worker(env.client, task_queue=WORKFLOWS, workflows=[Backlog], workflow_runner=UnsandboxedWorkflowRunner()),
    ):
        handles = [
            await enqueue(env, "A", 30, tenant_priority("tenant-a", BULK_QUEUE)),
            await enqueue(env, "B", 10, tenant_priority("tenant-b", BULK_QUEUE)),
            await enqueue(env, "I", 1, tenant_priority("tenant-a", INTERACTIVE_QUEUE)),
        ]
        async with Worker(env.client, task_queue=PARSE_QUEUE, activities=[record],
                          max_concurrent_activities=1, max_concurrent_activity_task_polls=1):
            async with asyncio.timeout(60):
                for handle in handles:
                    await handle.result()

    print(f"\nfairness={fairness}: {' '.join(ran)}")
    assert len(ran) == 41
    assert "I0" in ran[:3]  # enqueued last
    bulk = [label[0] for label in ran if label != "I0"]
    last_b = max(i for i, tenant in enumerate(bulk) if tenant == "B")
    if fairness:
        assert last_b < 25, bulk  # an even interleave ends B's ten around position 20 of 40
    else:
        assert bulk == ["A"] * 30 + ["B"] * 10
