"""The Temporal interceptor carries the id from a workflow's input to its activities and child workflows."""
from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from pydantic import BaseModel
from temporalio import activity, workflow
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from aiplane.core import correlation
from aiplane.genflow.correlation import CorrelationInterceptor
from aiplane.genflow.policies import sandbox_runner


class Input(BaseModel):
    correlation_id: str | None = None
    child: bool = True


@activity.defn
async def seen() -> str | None:
    return correlation.current.get()


@workflow.defn
class Probe:
    @workflow.run
    async def run(self, inp: Input) -> list[str | None]:
        found = [await workflow.execute_activity(seen, start_to_close_timeout=timedelta(seconds=10))]
        if inp.child:
            found += await workflow.execute_child_workflow(
                Probe.run, Input(correlation_id=inp.correlation_id, child=False), id=f"{workflow.info().workflow_id}-child"
            )
        return found


@pytest.mark.integration
async def test_the_id_reaches_activities_and_children():
    try:
        env = await WorkflowEnvironment.start_time_skipping(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal test server unavailable: {exc!s:.120}")
    async with env, Worker(
        env.client, task_queue="q", workflows=[Probe], activities=[seen],
        interceptors=[CorrelationInterceptor()], workflow_runner=sandbox_runner(),
    ):
        for value in ("req-1", None):
            got = await env.client.execute_workflow(
                Probe.run, Input(correlation_id=value), id=str(uuid.uuid4()), task_queue="q"
            )
            assert got == [value, value]
