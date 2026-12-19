"""Worker: runs the genflow workflows and activities on the task queues.

Why: interactive, bulk and ingest work run on separate queues so they can be scaled and
throttled independently. Run one process per queue (or all three in one for small installs).
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any

from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Worker

from ..core.config import PlatformConfig
from .activities import GenflowActivities
from .correlation import CorrelationInterceptor
from .deps import GenflowDeps
from .policies import ALL_QUEUES, INGEST_QUEUE, sandbox_runner
from .recipes import job_routes
from .workflows import ALL_WORKFLOWS

log = logging.getLogger("aiplane.genflow")


async def connect(address: str, namespace: str = "default") -> Client:
    return await Client.connect(address, namespace=namespace, data_converter=pydantic_data_converter)


def workflows_for(config: PlatformConfig) -> list[type]:
    """The workflows the configured job types need."""
    names = {workflow for workflow, _ in job_routes(config).values()}
    if "MapReduceWorkflow" in names:
        names.add("TranslateWorkflow")  # its child
    return [w for w in ALL_WORKFLOWS if w.__name__ in names]


def build_workers(
    client: Client,
    deps: GenflowDeps,
    queues: Sequence[str] = ALL_QUEUES,
    max_concurrent_activities: int | None = None,
    graceful_shutdown_timeout: timedelta = timedelta(0),
    ingest_workflows: Sequence[type] = (),
    ingest_activities: Sequence[Callable[..., Any]] = (),
) -> list[Worker]:
    activities = GenflowActivities(deps).all()
    workflows = workflows_for(deps.config)
    return [
        Worker(
            client, task_queue=q,
            workflows=[*workflows, *(ingest_workflows if q == INGEST_QUEUE else ())],
            activities=[*activities, *(ingest_activities if q == INGEST_QUEUE else ())],
            workflow_runner=sandbox_runner(), interceptors=[CorrelationInterceptor()], max_concurrent_activities=max_concurrent_activities,
            graceful_shutdown_timeout=graceful_shutdown_timeout,
        )
        for q in queues
    ]


async def run_worker(
    client: Client,
    deps: GenflowDeps,
    queues: Sequence[str] = ALL_QUEUES,
    stop: asyncio.Event | None = None,
    max_concurrent_activities: int | None = None,
    graceful_shutdown_timeout: timedelta = timedelta(0),
) -> None:
    """Run until `stop` is set (or forever). The client must use the pydantic data converter.

    On shutdown running activities get `graceful_shutdown_timeout` to finish before they are cancelled;
    Temporal's own default of zero cancels them at once."""
    stop = stop or asyncio.Event()
    async with contextlib.AsyncExitStack() as stack:
        for w in build_workers(client, deps, queues, max_concurrent_activities, graceful_shutdown_timeout):
            await stack.enter_async_context(w)
        log.info("genflow worker running on queues %s", list(queues))
        await stop.wait()
