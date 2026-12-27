"""A worker SIGKILLed in the middle of a model call: how long until the job finishes (T70).

Real Temporal dev server, two real worker processes. The first model call hangs (a gateway delayed
far past the test); the worker is killed; a second worker takes over. Skips when no dev server.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import sys
import time
from pathlib import Path

import pytest
from conftest import ROOT, TENANT
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from aiplane.core.models import Artifact
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import (
    BULK_QUEUE,
    INTERACTIVE_QUEUE,
    PARSE_QUEUE,
    sandbox_runner,
)
from aiplane.genflow.types import PackIngestInput, TranslateInput
from aiplane.genflow.workflows import (
    ALL_WORKFLOWS,
    PackIngestWorkflow,
    TranslateWorkflow,
)

pytestmark = pytest.mark.integration

RESUME_LIMIT_S = 30  # worker killed to job finished
GIVE_UP_S = int(os.environ.get("AIPLANE_TEST_RESUME_GIVE_UP_S", "90"))


@pytest.fixture
async def env():
    try:
        e = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal dev server unavailable: {exc!s:.120}")
    yield e
    await e.shutdown()


async def test_a_job_resumes_within_seconds_of_its_worker_being_killed(env, tmp_path):
    import lost_worker_main as main

    marker = tmp_path / "hung"
    address = env.client.service_client.config.target_host
    here = Path(__file__).parent
    victim = await asyncio.create_subprocess_exec(
        sys.executable, str(here / "lost_worker_main.py"), address, str(marker),
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(here), str(ROOT / "tests")])},
    )
    art = Artifact(artifact_id="art_a", tenant_id=TENANT, session_id=None, type="insights",
                   content={"insights": [{"title": "t", "body": "b"}]})
    try:
        handle = await env.client.start_workflow(
            TranslateWorkflow.run,
            TranslateInput(tenant_id=TENANT, artifacts=[art], language="fr", user_id="u1"),
            id=f"{TENANT}:translation:lost-worker", task_queue=INTERACTIVE_QUEUE,
        )
        async with asyncio.timeout(60):
            while not marker.exists():  # the victim is inside the model call
                await asyncio.sleep(0.1)
        victim.kill()
        await victim.wait()
        killed = time.monotonic()

        deps = main.build_deps(main.FakeLLM(responder=main.default_responder))
        async with Worker(
            env.client, task_queue=INTERACTIVE_QUEUE, workflows=ALL_WORKFLOWS,
            activities=GenflowActivities(deps).all(), workflow_runner=sandbox_runner(),
        ):
            async with asyncio.timeout(GIVE_UP_S):
                result = await handle.result()
        resumed = time.monotonic() - killed
    finally:
        with contextlib.suppress(ProcessLookupError):
            victim.kill()
    print(f"\nresume after kill: {resumed:.1f} s")
    assert result.state == "completed"
    assert resumed < RESUME_LIMIT_S


async def test_an_ingest_resumes_within_seconds_of_its_worker_dying_in_the_host_fetch(env, tmp_path):
    """T55 and T99: the fetch before a parse heartbeats too, so a worker killed in it is noticed at the
    heartbeat timeout, not later."""
    import lost_worker_main as main

    marker = tmp_path / "hung"
    address = env.client.service_client.config.target_host
    here = Path(__file__).parent
    victim = await asyncio.create_subprocess_exec(
        sys.executable, str(here / "lost_worker_main.py"), address, str(marker), "fetch",
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(here), str(ROOT / "tests")])},
    )
    try:
        handle = await env.client.start_workflow(
            PackIngestWorkflow.run, PackIngestInput(tenant_id=TENANT, doc_ids=["docA"]),
            id=f"{TENANT}:pack_ingest:lost-fetch", task_queue=BULK_QUEUE,
        )
        async with asyncio.timeout(60):
            while not marker.exists():  # the victim is inside the fetch
                await asyncio.sleep(0.1)
        victim.kill()
        await victim.wait()
        killed = time.monotonic()

        deps = main.build_deps(main.FakeLLM(responder=main.default_responder))
        activities = GenflowActivities(deps).all()
        async with (
            Worker(env.client, task_queue=BULK_QUEUE, workflows=ALL_WORKFLOWS, activities=activities,
                   workflow_runner=sandbox_runner()),
            Worker(env.client, task_queue=PARSE_QUEUE, activities=activities),
        ):
            async with asyncio.timeout(GIVE_UP_S):
                result = await handle.result()
        resumed = time.monotonic() - killed
    finally:
        with contextlib.suppress(ProcessLookupError):
            victim.kill()
    print(f"\nresume after kill in the fetch: {resumed:.1f} s")
    assert result.state == "completed"
    assert resumed < RESUME_LIMIT_S
