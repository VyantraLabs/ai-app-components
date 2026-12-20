"""Workflows on a real Temporal test environment (time-skipping server).

The server binary is downloaded on first use. Where that is impossible (offline, proxy) the
fixture skips these tests; the same orchestration is covered in-process by
test_workflows_inprocess.py, but only these tests check determinism, the sandbox, payload
conversion and real retry behaviour end to end.
"""
from __future__ import annotations

import uuid

import httpx
import pytest
from temporalio.client import WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.core.ports import NonRetryable
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.api import create_app
from aiplane.genflow.policies import (
    BULK_QUEUE,
    INTERACTIVE_QUEUE,
    PARSE_QUEUE,
    sandbox_runner,
)
from aiplane.genflow.types import ExtractOrGenerateInput, MapReduceInput
from aiplane.genflow.workflows import (
    ALL_WORKFLOWS,
    ExtractOrGenerateWorkflow,
    MapReduceWorkflow,
)
from aiplane_packs.meetings import CONFIG_PATH

from .conftest import (
    AGENDA,
    DEFAULT_CONFIG,
    INSIGHTS,
    SESSION,
    TENANT,
    default_responder,
    override,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def env():
    try:
        environment = await WorkflowEnvironment.start_time_skipping(
            data_converter=pydantic_data_converter
        )
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal test server unavailable: {exc!s:.120}")
    yield environment
    await environment.shutdown()


def workers(env, stack):
    acts = GenflowActivities(stack.deps).all()
    return [
        Worker(env.client, task_queue=q, workflows=ALL_WORKFLOWS, activities=acts,
               workflow_runner=sandbox_runner())
        for q in (INTERACTIVE_QUEUE, BULK_QUEUE, PARSE_QUEUE)
    ]


async def test_agenda_extracted_end_to_end(env, stack):
    ws = workers(env, stack)
    async with ws[0], ws[2]:
        result = await env.client.execute_workflow(
            ExtractOrGenerateWorkflow.run,
            ExtractOrGenerateInput(
                tenant_id=TENANT, session_id=SESSION, user_id="u1", doc_ids=["docA"], artifact_type="agenda", spec=AGENDA),
            id=f"{TENANT}:agenda:{uuid.uuid4()}", task_queue=INTERACTIVE_QUEUE,
        )
    assert result.source == "extracted" and stack.llm.calls == []


async def test_insights_with_failing_persona_and_retry_item(env, stack):
    broken = {"on": True}

    def reply(messages):
        if broken["on"] and "risk advisor" in messages[0].content:
            raise NonRetryable("blocked")
        return default_responder(messages, "m", {"required": ["insights"]})

    override(stack, "insights", reply)
    inp = MapReduceInput(
        artifact_type="insights", spec=INSIGHTS,
        tenant_id=TENANT, session_id=SESSION, user_id="u1", doc_ids=["docA", "docB"],
        persona_ids=["risk", "strategy"],
        items=[{"id": "a1", "title": "Budget capex increase"}], retry_window_s=3600,
    )
    ws = workers(env, stack)
    async with ws[0], ws[1], ws[2]:
        handle = await env.client.start_workflow(
            MapReduceWorkflow.run, inp, id=f"{TENANT}:insights:{uuid.uuid4()}",
            task_queue=BULK_QUEUE,
        )
        status = None
        for _ in range(200):
            status = await handle.query(MapReduceWorkflow.status)
            if status.state == "completed_with_gaps":
                break
            await env.sleep(1)
        assert status.state == "completed_with_gaps"
        broken["on"] = False
        await handle.signal(MapReduceWorkflow.retry_item, "risk:a1")
        try:
            result = await handle.result()
        except WorkflowFailureError as exc:  # pragma: no cover
            raise AssertionError(exc) from exc
    assert result.state == "completed" and len(result.artifact_ids) == 2


async def test_job_api_keeps_a_session_job_to_its_session(env, stack):
    users = {u: Identity(tenant_id=TENANT, user_id=u) for u in ("u1", "u2")}
    app = create_app(env.client, InMemoryTokenVerifier(users), load_config(DEFAULT_CONFIG, CONFIG_PATH),
                     StaticSessionContext(None, audience=["u1"]))
    key = uuid.uuid4().hex
    body = {"type": "agenda", "idempotency_key": key, "session_id": SESSION, "inputs": {"doc_ids": ["docA"]}}
    ws = workers(env, stack)
    async with ws[0], ws[2], httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        def auth(user):
            return {"authorization": f"Bearer {user}"}

        first = await http.post("/v1/jobs", headers=auth("u1"), json=body)
        assert first.status_code == 202, first.text
        again = await http.post("/v1/jobs", headers=auth("u1"), json={**body, "session_id": "other"})
        assert again.status_code == 409, again.text
        url = first.json()["status_url"]
        assert (await http.get(url, headers=auth("u1"))).status_code == 200
        assert (await http.get(url, headers=auth("u2"))).status_code == 404
        await env.client.get_workflow_handle(first.json()["job_id"]).result()
