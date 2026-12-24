"""`GET /v1/jobs/{id}` answers when no worker is up (T70): the status query gets two seconds, then the
answer comes from the Temporal server's own record of the run, marked `source: describe`."""
from __future__ import annotations

import asyncio
from datetime import timedelta

import httpx
import pytest
from conftest import ROOT
from fake_temporal import FakeTemporalClient
from temporalio.client import WorkflowExecutionStatus
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.genflow import api
from aiplane.genflow.api import create_app
from aiplane_packs.meetings import CONFIG_PATH

CONFIG = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
USERS = {
    "owner": Identity(tenant_id="t1", user_id="u1"),
    "colleague": Identity(tenant_id="t1", user_id="u2"),
    "other-tenant": Identity(tenant_id="t2", user_id="u1"),
    "colon-tenant": Identity(tenant_id="t1:agenda", user_id="u1"),
}
JID = "t1:agenda:k"
START = {"type": "agenda", "idempotency_key": "k", "inputs": {"doc_ids": ["d1"]}}


def client_for(temporal):
    app = create_app(temporal, InMemoryTokenVerifier(USERS), CONFIG, StaticSessionContext(None, audience=["u1"]))
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def call(http, user, method, path, **kw):
    return await http.request(method, path, headers={"authorization": f"Bearer {user}"}, **kw)


@pytest.fixture
async def started():
    temporal = FakeTemporalClient()
    async with client_for(temporal) as http:
        assert (await call(http, "owner", "POST", "/v1/jobs", json=START)).status_code == 202
        yield temporal, http


async def test_with_a_worker_the_response_is_unchanged(started):
    _, http = started
    body = (await call(http, "owner", "GET", f"/v1/jobs/{JID}")).json()
    assert "source" not in body and body["state"] == "running" and body["type"] == "agenda"


async def test_without_a_worker_the_status_comes_from_the_server_record(started):
    temporal, http = started
    live = (await call(http, "owner", "GET", f"/v1/jobs/{JID}")).json()
    temporal.query_down = True
    body = (await call(http, "owner", "GET", f"/v1/jobs/{JID}")).json()
    assert body.pop("source") == "describe"
    assert body == live


@pytest.mark.parametrize(("execution", "state"), [
    (WorkflowExecutionStatus.FAILED, "failed"),
    (WorkflowExecutionStatus.TERMINATED, "failed"),
    (WorkflowExecutionStatus.TIMED_OUT, "failed"),
    (WorkflowExecutionStatus.CANCELED, "cancelled"),
])
async def test_a_closed_job_reports_how_it_ended(started, execution, state):
    temporal, http = started
    temporal.query_down = True
    temporal.workflows[JID]["execution_status"] = execution
    body = (await call(http, "owner", "GET", f"/v1/jobs/{JID}")).json()
    assert body["state"] == state and body["source"] == "describe"


async def test_a_completed_job_reports_its_gaps_and_results_from_its_result(started):
    temporal, http = started
    temporal.query_down = True
    temporal.workflows[JID]["execution_status"] = WorkflowExecutionStatus.COMPLETED
    temporal.workflows[JID]["result"] = {"state": "completed_with_gaps", "artifact_id": "art_1", "failed": ["x"]}
    body = (await call(http, "owner", "GET", f"/v1/jobs/{JID}")).json()
    assert (body["state"], body["percent"], body["result_refs"]) == ("completed_with_gaps", 100, ["art_1"])


@pytest.mark.parametrize("user", ["other-tenant", "colleague", "colon-tenant"])
async def test_the_fallback_shows_nothing_to_another_tenant_or_user(started, user):
    temporal, http = started
    temporal.query_down = True
    response = await call(http, user, "GET", f"/v1/jobs/{JID}")
    assert response.status_code == 404 and "agenda" not in response.text


async def test_the_fallback_refuses_an_id_that_only_looks_like_the_callers_tenant(started):
    temporal, http = started
    jid = "t1:agenda:agenda:k"  # tenant "t1:agenda"'s job; its prefix is also tenant "t1"'s
    temporal.workflows[jid] = {**temporal.workflows[JID]}
    temporal.query_down = True
    assert (await call(http, "owner", "GET", f"/v1/jobs/{jid}")).status_code == 404


async def test_a_job_that_does_not_exist_is_still_a_404(started):
    _, http = started
    assert (await call(http, "owner", "GET", "/v1/jobs/t1:agenda:nope")).status_code == 404


async def test_on_a_real_server_with_no_worker_up_the_status_does_not_hang(monkeypatch):
    try:
        env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal dev server unavailable: {exc!s:.120}")
    monkeypatch.setattr(api, "STATUS_QUERY_TIMEOUT", timedelta(seconds=1))
    async with env, client_for(env.client) as http:
        assert (await call(http, "owner", "POST", "/v1/jobs", json=START)).status_code == 202
        async with asyncio.timeout(10):  # the workflow task is never taken: the query would wait for ever
            response = await call(http, "owner", "GET", f"/v1/jobs/{JID}")
    assert response.status_code == 200
    assert (response.json()["state"], response.json()["source"]) == ("running", "describe")


async def test_on_a_real_server_a_finished_job_is_reported_after_its_worker_is_gone(monkeypatch):
    import lost_worker_main as main
    from conftest import TENANT
    from temporalio.worker import Worker

    from aiplane.core.models import Artifact
    from aiplane.genflow.activities import GenflowActivities
    from aiplane.genflow.policies import BULK_QUEUE, sandbox_runner
    from aiplane.genflow.workflows import ALL_WORKFLOWS

    try:
        env = await WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)
    except Exception as exc:  # noqa: BLE001 - download blocked, no binary, no network
        pytest.skip(f"Temporal dev server unavailable: {exc!s:.120}")
    monkeypatch.setattr(api, "STATUS_QUERY_TIMEOUT", timedelta(seconds=1))
    art = Artifact(artifact_id="art_a", tenant_id=TENANT, session_id=None, type="insights",
                   content={"insights": [{"title": "t", "body": "b"}]}).model_dump(mode="json")
    deps = main.build_deps(main.FakeLLM(responder=main.default_responder))
    async with env, client_for(env.client) as http:
        worker = Worker(env.client, task_queue=BULK_QUEUE, workflows=ALL_WORKFLOWS,
                        activities=GenflowActivities(deps).all(), workflow_runner=sandbox_runner())
        async with worker:
            await call(http, "owner", "POST", "/v1/jobs",
                       json={"type": "translation", "idempotency_key": "k", "inputs": {"artifacts": [art], "language": "fr"}})
            async with asyncio.timeout(30):
                live = {}
                while live.get("state") != "completed":
                    live = (await call(http, "owner", "GET", "/v1/jobs/t1:translation:k")).json()
                    await asyncio.sleep(0.2)
        async with asyncio.timeout(10):
            gone = (await call(http, "owner", "GET", "/v1/jobs/t1:translation:k")).json()
    assert gone.pop("source") == "describe"
    assert gone["state"] == "completed" and gone["result_refs"] == live["result_refs"] != []
