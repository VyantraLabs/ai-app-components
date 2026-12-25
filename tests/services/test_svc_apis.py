"""Each API built in dev mode with no infrastructure, driven in process."""
from __future__ import annotations

import httpx
import pytest
from genflow.fake_temporal import FakeTemporalClient

from aiplane.core.models import DocumentBlob
from aiplane.services import chat_api, compose, job_api, retrieval_api

BEARER = {"Authorization": "Bearer dev-token"}


def client_for(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc")


async def assert_dev_health(client: httpx.AsyncClient, *expected_in_memory: str) -> None:
    live = await client.get("/healthz")
    assert live.status_code == 200
    assert live.json()["status"] == "ok" and live.json()["mode"] == "dev"
    for name in expected_in_memory:
        assert any(n.startswith(name) for n in live.json()["in_memory"])
    ready = await client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready", "checks": {}, "mode": "dev", "in_memory": live.json()["in_memory"], "events_durability": "jetstream"}


async def test_retrieval_api_in_dev_mode(dev_settings):
    app, res = await retrieval_api.build_app(dev_settings())
    async with client_for(app) as client:
        await assert_dev_health(client, "postgres", "llm gateway", "host port token_verifier")
        assert (await client.post("/v1/search", json={"query": "budget"})).status_code == 401
        found = await client.post("/v1/search", json={"query": "budget"}, headers=BEARER)
        assert found.status_code == 200 and found.json() == []
    await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_job_api_in_dev_mode_with_a_fake_temporal_client(dev_settings):
    temporal = FakeTemporalClient()
    app, res = await job_api.build_app(dev_settings(), temporal=temporal)
    body = {"type": "agenda", "idempotency_key": "k1", "inputs": {"doc_ids": ["d1"]}}
    async with client_for(app) as client:
        await assert_dev_health(client, "redis")
        assert (await client.post("/v1/jobs", json=body)).status_code == 401
        created = await client.post("/v1/jobs", json=body, headers=BEARER)
        assert created.status_code == 202 and created.json()["job_id"] == "t1:agenda:k1"
    assert temporal.start_calls[0]["id"] == "t1:agenda:k1"
    await res.aclose()


async def test_job_api_refuses_a_requester_outside_the_session(dev_settings, ports_file, session_member):
    ports_file.write_text(ports_file.read_text().replace("audience: [u1]", "audience: [someone-else]"))
    temporal = FakeTemporalClient()
    app, res = await job_api.build_app(dev_settings(), temporal=temporal)
    body = {"type": "agenda", "idempotency_key": "k1", "inputs": {"doc_ids": ["d1"]}}
    async with client_for(app) as client:
        refused = await client.post("/v1/jobs", json=body, headers=BEARER)
    assert (refused.status_code, refused.json()) == (403, {"detail": "not_a_session_member"})
    assert temporal.start_calls == []
    await res.aclose()


async def test_job_api_needs_a_temporal_address_even_in_dev(dev_settings):
    from aiplane.services.settings import SettingsError

    with pytest.raises(SettingsError, match="AIPLANE_TEMPORAL_ADDRESS"):
        await job_api.build_app(dev_settings(temporal_address=None))


@pytest.mark.usefixtures("session_member")
async def test_chat_api_in_dev_mode(dev_settings):
    app, res = await chat_api.build_app(dev_settings())
    turn = {"conversation_id": "c1", "session_id": "s1", "message": "what is the budget?", "persona_id": "risk"}
    async with client_for(app) as client:
        await assert_dev_health(client, "postgres", "redis", "llm gateway")
        assert (await client.post("/v1/chat/turns", json=turn)).status_code == 401
        answered = await client.post("/v1/chat/turns", json=turn, headers=BEARER)
        assert answered.status_code == 200, answered.text
    await res.aclose()


async def test_chat_answers_from_a_document_without_a_reranker(dev_settings, monkeypatch):
    """Fused search scores are about 0.03, so the runtime's 0.2 evidence threshold must not apply to them."""
    built, make = [], compose.build_agent_runtime
    monkeypatch.setattr(compose, "build_agent_runtime", lambda *a: built.append(make(*a)) or built[0])
    app, res = await chat_api.build_app(dev_settings())
    runtime = built[0]
    runtime.deps.llm.responder = lambda messages, model, schema: "It is 40 thousand [E1]."
    await runtime.deps.retriever.ingest(DocumentBlob(
        tenant_id="t1", doc_id="d1", filename="d.md", media_type="text/markdown",
        data=b"# Budget\n\nThe marketing budget is 40 thousand.\n",
    ))
    turn = {"conversation_id": "c1", "message": "marketing budget", "scope": {"doc_ids": ["d1"]}}
    async with client_for(app) as client:
        answered = await client.post("/v1/chat/turns", json=turn, headers=BEARER)
    assert answered.json()["grounded"], answered.json()
    assert answered.json()["citations"][0]["doc_id"] == "d1"
    await res.aclose()
