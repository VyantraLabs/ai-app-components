"""Job API: immediate job id, idempotency key, tenant isolation, cancel and retry."""
from __future__ import annotations

import httpx
import pytest
from genflow.fake_temporal import FakeTemporalClient

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.genflow.api import create_app
from aiplane.genflow.policies import (
    BULK_QUEUE,
    INGEST_QUEUE,
    INTERACTIVE_QUEUE,
    event_job_id,
)
from aiplane_packs.meetings import CONFIG_PATH

from .conftest import DEFAULT_CONFIG

CONFIG = load_config(DEFAULT_CONFIG, CONFIG_PATH)
MEMBERS = StaticSessionContext(None, audience=["u1", "u2"])


def ident(tenant, user="u1"):
    return Identity(tenant_id=tenant, user_id=user, session_id="s1")


@pytest.fixture
def temporal():
    return FakeTemporalClient()


@pytest.fixture
async def http(temporal):
    verifier = InMemoryTokenVerifier({"tok-a": ident("ta"), "tok-b": ident("tb", "u2")})
    app = create_app(temporal, verifier, CONFIG, MEMBERS)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        yield c


def auth(token="tok-a"):
    return {"authorization": f"Bearer {token}"}


BODY = {"type": "agenda", "idempotency_key": "k1", "inputs": {"doc_ids": ["d1"]}}


async def test_create_job_returns_202_with_id_and_routes_queue(http, temporal):
    r = await http.post("/v1/jobs", json=BODY, headers=auth())
    assert r.status_code == 202
    body = r.json()
    assert body["job_id"] == "ta:agenda:k1" and body["events_job_id"] == event_job_id("ta:agenda:k1")
    call = temporal.start_calls[0]
    assert call["workflow"] == "ExtractOrGenerateWorkflow" and call["task_queue"] == INTERACTIVE_QUEUE
    assert call["arg"].tenant_id == "ta" and call["arg"].user_id == "u1"
    assert call["arg"].session_id == "s1"


@pytest.mark.parametrize("job_type,queue", [
    ("pack_ingest", INGEST_QUEUE), ("insights", BULK_QUEUE), ("minutes", BULK_QUEUE),
])
async def test_job_types_map_to_queues(http, temporal, job_type, queue):
    inputs = {
        "pack_ingest": {"doc_ids": ["d"]},
        "insights": {"doc_ids": ["d"], "persona_ids": ["risk"], "items": [{"title": "x"}]},
        "minutes": {"items": [{"title": "x"}]},
    }[job_type]
    r = await http.post("/v1/jobs", json={"type": job_type, "idempotency_key": "k", "inputs": inputs},
                        headers=auth())
    assert r.status_code == 202 and temporal.start_calls[0]["task_queue"] == queue


async def test_same_idempotency_key_returns_same_job(http, temporal):
    a = await http.post("/v1/jobs", json=BODY, headers=auth())
    b = await http.post("/v1/jobs", json=BODY, headers=auth())
    assert a.status_code == b.status_code == 202
    assert a.json()["job_id"] == b.json()["job_id"]
    assert len(temporal.workflows) == 1
    from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
    assert temporal.start_calls[0]["id_conflict_policy"] == WorkflowIDConflictPolicy.USE_EXISTING
    assert temporal.start_calls[0]["id_reuse_policy"] == WorkflowIDReusePolicy.REJECT_DUPLICATE


async def test_different_tenants_same_key_are_different_jobs(http, temporal):
    a = await http.post("/v1/jobs", json=BODY, headers=auth("tok-a"))
    b = await http.post("/v1/jobs", json=BODY, headers=auth("tok-b"))
    assert a.json()["job_id"] != b.json()["job_id"] and len(temporal.workflows) == 2


async def test_tenant_comes_from_identity_not_body(http, temporal):
    body = {**BODY, "inputs": {"doc_ids": ["d1"], "tenant_id": "tb", "user_id": "evil"}}
    await http.post("/v1/jobs", json=body, headers=auth("tok-a"))
    assert temporal.start_calls[0]["arg"].tenant_id == "ta"
    assert temporal.start_calls[0]["arg"].user_id == "u1"


async def test_get_status_for_own_job(http):
    await http.post("/v1/jobs", json=BODY, headers=auth())
    r = await http.get("/v1/jobs/ta:agenda:k1", headers=auth())
    assert r.status_code == 200 and r.json()["state"] == "running" and r.json()["tenant_id"] == "ta"


async def test_other_tenant_cannot_read_cancel_or_retry(http, temporal):
    await http.post("/v1/jobs", json=BODY, headers=auth("tok-a"))
    for method, path, kw in [
        ("get", "/v1/jobs/ta:agenda:k1", {}),
        ("post", "/v1/jobs/ta:agenda:k1/cancel", {}),
        ("post", "/v1/jobs/ta:agenda:k1/retry-item", {"json": {"item_id": "x"}}),
    ]:
        r = await getattr(http, method)(path, headers=auth("tok-b"), **kw)
        assert r.status_code == 404, path
    assert temporal.workflows["ta:agenda:k1"]["signals"] == []


async def test_tenant_prefix_collision_is_still_isolated(temporal):
    """Tenant 'ta' must not read a job of tenant 'ta:x' even though the id starts with 'ta:'."""
    verifier = InMemoryTokenVerifier({"t1": ident("ta"), "t2": ident("ta:x")})
    app = create_app(temporal, verifier, CONFIG, MEMBERS)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.post("/v1/jobs", json=BODY, headers=auth("t2"))
        job_id = r.json()["job_id"]
        assert job_id == "ta:x:agenda:k1"
        assert (await c.get(f"/v1/jobs/{job_id}", headers=auth("t1"))).status_code == 404
        assert (await c.get(f"/v1/jobs/{job_id}", headers=auth("t2"))).status_code == 200


async def test_unknown_job_is_404_and_auth_required(http):
    assert (await http.get("/v1/jobs/ta:agenda:nope", headers=auth())).status_code == 404
    assert (await http.get("/v1/jobs/ta:agenda:k1")).status_code == 401
    assert (await http.get("/v1/jobs/ta:agenda:k1", headers=auth("bad"))).status_code == 401


async def test_cancel_signals_workflow(http, temporal):
    await http.post("/v1/jobs", json=BODY, headers=auth())
    r = await http.post("/v1/jobs/ta:agenda:k1/cancel", headers=auth())
    assert r.status_code == 202 and temporal.workflows["ta:agenda:k1"]["signals"] == [("cancel", None)]


async def test_retry_item_only_for_failed_insight_items(http, temporal):
    body = {"type": "insights", "idempotency_key": "k", "inputs": {
        "doc_ids": ["d"], "persona_ids": ["risk"], "items": [{"title": "x"}]}}
    await http.post("/v1/jobs", json=body, headers=auth())
    jid = "ta:insights:k"
    url = f"/v1/jobs/{jid}/retry-item"
    assert (await http.post(url, json={"item_id": "risk:0"}, headers=auth())).status_code == 409
    temporal.set_failed_item(jid, "risk:0")
    r = await http.post(url, json={"item_id": "risk:0"}, headers=auth())
    assert r.status_code == 202
    assert temporal.workflows[jid]["signals"] == [("retry_item", "risk:0")]
    await http.post("/v1/jobs", json=BODY, headers=auth())
    assert (await http.post("/v1/jobs/ta:agenda:k1/retry-item", json={"item_id": "x"},
                            headers=auth())).status_code == 409


async def test_validation_errors(http):
    bad_type = await http.post("/v1/jobs", json={**BODY, "type": "nope"}, headers=auth())
    assert bad_type.status_code == 422
    bad_key = await http.post("/v1/jobs", json={**BODY, "idempotency_key": "a/b"}, headers=auth())
    assert bad_key.status_code == 422
    bad_inputs = await http.post("/v1/jobs", json={**BODY, "inputs": {}}, headers=auth())
    assert bad_inputs.status_code == 422


async def test_roles_come_from_the_verified_token_not_the_body(temporal):
    who = ident("ta").model_copy(update={"roles": ["member"]})
    app = create_app(temporal, InMemoryTokenVerifier({"tok-a": who}), CONFIG, MEMBERS)
    inputs = {"doc_ids": ["d1"], "persona_ids": ["p"], "items": [], "roles": ["admin"]}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.post("/v1/jobs", json={"type": "insights", "idempotency_key": "r", "inputs": inputs}, headers=auth())
    assert r.status_code == 202 and temporal.start_calls[0]["arg"].roles == ["member"]
