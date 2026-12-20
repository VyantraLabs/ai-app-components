"""Job API: only a member of a session may start, read or steer its jobs."""
from __future__ import annotations

from contextlib import asynccontextmanager

import httpx
import pytest
from conftest import ROOT
from fake_temporal import FakeTemporalClient

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.genflow.api import create_app
from aiplane_packs.meetings import CONFIG_PATH

CONFIG = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
SID = "secret-session"
USERS = {
    "member": Identity(tenant_id="t1", user_id="u1"),
    "outsider": Identity(tenant_id="t1", user_id="u2"),
    "outsider-in-session": Identity(tenant_id="t1", user_id="u2", session_id=SID),
}
JID = "t1:agenda:k"


class Down:
    async def audience(self, tenant_id, session_id):
        raise ConnectionError("postgres://user:password@host is down")


class Untouchable:
    async def audience(self, tenant_id, session_id):
        raise AssertionError("a job without a session never asks")


def body(session_id=SID, **kw):
    return {"type": "agenda", "idempotency_key": "k", "session_id": session_id,
            "inputs": {"doc_ids": ["d1"]}, **kw}


@pytest.fixture
def temporal():
    return FakeTemporalClient()


@pytest.fixture
def created():
    return []


@pytest.fixture
def api(temporal, created):
    @asynccontextmanager
    async def make(sessions=StaticSessionContext(None, audience=["u1"])):  # noqa: B008
        async def hook(identity, job_id):
            created.append((identity.user_id, job_id))

        app = create_app(temporal, InMemoryTokenVerifier(USERS), CONFIG, sessions, on_job_created=hook)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as http:
            async def call(user, method, path, **kw):
                return await http.request(method, path, headers={"authorization": f"Bearer {user}"}, **kw)

            yield call

    return make


def refused(response, status, detail):
    assert (response.status_code, response.json()) == (status, {"detail": detail}), response.text
    assert SID not in response.text


@pytest.mark.parametrize(("user", "sid"), [("outsider", SID), ("outsider-in-session", None)])
async def test_a_non_member_starts_nothing(api, temporal, created, user, sid):
    async with api() as call:
        refused(await call(user, "POST", "/v1/jobs", json=body(sid)), 403, "not_a_session_member")
    assert temporal.start_calls == [] and created == []


async def test_without_an_audience_port_no_session_job_starts(api, temporal):
    async with api(None) as call:
        refused(await call("member", "POST", "/v1/jobs", json=body()), 403, "not_a_session_member")
    assert temporal.start_calls == []


async def test_a_failing_audience_port_is_a_503_that_leaks_nothing(api, temporal, caplog):
    async with api(Down()) as call:
        refused(await call("member", "POST", "/v1/jobs", json=body()),
                503, "session membership could not be checked")
    assert temporal.start_calls == []
    assert "password" not in caplog.text and SID not in caplog.text


async def test_a_member_starts_a_job_that_records_its_session(api, temporal, created):
    async with api() as call:
        assert (await call("member", "POST", "/v1/jobs", json=body())).status_code == 202
        assert (await call("member", "GET", f"/v1/jobs/{JID}")).status_code == 200
        assert (await call("member", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 202
    assert temporal.start_calls[0]["memo"] == {"session_id": SID}
    assert created == [("u1", JID)]


async def test_a_job_without_a_session_never_asks_for_an_audience(api, temporal):
    async with api(Untouchable()) as call:
        assert (await call("member", "POST", "/v1/jobs", json=body(None))).status_code == 202
        assert (await call("outsider", "GET", f"/v1/jobs/{JID}")).status_code == 200
        assert (await call("outsider", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 202
    assert temporal.start_calls[0]["memo"] == {"session_id": ""}


async def test_translating_session_artifacts_through_the_api_is_refused(api, temporal):
    artifact = {"artifact_id": "a", "tenant_id": "t1", "session_id": SID, "type": "insights",
                "content": {}, "input_hash": "h", "prompt_version": "1", "model": "m"}
    job = {"type": "translation", "idempotency_key": "k",
           "inputs": {"artifacts": [artifact], "language": "fr"}}
    async with api() as call:
        refused(await call("member", "POST", "/v1/jobs", json=job),
                422, "session artifacts are translated by the job that made them")
    assert temporal.start_calls == []


@pytest.mark.parametrize(("first", "second"), [(SID, "other"), (SID, None), (None, SID)])
async def test_a_key_of_another_sessions_job_is_a_conflict(api, created, first, second):
    async with api() as call:
        assert (await call("member", "POST", "/v1/jobs", json=body(first))).status_code == 202
        refused(await call("member", "POST", "/v1/jobs", json=body(second)),
                409, "idempotency_key is in use by another job")
    assert created == [("u1", JID)]


def steer(jid):
    return [("GET", f"/v1/jobs/{jid}", {}), ("POST", f"/v1/jobs/{jid}/cancel", {}),
            ("POST", f"/v1/jobs/{jid}/retry-item", {"json": {"item_id": "x"}})]


@pytest.mark.parametrize("why", ["not a member", "no memo"])
async def test_a_job_of_a_session_is_not_found_by_others(api, temporal, why):
    async with api() as call:
        await call("member", "POST", "/v1/jobs", json=body())
        user = "outsider"
        if why == "no memo":  # started before sessions were recorded, or by something else
            temporal.workflows[JID]["memo"] = {}
            user = "member"
        missing = await call(user, "GET", "/v1/jobs/t1:agenda:nope")
        for method, path, kw in steer(JID):
            response = await call(user, method, path, **kw)
            refused(response, 404, "job not found")
            assert response.content == missing.content
    assert temporal.workflows[JID]["signals"] == []
