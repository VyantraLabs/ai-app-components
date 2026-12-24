"""Job API: only a member of a session may start, read or steer its jobs."""
from __future__ import annotations

import re
from contextlib import asynccontextmanager

import fakeredis
import httpx
import pytest
import redis.exceptions
from conftest import ROOT
from fake_temporal import FakeTemporalClient
from redis.crc import key_slot

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.genflow.api import create_app
from aiplane.services import jobwatch
from aiplane_packs.meetings import CONFIG_PATH

CONFIG = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
SID = "secret-session"
USERS = {
    "member": Identity(tenant_id="t1", user_id="u1"),
    "outsider": Identity(tenant_id="t1", user_id="u2"),
    "outsider-in-session": Identity(tenant_id="t1", user_id="u2", session_id=SID),
    "nameless": Identity(tenant_id="t1", user_id=""),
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
    async def make(sessions=StaticSessionContext(None, audience=["u1"]), on_created=None):  # noqa: B008
        async def hook(identity, job_id, start):
            created.append((identity.user_id, job_id))

        app = create_app(temporal, InMemoryTokenVerifier(USERS), CONFIG, sessions, on_job_created=on_created or hook)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as http:
            async def call(user, method, path, **kw):
                return await http.request(method, path, headers={"authorization": f"Bearer {user}"}, **kw)

            yield call

    return make


async def test_the_hook_gets_an_identity_naming_the_jobs_session_or_none(api):
    seen = []

    async def hook(identity, job_id, start):
        seen.append(identity.session_id)

    async with api(on_created=hook) as call:
        await call("member", "POST", "/v1/jobs", json=body(SID))
        await call("member", "POST", "/v1/jobs", json=body(None) | {"idempotency_key": "p"})
    assert seen == [SID, None]


def owner_of(temporal):
    memo = dict(temporal.start_calls[0]["memo"])
    assert re.fullmatch("[0-9a-f]{32}", memo.pop("start"))
    return memo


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
        response = await call("member", "POST", "/v1/jobs", json=body())
        refused(response, 503, "session membership could not be checked")
        assert response.headers["retry-after"] == "5"
    assert temporal.start_calls == []
    assert "password" not in caplog.text and SID not in caplog.text


async def test_a_member_starts_a_job_that_records_its_session(api, temporal, created):
    async with api() as call:
        assert (await call("member", "POST", "/v1/jobs", json=body())).status_code == 202
        assert (await call("member", "GET", f"/v1/jobs/{JID}")).status_code == 200
        assert (await call("member", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 202
    assert owner_of(temporal) == {"session_id": SID}
    assert created == [("u1", JID)]


async def test_a_job_without_a_session_never_asks_for_an_audience(api, temporal, created):
    async with api(Untouchable()) as call:
        for _ in range(2):  # the creator's retry with the same key is the same job
            assert (await call("member", "POST", "/v1/jobs", json=body(None))).status_code == 202
        assert (await call("member", "GET", f"/v1/jobs/{JID}")).status_code == 200
        assert (await call("member", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 202
    assert owner_of(temporal) == {"session_id": "", "user_id": "u1"}
    assert created == [("u1", JID), ("u1", JID)]


async def test_a_job_without_a_session_is_closed_to_other_users(api, temporal, created):
    async with api() as call:
        await call("member", "POST", "/v1/jobs", json=body(None))
        refused(await call("outsider", "POST", "/v1/jobs", json=body(None)),
                409, "idempotency_key is in use by another job")
        temporal.set_failed_item(JID, "x")
        missing = await call("outsider", "GET", "/v1/jobs/t1:agenda:nope")
        for method, path, kw in steer(JID):
            response = await call("outsider", method, path, **kw)
            refused(response, 404, "job not found")
            assert response.content == missing.content
    assert created == [("u1", JID)]
    assert temporal.workflows[JID]["signals"] == []


async def test_a_job_without_a_recorded_owner_is_closed_to_everyone(api, temporal, created):
    async with api() as call:
        await call("member", "POST", "/v1/jobs", json=body(None))
        temporal.workflows[JID]["memo"] = {"session_id": ""}  # started before owners were recorded
        refused(await call("member", "POST", "/v1/jobs", json=body(None)),
                409, "idempotency_key is in use by another job")
        for method, path, kw in steer(JID):
            refused(await call("member", method, path, **kw), 404, "job not found")
    assert created == [("u1", JID)]
    assert temporal.workflows[JID]["signals"] == []


async def test_a_session_from_the_token_makes_a_session_job(api, temporal):
    async with api(StaticSessionContext(None, audience=["u1", "u2"])) as call:
        assert (await call("outsider-in-session", "POST", "/v1/jobs", json=body(None))).status_code == 202
        assert (await call("member", "GET", f"/v1/jobs/{JID}")).status_code == 200
    assert owner_of(temporal) == {"session_id": SID}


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


@pytest.mark.parametrize(("first", "second"), [(None, None), (SID, "other")])
async def test_a_reused_job_id_does_not_keep_the_old_watchers(api, temporal, first, second):
    redis = fakeredis.FakeAsyncRedis()
    watchers = jobwatch.lookup(redis, StaticSessionContext(None, audience=["u1", "u2"]))
    async with api(StaticSessionContext(None, audience=["u1", "u2"]), jobwatch.remember(redis)) as call:
        await call("member", "POST", "/v1/jobs", json=body(first))
        del temporal.workflows[JID]  # past Temporal retention the id is free, the watcher set is not
        assert (await call("outsider", "POST", "/v1/jobs", json=body(second))).status_code == 202
    assert await watchers("t1", JID) == ["u2"]


async def test_a_retry_after_a_failed_watcher_write_still_drops_the_old_watchers(api, temporal):
    server = fakeredis.FakeServer()
    redis_client = fakeredis.FakeAsyncRedis(server=server)
    async with api(on_created=jobwatch.remember(redis_client)) as call:
        await call("member", "POST", "/v1/jobs", json=body(None))
        del temporal.workflows[JID]
        server.connected = False
        with pytest.raises(redis.exceptions.ConnectionError):
            await call("outsider", "POST", "/v1/jobs", json=body(None))
        server.connected = True
        assert (await call("outsider", "POST", "/v1/jobs", json=body(None))).status_code == 202
    assert await jobwatch.lookup(redis_client, None)("t1", JID) == ["u2"]


@pytest.fixture
async def watched():
    redis_client = fakeredis.FakeAsyncRedis()
    for user in ("u1", "u2", "u3"):
        await jobwatch.remember(redis_client)(Identity(tenant_id="t1", user_id=user, session_id=SID), JID, None)
    return redis_client


async def test_watchers_of_a_session_job_are_cut_to_the_current_audience(watched):
    sessions = StaticSessionContext(None, audience=["u1", "u3", "u9"])
    assert await jobwatch.lookup(watched, sessions)("t1", JID) == ["u1", "u3"]


@pytest.mark.parametrize("sessions", [None, Down()])
async def test_watchers_are_nobody_when_the_audience_cannot_be_read(watched, sessions, caplog):
    assert await jobwatch.lookup(watched, sessions)("t1", JID) == []
    assert "password" not in caplog.text


async def test_a_session_job_without_a_recorded_session_has_no_watchers(watched):
    await watched.delete(f"{jobwatch._key('t1', JID)}:session")
    assert await jobwatch.lookup(watched, StaticSessionContext(None, audience=["u1"]))("t1", JID) == []


async def test_watchers_of_a_personal_job_never_ask_the_audience_port():
    redis_client = fakeredis.FakeAsyncRedis()
    await jobwatch.remember(redis_client)(Identity(tenant_id="t1", user_id="u1"), JID, None)
    assert await jobwatch.lookup(redis_client, Untouchable())("t1", JID) == ["u1"]


@pytest.mark.parametrize("order", [("u1", "u2"), ("u2", "u1")])
async def test_requests_for_one_start_keep_each_others_watchers_in_any_order(order):
    redis_client = fakeredis.FakeAsyncRedis()
    for user in order:
        await jobwatch.remember(redis_client)(Identity(tenant_id="t1", user_id=user), JID, "a" * 32)
    assert await jobwatch.lookup(redis_client, None)("t1", JID) == ["u1", "u2"]


async def test_a_job_without_a_start_token_drops_no_watchers():
    redis_client = fakeredis.FakeAsyncRedis()
    remember = jobwatch.remember(redis_client)
    for user in ("u1", "u2"):
        await remember(Identity(tenant_id="t1", user_id=user), JID, None)
    assert await jobwatch.lookup(redis_client, None)("t1", JID) == ["u1", "u2"]


@pytest.mark.parametrize(("sid", "second", "expected"),
                         [(None, "member", ["u1"]), (SID, "outsider", ["u1", "u2"])])
async def test_a_repeat_of_a_live_job_keeps_its_watchers(api, sid, second, expected):
    redis = fakeredis.FakeAsyncRedis()
    async with api(StaticSessionContext(None, audience=["u1", "u2"]), jobwatch.remember(redis)) as call:
        for user in ("member", second):
            assert (await call(user, "POST", "/v1/jobs", json=body(sid))).status_code == 202
    assert await jobwatch.lookup(redis, StaticSessionContext(None, audience=["u1", "u2"]))("t1", JID) == expected


async def test_a_job_without_a_session_needs_a_user_id(api, temporal, created):
    async with api() as call:
        refused(await call("nameless", "POST", "/v1/jobs", json=body(None)), 503, "token could not be checked")  # a blank id never reaches the handler
    assert temporal.start_calls == [] and created == []


async def test_an_empty_user_id_owns_no_job_without_a_session(api, temporal):
    async with api() as call:
        await call("member", "POST", "/v1/jobs", json=body(None))
        temporal.workflows[JID]["memo"] = {"session_id": "", "user_id": ""}
        temporal.set_failed_item(JID, "x")
        for method, path, kw in steer(JID):
            refused(await call("nameless", method, path, **kw), 503, "token could not be checked")
    assert temporal.workflows[JID]["signals"] == []


@pytest.mark.parametrize("tenant", ["t1", "}t", "{}", ""])  # ids are opaque, braces included
async def test_both_job_watch_keys_share_a_cluster_slot(tenant):
    keys = []

    class Redis:
        async def eval(self, script, numkeys, *args):
            keys.extend(args[:numkeys])

    await jobwatch.remember(Redis())(Identity(tenant_id=tenant, user_id="u1"), f"{tenant}:agenda:k", "a" * 32)
    assert len(keys) == 3 and all(f":{tenant}:" in k for k in keys)
    assert len({key_slot(k.encode()) for k in keys}) == 1
