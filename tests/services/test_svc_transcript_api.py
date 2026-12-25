"""GET /v1/sessions/{id}/transcript: identity from the token, members with the transcript channel only."""
from __future__ import annotations

import httpx
import pytest
from fastapi import FastAPI

from aiplane.core.models import Identity, Segment
from aiplane.realtime import ChannelPolicy
from aiplane.services import job_api
from aiplane.speech.store import InMemorySegmentStore

pytest_plugins = ["support.pg"]

POLICY = ChannelPolicy(role_suffixes={"member": ["transcript"], "guest": ["captions"]})
USERS = {
    "tok-alice": Identity(tenant_id="t1", user_id="alice", roles=["member"]),
    "tok-bob": Identity(tenant_id="t1", user_id="bob", roles=["member"]),  # not in the audience
    "tok-guest": Identity(tenant_id="t1", user_id="guest", roles=["guest"]),
    "tok-carol": Identity(tenant_id="t2", user_id="carol", roles=["member"]),
}


class Verifier:
    async def verify(self, token: str) -> Identity:
        if token not in USERS:
            raise PermissionError("bad token")
        return USERS[token]


class Audience:
    broken = False

    async def audience(self, tenant_id: str, session_id: str) -> list[str]:
        if self.broken:
            raise RuntimeError("SECRET host detail")
        return ["alice", "guest", "carol"]


def seg(sid, start, tenant="t1", **kw):
    return Segment(segment_id=sid, tenant_id=tenant, session_id="s1", start_ms=start, end_ms=start + 10, text=sid, **kw)


@pytest.fixture
async def world():
    store, audience = InMemorySegmentStore(), Audience()
    for s in (
        seg("keep", 0), seg("gone", 100, source="excluded"), seg("covered", 500), seg("later", 900),
        seg("corrected", 0, pass_="corrected"), seg("other", 0, tenant="t2"),
    ):
        await store.upsert(s)
    await store.add_span("t1", "s1", 400, 600)
    await store.close_span("t1", "s1", 600)
    app = FastAPI()
    app.include_router(job_api.transcript_router(store, Verifier(), audience, POLICY))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        yield client, audience


def get(client, token="alice"):
    headers = {"authorization": f"Bearer tok-{token}"} if token else {}
    return client.get("/v1/sessions/s1/transcript", headers=headers)


async def test_member_gets_visible_live_segments_only(world):
    client, _ = world
    r = await get(client)
    assert r.status_code == 200
    assert [s["segment_id"] for s in r.json()["segments"]] == ["keep", "later"]
    assert r.json()["segments"][0]["pass"] == "live"  # by alias


async def test_no_token_is_401(world):
    assert (await get(world[0], None)).status_code == 401
    assert (await world[0].get("/v1/sessions/s1/transcript", headers={"authorization": "Bearer nope"})).status_code == 401


async def test_non_member_is_403(world):
    r = await get(world[0], "bob")
    assert r.status_code == 403 and r.json()["detail"] == "not_a_session_member"


async def test_role_without_the_transcript_suffix_is_403(world):
    assert (await get(world[0], "guest")).status_code == 403


async def test_another_tenants_rows_never_appear(world):
    r = await get(world[0], "carol")
    assert r.status_code == 200 and [x["segment_id"] for x in r.json()["segments"]] == ["other"]


async def test_port_error_is_503_without_detail(world):
    client, audience = world
    audience.broken = True
    r = await get(client)
    assert r.status_code == 503 and "SECRET" not in r.text and r.headers["retry-after"] == "5"


async def test_route_is_absent_without_postgres(dev_settings, session_member):
    app, res = await job_api.build_app(dev_settings(), temporal=object())  # type: ignore[arg-type]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        assert (await client.get("/v1/sessions/s1/transcript", headers={"authorization": "Bearer dev-token"})).status_code == 404
    await res.aclose()


async def test_route_is_mounted_with_postgres_on_the_one_pool(dev_settings, session_member):
    from pydantic import SecretStr

    app, res = await job_api.build_app(
        dev_settings(pg_url=SecretStr("postgresql://x@127.0.0.1:1/none")), temporal=object()  # type: ignore[arg-type]
    )
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            r = await client.get("/v1/sessions/s1/transcript", headers={"authorization": "Bearer dev-token"})
        assert r.status_code == 403 and r.json()["detail"] == "no_transcript_channel"  # routed, before any query
        assert res.pg_pool is not None
    finally:
        await res.aclose()


async def test_a_failing_store_is_500_without_detail():
    class Broken(InMemorySegmentStore):
        async def list(self, *args):
            raise RuntimeError("SECRET row detail")

    app = FastAPI()
    app.include_router(job_api.transcript_router(Broken(), Verifier(), Audience(), POLICY))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        r = await get(client)
    assert r.status_code == 500 and "SECRET" not in r.text


@pytest.mark.integration
async def test_postgres_rows_of_another_tenant_never_come_back(pg_app_conninfo):
    from aiplane.speech.pgstore import PostgresSegmentStore

    store = PostgresSegmentStore(pg_app_conninfo)
    await store.create_schema()
    for s in (seg("mine", 0), seg("theirs", 0, tenant="t2")):
        await store.upsert(s)
    app = FastAPI()
    app.include_router(job_api.transcript_router(store, Verifier(), Audience(), POLICY))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        mine, theirs = await get(client), await get(client, "carol")
    assert [x["segment_id"] for x in mine.json()["segments"]] == ["mine"]
    assert [x["segment_id"] for x in theirs.json()["segments"]] == ["theirs"]
