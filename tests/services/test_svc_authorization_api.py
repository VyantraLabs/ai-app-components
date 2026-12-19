"""Connector authorisation on the job API: only the signed-in user who started a flow can finish it."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from connectors.connectors_helpers import (
    CONFIG,
    conn,
    google_manifest,
    m365_manifest,
    public,
)
from genflow.fake_temporal import FakeTemporalClient

from aiplane.connectors.contracts import AuthorizationRequired, ConnectorDenied
from aiplane.connectors.egress import client_factory_for
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.oauth import TokenBroker
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.connectors.secrets import InMemorySecretStore
from aiplane.core.models import Identity
from aiplane.services import job_api

from .conftest import DEV_PORTS

PATH = "/v1/connector-authorizations"
CODE, REFRESH = "AUTH-CODE-abc123", "REFRESH-TOKEN-qqq-555"
USERS = {  # token name: (tenant, user, roles)
    "u1": ("t1", "u1", "[member]"),
    "victim": ("t1", "victim", "[member]"),
    "norole": ("t1", "u1", "[]"),
    "twin": ("t2", "u1", "[member]"),
}
REFUSED = {"detail": "invalid_authorization"}


class World:
    def __init__(self, manifest=None) -> None:
        self.posts: list[dict[str, str]] = []
        self.answer: httpx.Response | BaseException | None = None
        self.now = 1000.0
        self.manifest = manifest or google_manifest()
        self.conn = conn(self.manifest)
        self.store = InMemorySecretStore({"s/c1/client_id": "app-id", "s/c1/client_secret": "app-secret"})
        transport = httpx.MockTransport(self.google)
        self.broker = TokenBroker(self.store, client_factory_for(transport, public), lambda: self.now)
        self.manifests = ManifestRegistry()
        self.manifests.approve(self.manifest, "tester")
        self.audit = InMemoryAuditSink()
        self.harness = DefaultConnectorHarness(
            self.manifests, InMemoryConnectionStore([self.conn]), self.broker, self.audit,
            transport=transport, resolver=public,
        )

    def google(self, request: httpx.Request) -> httpx.Response:
        self.posts.append({k: v[0] for k, v in parse_qs(request.content.decode()).items()})
        if isinstance(self.answer, BaseException):
            raise self.answer
        if self.answer is not None:
            return self.answer
        body = {"access_token": f"AT-{len(self.posts)}", "expires_in": 3600}
        if self.posts[-1]["grant_type"] == "authorization_code":
            body["refresh_token"] = REFRESH
        return httpx.Response(200, json=body)

    async def state(self, user: str = "u1") -> str:
        """The state of an authorize URL, started the way a real call starts one."""
        with pytest.raises(AuthorizationRequired) as err:
            await self.broker.access_token(
                self.manifest, self.conn, Identity(tenant_id="t1", user_id=user, roles=["member"])
            )
        return parse_qs(urlsplit(err.value.authorize_url).query)["state"][0]

    async def refresh_of(self, user: str) -> str | None:
        return await self.store.get(f"s/c1/users/{hashlib.sha256(user.encode()).hexdigest()}/refresh")

    def outcomes(self) -> list[tuple[str, str]]:
        return [(r.outcome, r.detail) for r in self.audit.records]


@pytest.fixture
def world():
    return World()


@pytest.fixture
async def http(world, dev_settings, tmp_path):
    ports = tmp_path / "ports.yaml"
    users = "".join(
        f"    tok-{name}: {{tenant_id: {tenant}, user_id: {user}, roles: {roles}}}\n"
        for name, (tenant, user, roles) in USERS.items()
    )
    ports.write_text(DEV_PORTS.replace("  tokens:\n", f"  tokens:\n{users}"))
    app, res = await job_api.build_app(
        dev_settings(host_ports_path=ports), temporal=FakeTemporalClient(), authorizer=world.harness
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        yield client
    await res.aclose()


def auth(user="u1"):
    return {"authorization": f"Bearer tok-{user}"}


async def finish(http, state, code=CODE, user="u1"):
    return await http.post(PATH, json={"state": state, "code": code}, headers=auth(user))


def refused(r):
    assert (r.status_code, r.json()) == (400, REFUSED), r.text


async def test_full_flow_stores_the_refresh_token_for_the_caller(http, world, caplog):
    caplog.set_level(logging.DEBUG)
    state = await world.state()
    r = await finish(http, state)
    assert (r.status_code, r.content) == (204, b""), r.text
    assert await world.refresh_of("u1") == REFRESH
    assert world.posts[0]["code"] == CODE
    token = await world.broker.access_token(world.manifest, world.conn, Identity(tenant_id="t1", user_id="u1"))
    assert token == "AT-2" and world.posts[1]["refresh_token"] == REFRESH
    (record,) = world.audit.records
    assert (record.operation, record.kind, record.outcome, record.detail) == ("authorize", None, "ok", "ok")
    assert (record.tenant_id, record.user_id, record.connection_id, record.connector) == (
        "t1", "u1", "c1", world.manifest.name
    )
    assert record.args_hash == hashlib.sha256(b"{}").hexdigest()
    for text in (str(r.headers), record.model_dump_json(), caplog.text):
        for secret in (state, state.split(".")[0], CODE, REFRESH, "AT-2"):
            assert secret not in text


@pytest.mark.parametrize("damage", [lambda s: s[:-4] + "AAAA", lambda s: "garbage", lambda s: "a.b"])
async def test_tampered_or_garbage_state_is_refused_without_traffic(http, world, damage):
    refused(await finish(http, damage(await world.state())))
    assert world.posts == [] and world.outcomes() == [("denied", "state_refused")]


async def test_replay_is_refused_after_one_token_request(http, world):
    state = await world.state()
    assert (await finish(http, state)).status_code == 204
    refused(await finish(http, state))
    assert len(world.posts) == 1
    assert world.outcomes() == [("ok", "ok"), ("denied", "state_refused")]


async def test_a_victim_cannot_complete_the_attackers_flow(http, world):
    state = await world.state("u1")  # u1 is the attacker: the victim opens their authorize URL
    refused(await finish(http, state, user="victim"))
    assert world.posts == [] and await world.refresh_of("victim") is None and await world.refresh_of("u1") is None
    (record,) = world.audit.records
    assert (record.user_id, record.outcome, record.detail) == ("victim", "denied", "user_mismatch")
    assert record.connection_id == ""  # the state's claim is unverified
    assert (await finish(http, state)).status_code == 204


async def test_another_tenant_cannot_complete_it(http, world):
    refused(await finish(http, await world.state(), user="twin"))
    assert world.posts == [] and world.outcomes() == [("denied", "connection_not_found")]


async def test_caller_without_the_connection_role_is_refused(http, world):
    refused(await finish(http, await world.state(), user="norole"))
    assert world.posts == [] and world.outcomes() == [("denied", "role_denied")]


@pytest.mark.parametrize("change,detail", [
    (lambda w: setattr(w.conn, "enabled", False), "connection_disabled"),
    (lambda w: setattr(w.conn, "version", "0.0.0"), "manifest_not_approved"),
])
async def test_unusable_connection_is_refused(http, world, change, detail):
    state = await world.state()
    change(world)
    refused(await finish(http, state))
    assert world.posts == [] and world.outcomes() == [("denied", detail)]


async def test_expired_state_is_refused(http, world):
    state = await world.state()
    world.now += 601
    refused(await finish(http, state))
    assert world.posts == [] and world.outcomes() == [("denied", "state_refused")]


@pytest.mark.parametrize("headers", [{}, {"authorization": "Bearer nope"}, {"authorization": "tok-u1"}])
async def test_a_bearer_token_is_required(http, world, headers):
    r = await http.post(PATH, json={"state": await world.state(), "code": CODE}, headers=headers)
    assert r.status_code == 401
    assert world.posts == [] and world.audit.records == []


@pytest.mark.parametrize("body", [
    CODE.encode(),
    b"",
    f'["{CODE}"]'.encode(),
    f'{{"code": "{CODE}"}}'.encode(),
    f'{{"state": "", "code": "{CODE}"}}'.encode(),
    f'{{"state": "s", "code": "{CODE}", "user_id": "victim"}}'.encode(),
    f'{{"state": "{"s" * 4097}", "code": "{CODE}"}}'.encode(),
    f'{{"state": "s", "code": "{CODE}{"c" * 2048}"}}'.encode(),
])
async def test_malformed_body_is_refused_without_echoing_it(http, world, body):
    r = await http.post(PATH, content=body, headers={**auth(), "content-type": "application/json"})
    refused(r)
    assert CODE not in r.text and world.posts == []


@pytest.mark.parametrize("answer,status,detail", [
    (httpx.Response(400, json={"error": "invalid_grant", "error_description": "PROVIDER-TEXT"}), 400, "upstream_400"),
    (httpx.Response(500, text="PROVIDER-TEXT"), 502, "upstream_500"),
    (httpx.ReadTimeout("PROVIDER-TEXT"), 502, "timeout"),
    (httpx.Response(200, json={"access_token": "PROVIDER-TEXT"}), 502, "connectorerror"),
])
async def test_token_endpoint_failures(http, world, caplog, answer, status, detail):
    caplog.set_level(logging.DEBUG)
    state = await world.state()
    world.answer = answer
    r = await finish(http, state)
    assert r.status_code == status
    assert r.json() == (REFUSED if status == 400 else {"detail": "the source system did not answer"})
    assert await world.refresh_of("u1") is None
    assert world.outcomes() == [("error", detail)]
    for secret in ("PROVIDER-TEXT", CODE, state):
        assert secret not in caplog.text


async def test_route_is_mounted_only_when_the_job_api_builds_connectors(dev_settings, m365_manifests):
    for overrides, status in (({}, 404), ({"connector_manifest_dir": m365_manifests}, 401)):
        app, res = await job_api.build_app(dev_settings(**overrides), temporal=FakeTemporalClient())
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
            assert (await client.post(PATH, json={})).status_code == status
        await res.aclose()


async def test_a_cancelled_completion_is_not_audited_as_ok(world):
    state = await world.state()
    world.answer = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await world.harness.complete_authorization(Identity(tenant_id="t1", user_id="u1", roles=["member"]), state, CODE)
    assert world.outcomes() == [("error", "cancelled")]


def unsigned_state(connection_id: str, user_id: str) -> str:
    claims = json.dumps({"c": connection_id, "u": user_id}).encode()
    return base64.urlsafe_b64encode(claims).decode().rstrip("=") + ".sig"


@pytest.mark.parametrize("manifest,detail", [
    (m365_manifest, "state_refused"),  # obo: a user flow, but not one that is completed here
    (lambda: load_manifest(CONFIG / "google_workspace_app.yaml"), "app_only_interactive"),
])
async def test_a_connection_that_is_not_authorisation_code_is_refused(manifest, detail):
    world = World(manifest())
    identity = Identity(tenant_id="t1", user_id="u1", roles=["member"])
    with pytest.raises(ConnectorDenied):
        await world.harness.complete_authorization(identity, unsigned_state("c1", "u1"), CODE)
    assert world.posts == [] and world.outcomes() == [("denied", detail)]


async def test_an_oversized_body_is_refused(http, world):
    body = json.dumps({"state": await world.state(), "code": CODE}).encode() + b" " * 8192
    refused(await http.post(PATH, content=body, headers=auth()))
    assert world.posts == [] and world.audit.records == []
