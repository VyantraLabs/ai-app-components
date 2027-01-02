"""Source endpoints on the job API: identity from the token, owner-only access, schedules."""
from __future__ import annotations

import logging

import httpx
import pytest
from genflow.fake_temporal import FakeTemporalClient
from sources.src_fakes import FakeHarness
from temporalio.client import ScheduleAlreadyRunningError
from temporalio.service import RPCError, RPCStatusCode

from aiplane.connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorError,
)
from aiplane.connectors.errors import AuditUnavailable, RateLimitExceeded, UpstreamError
from aiplane.genflow.source_sync import schedule_id
from aiplane.retrieval.sources import (
    ConnectorItemAdapter,
    ConnectorLinkAdapter,
    InMemorySourceStore,
    IntakePolicy,
    SourceService,
    StaticIdentityMap,
)
from aiplane.services import job_api

from .conftest import DEV_PORTS, ROOT

URL = "https://contoso.sharepoint.com/sites/fin/Shared%20Documents/Report"
BODY = {"uri": URL, "connection_id": "c-m365"}


class Schedules(FakeTemporalClient):
    def __init__(self) -> None:
        super().__init__()
        self.schedules: dict = {}
        self.triggered: list[str] = []
        self.down = False
        self.unreachable: Exception | None = None

    async def create_schedule(self, sid, schedule):
        if self.down:
            raise RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")
        if sid in self.schedules:
            raise ScheduleAlreadyRunningError
        self.schedules[sid] = schedule

    def get_schedule_handle(self, sid):
        fake = self

        class Handle:
            def _need(self):
                if fake.unreachable:
                    raise fake.unreachable
                if sid not in fake.schedules:
                    raise RPCError("no schedule", RPCStatusCode.NOT_FOUND, b"")

            async def update(self, updater):
                self._need()
                fake.schedules[sid] = updater(None).schedule

            async def trigger(self):
                self._need()
                fake.triggered.append(sid)

            async def delete(self):
                self._need()
                del fake.schedules[sid]

        return Handle()


class Harness(FakeHarness):
    def __init__(self) -> None:
        super().__init__()
        self.tokens: list[str | None] = []

    async def invoke(self, identity, connection_id, operation, args, *, user_token=None, **kw):
        self.tokens.append(user_token)
        return await super().invoke(identity, connection_id, operation, args, user_token=user_token, **kw)


class World:
    def __init__(self) -> None:
        self.harness = Harness()
        self.harness.link(URL, self.harness.add("m365", "root", "Report", folder=True))
        self.store = InMemorySourceStore()
        self.service = SourceService(
            None, {"link": ConnectorLinkAdapter(self.harness), "connector": ConnectorItemAdapter(self.harness)},
            self.store, StaticIdentityMap(), IntakePolicy(),
        )
        self.temporal = Schedules()


@pytest.fixture
def world():
    return World()


@pytest.fixture
async def http(world, dev_settings, tmp_path):
    ports = tmp_path / "ports.yaml"
    users = "\n".join(
        f"    tok-{user}: {{tenant_id: {tenant}, user_id: {user}}}"
        for tenant, user in (("t1", "alice"), ("t1", "bob"), ("t2", "carol"))
    )
    users += "\n    tok-root: {tenant_id: t1, user_id: root, roles: [staff, source-admin]}"
    ports.write_text(DEV_PORTS.replace("  tokens:\n", f"  tokens:\n{users}\n"))
    app, res = await job_api.build_app(
        dev_settings(host_ports_path=ports, source_admin_roles="kb-owner, source-admin"), temporal=world.temporal,
        sources=(world.service, job_api.opening_check(world.harness)),
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        yield client
    await res.aclose()


def auth(user="alice"):
    return {"authorization": f"Bearer tok-{user}"}


async def register(http, user="alice", **body):
    return await http.post("/v1/sources", json={**BODY, **body}, headers=auth(user))


async def test_register_stores_the_caller_and_creates_an_hourly_schedule(http, world, caplog):
    caplog.set_level(logging.DEBUG)
    r = await register(http)
    assert r.status_code == 201, r.text
    source = await world.store.get_source("t1", r.json()["source_id"])
    assert source.registered_by == "alice" and source.ref.access_mode == "mirror"
    assert r.json()["status"] == "active"
    sid = schedule_id("t1", source.source_id)
    schedule = world.temporal.schedules[sid]
    assert schedule.spec.intervals[0].every.total_seconds() == 3600
    assert set(world.harness.tokens) == {"tok-alice"}
    for text in (r.text, caplog.text, str(schedule.action.args), source.model_dump_json()):
        assert "tok-alice" not in text
    assert world.temporal.start_calls == []  # nothing is ingested or synced by the API


async def test_get_sync_freeze_are_for_the_registrar_only(http, world):
    source_id = (await register(http)).json()["source_id"]
    for user in ("bob", "carol"):
        for method, path in (("get", ""), ("post", "/sync"), ("post", "/freeze")):
            other = await getattr(http, method)(f"/v1/sources/{source_id}{path}", headers=auth(user))
            missing = await getattr(http, method)(f"/v1/sources/source_nope{path}", headers=auth(user))
            assert (other.status_code, other.json()) == (404, missing.json()) == (missing.status_code, other.json())
    assert world.temporal.triggered == [] and len(world.temporal.schedules) == 1
    mine = await http.get(f"/v1/sources/{source_id}", headers=auth())
    assert mine.status_code == 200 and mine.json()["uri"] == URL and mine.json()["frozen_at"] is None


async def test_another_tenant_cannot_use_this_tenants_connection(http, world):
    r = await register(http, "carol")
    assert r.status_code == 422 and await world.store.list_sources("t2") == []
    assert world.temporal.schedules == {}


@pytest.mark.parametrize("headers", [{}, {"authorization": "Bearer nope"}, {"authorization": "tok-alice"}])
async def test_auth_is_required(http, headers):
    assert (await http.post("/v1/sources", json=BODY, headers=headers)).status_code == 401
    for method, path in (("get", ""), ("post", "/sync"), ("post", "/freeze")):
        assert (await getattr(http, method)(f"/v1/sources/x{path}", headers=headers)).status_code == 401


@pytest.mark.parametrize("extra", [
    {"tenant_id": "t2"}, {"user_id": "bob"}, {"schedule_assigned": True}, {"roles": ["source-admin"]}, {"registered_by": "bob"}, {"frozen": True},
    {"assigned_principals": ["u:alice"]}, {"collection_id": "col-1"},
    {"options": {"include_globs": ["a" * 201]}},
    {"options": {"allow_anyone_links": True}}, {"options": {"known_item_keys": []}},
    {"options": {"max_items": 100000}},
])
async def test_body_cannot_set_identity_or_unlisted_options(http, world, extra):
    assert (await register(http, **extra)).status_code == 422
    assert await world.store.list_sources("t1") == []


@pytest.mark.parametrize("change,reason", [
    ({"access_mode": "assigned"}, "scheduled sync"),
    ({"access_mode": "verify_at_query"}, "not checked at query time"),
    ({"kind": "connector"}, "scheduled sync"),
    ({"kind": "upload"}, "cannot check"),
    ({"kind": "storage"}, "no adapter"),
    ({"uri": "https://evil.example/x"}, "not supported"),
    ({"connection_id": "c-goog"}, "does not belong"),
])
async def test_refused_registrations_say_why(http, world, change, reason):
    r = await register(http, **change)
    assert r.status_code == 422 and reason in r.json()["detail"], r.text
    assert await world.store.list_sources("t1") == [] and world.temporal.schedules == {}


@pytest.mark.parametrize("error,code", [
    (ConnectorDenied("SECRET"), 403),
    (UpstreamError(403, "SECRET"), 403),
    (UpstreamError(404, "SECRET"), 403),
    (UpstreamError(503, "SECRET"), 502),
    (ConnectorError("SECRET"), 502),
    (RateLimitExceeded("SECRET"), 429),
])
async def test_a_link_the_caller_cannot_open_stores_nothing(http, world, error, code):
    world.harness.fail_ops["resolve_link"] = error
    r = await register(http)
    assert r.status_code == code and "SECRET" not in r.text
    assert await world.store.list_sources("t1") == [] and world.temporal.schedules == {}


async def test_an_unwritable_audit_intent_is_a_503_with_retry_after(http, world):
    world.harness.fail_ops["resolve_link"] = AuditUnavailable("SECRET")
    r = await register(http)
    assert r.status_code == 503 and r.headers["Retry-After"] == "5" and "SECRET" not in r.text
    assert await world.store.list_sources("t1") == []


async def test_authorization_required_returns_the_url(http, world):
    world.harness.fail_ops["resolve_link"] = AuthorizationRequired("https://auth.invalid/start")
    r = await register(http)
    assert r.status_code == 403
    assert r.json()["detail"] == {"error": "authorization_required", "authorize_url": "https://auth.invalid/start"}
    assert await world.store.list_sources("t1") == []


async def test_repeating_a_registration_returns_the_same_source(http, world):
    first, again = await register(http), await register(http)
    assert first.json()["source_id"] == again.json()["source_id"]
    assert len(await world.store.list_sources("t1")) == len(world.temporal.schedules) == 1
    assert (await register(http, "bob")).json()["source_id"] != first.json()["source_id"]


@pytest.mark.parametrize("error,detail", [
    (ConnectorDenied("SECRET"), "the link cannot be opened"),
    (AuthorizationRequired("https://auth.invalid/start"),
     {"error": "authorization_required", "authorize_url": "https://auth.invalid/start"}),
])
async def test_repeating_a_registration_rechecks_that_the_caller_can_open_it(http, world, error, detail):
    await register(http)
    world.temporal.schedules.clear()  # anything scheduled or unpaused would show up here
    world.harness.tokens.clear()
    world.harness.fail_ops["resolve_link"] = error
    r = await register(http)
    assert r.status_code == 403 and r.json()["detail"] == detail
    assert world.temporal.schedules == {} and world.harness.tokens == ["tok-alice"]


async def test_repeating_a_registration_without_the_connection_role_schedules_nothing(http, world):
    await register(http)
    world.temporal.schedules.clear()
    world.harness.conns = []  # the harness lists only connections the caller's roles allow
    r = await register(http)
    assert r.status_code == 422 and r.json()["detail"] == "unknown connection"
    assert world.temporal.schedules == {}


@pytest.mark.parametrize("error", [
    RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b""), RuntimeError("cannot connect"),
])
@pytest.mark.parametrize("action", ["sync", "freeze"])
async def test_sync_and_freeze_say_when_temporal_is_unavailable(http, world, action, error):
    source_id = (await register(http)).json()["source_id"]
    world.temporal.unreachable = error
    r = await http.post(f"/v1/sources/{source_id}/{action}", headers=auth())
    assert r.status_code == 503, r.text
    world.temporal.unreachable = None
    assert (await http.post(f"/v1/sources/{source_id}/{action}", headers=auth())).status_code < 300


async def test_retry_after_a_schedule_failure_schedules_the_stored_source(http, world):
    world.temporal.down = True
    failed = await register(http)
    assert failed.status_code == 503 and world.temporal.schedules == {}
    world.temporal.down = False
    ok = await register(http)
    [source] = await world.store.list_sources("t1")
    assert ok.status_code == 201 and ok.json()["source_id"] == source.source_id
    assert list(world.temporal.schedules) == [schedule_id("t1", source.source_id)]


async def test_sync_triggers_the_schedule_and_freeze_removes_it(http, world):
    source_id = (await register(http)).json()["source_id"]
    url = f"/v1/sources/{source_id}"
    assert (await http.post(f"{url}/sync", headers=auth())).status_code == 202
    assert world.temporal.triggered == [schedule_id("t1", source_id)]
    for _ in range(2):  # repeating a freeze is harmless
        frozen = await http.post(f"{url}/freeze", headers=auth())
        assert frozen.status_code == 200 and frozen.json()["status"] == "frozen"
    assert world.temporal.schedules == {}
    assert (await http.post(f"{url}/sync", headers=auth())).status_code == 409
    assert (await http.get(url, headers=auth())).json()["frozen_at"] is not None
    assert (await register(http)).json()["source_id"] != source_id  # freeze is permanent


async def test_sync_without_a_schedule_is_a_conflict(http, world):
    source_id = (await register(http)).json()["source_id"]
    world.temporal.schedules.clear()
    assert (await http.post(f"/v1/sources/{source_id}/sync", headers=auth())).status_code == 409


async def test_dev_mode_composes_the_routes_from_the_shipped_manifests(dev_settings, tmp_path, monkeypatch):
    from cryptography.fernet import Fernet

    monkeypatch.setenv("AIPLANE_SECRET_KEY", Fernet.generate_key().decode())
    app, res = await job_api.build_app(
        dev_settings(
            connector_manifest_dir=ROOT / "config" / "connectors", secret_store="file",
            secret_file_path=tmp_path / "secrets.bin",
        ),
        temporal=Schedules(),
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        bearer = {"authorization": "Bearer dev-token"}
        r = await client.post("/v1/sources", json=BODY, headers=bearer)
        assert r.status_code == 422 and r.json()["detail"] == "unknown connection"
        assert (await client.get("/v1/sources/x", headers=bearer)).status_code == 404
    await res.aclose()


ASSIGNED = {"access_mode": "assigned", "assigned_principals": ["entra:group:g1"]}
CONNECTOR = {"kind": "connector", "uri": "connector://c-m365/download?drive_id=d1&item_id=paper",
             "connection_id": None}


@pytest.mark.parametrize("extra", [{}, CONNECTOR])
async def test_a_source_administrator_can_schedule_assigned_access(http, world, extra):
    world.harness.add("m365", "paper", "paper.md", b"# Paper")
    r = await register(http, "root", **ASSIGNED, **extra)
    assert r.status_code == 201, r.text
    source = await world.store.get_source("t1", r.json()["source_id"])
    assert source.schedule_assigned and source.ref.assigned_principals == ["entra:group:g1"]
    assert list(world.temporal.schedules) == [schedule_id("t1", source.source_id)]
    again = await register(http, "root", **ASSIGNED, **extra)  # the repeat rechecks with the right adapter
    assert again.status_code == 201 and again.json()["source_id"] == source.source_id


@pytest.mark.parametrize("extra", [{}, CONNECTOR])
async def test_assigned_access_is_refused_without_a_source_administrator_role(http, world, extra):
    r = await register(http, **ASSIGNED, **extra)
    assert r.status_code == 422 and "source administrator" in r.json()["detail"]
    assert await world.store.list_sources("t1") == [] and world.temporal.schedules == {}


async def test_assigned_access_needs_principals_and_mirror_sources_are_not_marked(http, world):
    assert (await register(http, "root", access_mode="assigned")).status_code == 422
    r = await register(http, "root")
    assert not (await world.store.get_source("t1", r.json()["source_id"])).schedule_assigned


async def test_without_the_setting_nobody_may_schedule_assigned_access(world, dev_settings, tmp_path):
    ports = tmp_path / "ports.yaml"
    ports.write_text(DEV_PORTS.replace("session_id: s1}", "session_id: s1, roles: [source-admin]}"))
    app, res = await job_api.build_app(
        dev_settings(host_ports_path=ports), temporal=world.temporal,
        sources=(world.service, job_api.opening_check(world.harness)),
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        r = await client.post("/v1/sources", json={**BODY, **ASSIGNED}, headers={"authorization": "Bearer dev-token"})
        assert r.status_code == 422 and "source administrator" in r.json()["detail"]
    await res.aclose()


async def test_without_connectors_there_are_no_source_routes(dev_settings):
    app, res = await job_api.build_app(dev_settings(), temporal=Schedules())
    assert not any(getattr(r, "path", "").startswith("/v1/sources") for r in app.routes)
    await res.aclose()


async def test_a_registration_does_not_reuse_a_source_that_is_being_removed(http, world):
    first = (await register(http)).json()["source_id"]
    await world.store.mark_removing("t1", first)
    again = await register(http)
    assert again.status_code == 201 and again.json()["source_id"] != first
