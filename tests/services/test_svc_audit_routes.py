"""Audit events of the job API's own routes: one per request, ids and codes only, nothing the caller typed."""
from __future__ import annotations

import httpx
import pytest
from fastapi import FastAPI

from aiplane.connectors.contracts import AuthorizationRequired, ConnectorDenied
from aiplane.connectors.errors import UpstreamError
from aiplane.core import telemetry
from aiplane.services import job_api
from aiplane.speech.store import InMemorySegmentStore

from .test_svc_sources_api import URL, World, auth, http, register, world  # noqa: F401 - fixtures
from .test_svc_transcript_api import POLICY, Audience, Verifier, seg


class Collect:
    def __init__(self):
        self.events = []

    async def record(self, event):
        self.events.append(event)


class Recorder:
    def __init__(self):
        self.sink = Collect()
        self.emitter = telemetry.AuditEmitter([self.sink])
        telemetry.install(self.emitter, service="job-api")

    async def events(self):
        await self.emitter.aclose()
        return self.sink.events


@pytest.fixture
def recorder(http):  # noqa: F811 - installed after the app, whose build installs its own emitter
    recorder = Recorder()
    yield recorder
    telemetry.install(None)


def no_user_text(events, *needles):
    text = " ".join(e.model_dump_json() for e in events)
    assert not [n for n in needles if n in text]


async def test_register_success_is_left_to_the_source_service(http, world, recorder):  # noqa: F811
    r = await http.post("/v1/sources", json={"uri": URL, "connection_id": "c-m365"}, headers=auth())
    assert r.status_code == 201
    (event,) = await recorder.events()  # SourceService's own event; the route adds none
    assert (event.action, event.outcome, event.user_id, event.attributes) == ("source.registered", "success", "alice", {"kind": "link"})
    assert list(event.target) == ["source_id"]


async def test_a_refused_registration_is_denied_with_its_status(http, world, recorder):  # noqa: F811
    r = await http.post("/v1/sources", json={"uri": URL, "connection_id": "c-m365"}, headers={**auth("carol"), "X-Correlation-Id": "req-7"})
    assert r.status_code == 422
    (event,) = await recorder.events()
    assert (event.action, event.outcome, event.reason, event.tenant_id, event.correlation_id) == (
        "source.registered", "denied", "http_422", "t2", "req-7")
    assert event.attributes == {"kind": "link", "access_mode": "mirror"} and event.target == {}
    no_user_text([event], "sharepoint", "Report", "tok-carol")


@pytest.mark.parametrize("error", [ConnectorDenied("SECRET"), UpstreamError(403, "SECRET"), AuthorizationRequired("https://auth.invalid/x")])
async def test_a_connector_403_inside_registration_is_audited_once(http, world, recorder, error):  # noqa: F811
    world.harness.fail_ops["resolve_link"] = error
    assert (await register(http)).status_code == 403
    events = [e for e in await recorder.events() if e.action == "source.registered"]
    assert [(e.outcome, e.reason) for e in events] == [("denied", "http_403")]  # the service audits success only
    no_user_text(events, "SECRET", "auth.invalid")


async def test_sync_is_audited_here_freeze_denied_here_success_in_the_service(http, world, recorder):  # noqa: F811
    source_id = (await register(http)).json()["source_id"]
    assert (await http.post(f"/v1/sources/{source_id}/sync", headers=auth("bob"))).status_code == 404
    assert (await http.post(f"/v1/sources/{source_id}/freeze", headers=auth("bob"))).status_code == 404
    assert (await http.post(f"/v1/sources/{source_id}/sync", headers=auth())).status_code == 202
    assert (await http.post(f"/v1/sources/{source_id}/freeze", headers=auth())).status_code == 200
    events = [e for e in await recorder.events() if e.action != "source.registered"]  # the registration's own event is not under test
    assert [(e.action, e.outcome, e.user_id, e.target) for e in events] == [
        ("source.sync_requested", "denied", "bob", {"source_id": source_id}),
        ("source.frozen", "denied", "bob", {"source_id": source_id}),
        ("source.sync_requested", "success", "alice", {"source_id": source_id}),
        ("source.frozen", "success", "alice", {"source_id": source_id}),  # SourceService's own event; the route added none
    ]
    assert events[0].reason == "http_404"


async def test_a_failed_schedule_is_an_error_event(http, world, recorder):  # noqa: F811
    source_id = (await register(http)).json()["source_id"]
    world.temporal.unreachable = RuntimeError("down")
    assert (await http.post(f"/v1/sources/{source_id}/sync", headers=auth())).status_code == 503
    last = (await recorder.events())[-1]
    assert (last.action, last.outcome, last.reason) == ("source.sync_requested", "error", "http_503")


async def test_a_rejected_token_emits_nothing(http, world, recorder):  # noqa: F811
    assert (await http.post("/v1/sources", json={"uri": URL}, headers={"authorization": "Bearer nope"})).status_code == 401
    assert await recorder.events() == []


@pytest.fixture
async def transcripts():
    store, audience = InMemorySegmentStore(), Audience()
    await store.upsert(seg("keep", 0))
    app = FastAPI()
    app.include_router(job_api.transcript_router(store, Verifier(), audience, POLICY))
    recorder = Recorder()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        yield client, recorder, audience
    telemetry.install(None)


async def test_a_transcript_read_counts_segments_not_text(transcripts):
    client, recorder, _ = transcripts
    assert (await client.get("/v1/sessions/s1/transcript", headers={"authorization": "Bearer tok-alice"})).status_code == 200
    (event,) = await recorder.events()
    assert (event.action, event.outcome, event.target, event.attributes) == (
        "transcript.read", "success", {"session_id": "s1"}, {"segments": 1})
    no_user_text([event], "keep")


@pytest.mark.parametrize("token,reason", [("bob", "not_a_session_member"), ("guest", "no_transcript_channel")])
async def test_a_refused_transcript_read_is_denied_with_a_code(transcripts, token, reason):
    client, recorder, _ = transcripts
    assert (await client.get("/v1/sessions/s1/transcript", headers={"authorization": f"Bearer tok-{token}"})).status_code == 403
    (event,) = [e for e in await recorder.events() if e.action == "transcript.read"]  # core adds its own access.denied
    assert (event.outcome, event.reason) == ("denied", reason)
