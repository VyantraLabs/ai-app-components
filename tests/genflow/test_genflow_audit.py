"""Audit events and metrics of the genflow component: job API, activities, interceptor."""
from __future__ import annotations

import dataclasses
import hashlib
from types import SimpleNamespace

import httpx
import pytest
from conftest import ROOT, SESSION, TENANT
from fake_temporal import FakeTemporalClient
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from aiplane.agents import StaticSessionContext
from aiplane.core import correlation, telemetry
from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Artifact, Identity, JobEvent
from aiplane.genflow.api import create_app
from aiplane.genflow.correlation import _Activity
from aiplane_packs.meetings import CONFIG_PATH

CONFIG = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
USERS = {"u1": Identity(tenant_id="t1", user_id="u1"), "u2": Identity(tenant_id="t1", user_id="u2")}
JID = "t1:insights:k"
PROMPT_TEXT = "SECRET-PROMPT-TEXT"


class Collect:
    def __init__(self):
        self.got = []

    async def record(self, event):
        self.got.append(event)


@pytest.fixture
def events():
    sink = Collect()
    emitter = telemetry.AuditEmitter([sink])
    telemetry.install(emitter, "genflow-test")
    yield sink.got, emitter
    telemetry.install(None)


async def drained(events, action=None):
    got, emitter = events
    await emitter._queue.join()
    return [e for e in got if action is None or e.action == action]


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


def points(reader, name):
    data = reader.get_metrics_data()
    if data is None:
        return []
    return [p for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points]


def attrs(point):
    return dict(point.attributes)


# ------------------------------------------------------------------ job API

@pytest.fixture
async def call():
    temporal = FakeTemporalClient()
    app = create_app(temporal, InMemoryTokenVerifier(USERS), CONFIG, StaticSessionContext(None, audience=["u1"]))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        async def go(user, method, path, **kw):
            return await http.request(method, path, headers={"authorization": f"Bearer {user}"}, **kw)

        go.temporal = temporal
        yield go


def job(session=SESSION):
    return {"type": "insights", "idempotency_key": "k", "session_id": session, "inputs": {"doc_ids": ["d1"], "persona_ids": ["p"], "items": []}}


async def test_submit_emits_one_event_with_ids_and_no_content(call, events):
    correlation.current.set("req-7")
    assert (await call("u1", "POST", "/v1/jobs", json=job())).status_code == 202
    (e,) = await drained(events)
    assert (e.action, e.outcome, e.tenant_id, e.user_id, e.correlation_id) == ("job.submitted", "success", "t1", "u1", "req-7")
    assert e.target == {"job_id": JID, "session_id": SESSION}
    assert e.attributes == {"artifact_type": "insights"}
    assert PROMPT_TEXT not in e.model_dump_json()


async def test_a_non_member_submit_is_denied_with_a_reason(call, events):
    assert (await call("u2", "POST", "/v1/jobs", json=job())).status_code == 403
    (e,) = await drained(events, "job.submitted")  # the core's access.denied is a separate event
    assert (e.action, e.outcome, e.reason, e.user_id) == ("job.submitted", "denied", "not_a_session_member", "u2")
    assert call.temporal.start_calls == []


async def test_a_conflicting_key_is_denied(call, events):
    await call("u1", "POST", "/v1/jobs", json=job())
    assert (await call("u1", "POST", "/v1/jobs", json=job(None))).status_code == 409
    got = await drained(events)
    assert [(e.outcome, e.reason) for e in got] == [("success", ""), ("denied", "idempotency_key_in_use")]


async def test_cancel_and_retry_emit_events(call, events):
    await call("u1", "POST", "/v1/jobs", json=job())
    call.temporal.set_failed_item(JID, "x")
    assert (await call("u1", "POST", f"/v1/jobs/{JID}/retry-item", json={"item_id": "x"})).status_code == 202
    assert (await call("u1", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 202
    cancelled, retried = (await drained(events, "job.cancelled"))[0], (await drained(events, "job.retried"))[0]
    for e in (cancelled, retried):
        assert (e.outcome, e.tenant_id, e.user_id, e.target) == ("success", "t1", "u1", {"job_id": JID, "session_id": SESSION})
        assert e.attributes == {"artifact_type": "insights"}


async def test_cancel_of_a_job_the_caller_cannot_see_is_denied(call, events):
    await call("u1", "POST", "/v1/jobs", json=job())
    call.temporal.set_failed_item(JID, "x")
    assert (await call("u2", "POST", f"/v1/jobs/{JID}/cancel")).status_code == 404
    assert (await call("u2", "POST", f"/v1/jobs/{JID}/retry-item", json={"item_id": "x"})).status_code == 404
    got = [e for e in await drained(events) if e.action != "access.denied"]
    assert [(e.action, e.outcome, e.reason) for e in got[1:]] == [
        ("job.cancelled", "denied", "job_not_visible"), ("job.retried", "denied", "job_not_visible")]
    assert all(e.user_id == "u2" for e in got[1:]) and call.temporal.workflows[JID]["signals"] == []


async def test_reading_a_job_emits_nothing(call, events):
    await call("u1", "POST", "/v1/jobs", json=job())
    await call("u1", "GET", f"/v1/jobs/{JID}")
    assert len(await drained(events)) == 1


# ------------------------------------------------------------------ activities

def eid(action, key=""):
    return hashlib.sha256("|".join(["test", "test", action, *([key] if key else [])]).encode()).hexdigest()


def art(**kw):
    base = {"artifact_id": "a1", "tenant_id": TENANT, "session_id": SESSION, "type": "insights",
            "content": {"items": [{"body": PROMPT_TEXT}]}, "input_hash": "h", "prompt_version": "1", "model": "m"}
    return Artifact(**(base | kw))


async def test_store_artifact_emits_stored_with_a_deterministic_id(acts, events):
    await ActivityEnvironment().run(acts.store_artifact, art(), ["u1"], "u1")
    await ActivityEnvironment().run(acts.store_artifact, art(), ["u1"], "u1")  # a retry
    got = await drained(events, "artifact.stored")
    assert [e.event_id for e in got] == [eid("artifact.stored")] * 2
    e = got[0]
    assert (e.outcome, e.tenant_id, e.user_id, e.target) == ("success", TENANT, "u1", {"artifact_id": "a1", "session_id": SESSION})
    assert e.attributes == {"artifact_type": "insights"} and PROMPT_TEXT not in e.model_dump_json()


@pytest.mark.parametrize(("audience", "requester", "reason"), [
    (None, "u1", "no_audience"),
    (["u1"], "u9", "requester_not_in_audience"),
])
async def test_store_artifact_refusals_are_audited(acts, events, audience, requester, reason):
    with pytest.raises(ApplicationError):
        await ActivityEnvironment().run(acts.store_artifact, art(), audience, requester)
    (e,) = await drained(events)
    assert (e.action, e.outcome, e.reason) == ("artifact.refused", "denied", reason)


async def test_store_artifact_refused_when_the_audience_changed(acts, stack, events):
    with pytest.raises(ApplicationError):
        await ActivityEnvironment().run(acts.store_artifact, art(), ["u9"], "u1")
    (e,) = await drained(events)
    assert e.reason == "audience_changed" and e.event_id == eid("artifact.refused")


@pytest.mark.parametrize(("kind", "state", "action", "outcome"), [
    ("completed", "completed", "job.completed", "success"),
    ("failed", "failed", "job.failed", "error"),
])
async def test_terminal_events_are_audited_and_counted_by_the_activity(acts, events, reader, kind, state, action, outcome):
    ev = JobEvent(tenant_id=TENANT, job_id=JID.replace("t1", TENANT), kind=kind, detail={"state": state, "reason": "no_audience"})
    await ActivityEnvironment().run(acts.publish_progress, ev)
    (e,) = await drained(events)
    assert (e.action, e.outcome, e.target, e.event_id) == (action, outcome, {"job_id": ev.job_id}, eid(action))
    assert e.attributes["artifact_type"] == "insights" and e.attributes["state"] == state
    (p,) = points(reader, "aiplane.job.finished")
    assert attrs(p) == {"artifact_type": "insights", "outcome": state}


async def test_progress_events_are_not_audited(acts, events):
    await ActivityEnvironment().run(acts.publish_progress, JobEvent(tenant_id=TENANT, job_id=JID, kind="progress"))
    assert await drained(events) == []


# ------------------------------------------------------------------ parse

class RaisingIngestor:
    def __init__(self, exc):
        self.exc = exc

    async def parse_and_outline(self, blob):
        raise self.exc


class ParseLimitExceeded(ValueError):
    reason = "parse_limit_exceeded"


class ParseSandboxUnavailable(Exception):
    pass


@pytest.mark.parametrize(("exc", "reason"), [
    (ParseLimitExceeded("page count 99999 in secret-file.pdf"), "parse_limit_exceeded"),
    (ParseSandboxUnavailable("no landlock"), "sandbox_unavailable"),
])
async def test_a_rejected_parse_is_audited_and_counted(acts, stack, events, reader, exc, reason):
    stack.deps.ingestor = RaisingIngestor(exc)
    with pytest.raises(type(exc)):
        await ActivityEnvironment().run(acts.fetch_and_parse, TENANT, "docA")
    (e,) = await drained(events)
    assert (e.action, e.outcome, e.reason, e.target) == ("parse.rejected", "denied", reason, {"document_id": "docA"})
    assert "secret-file" not in e.model_dump_json()
    assert attrs(points(reader, "aiplane.parse.rejected")[0]) == {"reason": reason}
    assert attrs(points(reader, "aiplane.parse.duration")[0]) == {"outcome": "rejected"}


async def test_a_good_parse_records_a_duration_and_no_event(acts, events, reader):
    await ActivityEnvironment().run(acts.fetch_and_parse, TENANT, "docA")
    assert attrs(points(reader, "aiplane.parse.duration")[0]) == {"outcome": "success"}
    assert points(reader, "aiplane.parse.rejected") == [] and await drained(events) == []


# ------------------------------------------------------------------ interceptor

class Next:
    def __init__(self, fail=None):
        self.fail, self.seen = fail, None

    async def execute_activity(self, input):
        self.seen = correlation.tenant.get()
        if self.fail:
            raise self.fail
        return "ok"


def fake_input(*args):
    return SimpleNamespace(args=list(args), headers={})


async def intercept(args, fail=None):
    nxt = Next(fail)
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, activity_type="store_artifact", task_queue="genflow-q")
    async def inside():
        return await _Activity(nxt).execute_activity(fake_input(*args))

    try:
        await env.run(inside)
    except Exception as exc:
        if exc is not fail:
            raise
    return nxt


@pytest.mark.parametrize("first", [TENANT, art(), {"tenant_id": TENANT}])
async def test_the_interceptor_sets_the_tenant_from_the_input_and_resets_it(first):
    nxt = await intercept([first])
    assert nxt.seen == TENANT and correlation.tenant.get() is None


async def test_the_interceptor_measures_activities_by_outcome(reader):
    await intercept([TENANT])
    await intercept([TENANT], fail=RuntimeError("boom secret"))
    got = sorted((attrs(p)["outcome"], attrs(p)["activity"], attrs(p)["queue"]) for p in points(reader, "aiplane.activity.duration"))
    assert got == [("error", "store_artifact", "genflow-q"), ("success", "store_artifact", "genflow-q")]
