"""Trace context crosses NATS and the host/gateway HTTP calls; logs carry the ids; metrics carry no ids."""
import json
import logging

import httpx
import pytest
from fastapi import HTTPException
from opentelemetry import context, propagate
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider

from aiplane.core import correlation, telemetry
from aiplane.core.adapters.http import HttpPrincipalResolver
from aiplane.core.auth import verified_identity
from aiplane.core.bus import NatsBus
from aiplane.core.llm import GatewayLLMClient
from aiplane.core.models import Identity, Message

TRACE = "0af7651916cd43dd8448eb211c80319c"
INBOUND = {"traceparent": f"00-{TRACE}-b7ad6b7169203331-01"}


@pytest.fixture
def inbound():
    tok = context.attach(propagate.extract(INBOUND))
    yield
    context.detach(tok)


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


def points(reader, name):
    data = reader.get_metrics_data()
    return [p for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points]


async def test_nats_publish_carries_traceparent_and_publish_time(inbound):
    sent = []

    class Client:
        async def publish(self, subject, data, headers=None):
            sent.append(headers)

    await NatsBus(Client()).publish("s", {"event_id": "e"})
    assert sent[0]["traceparent"].split("-")[1] == TRACE
    assert float(sent[0]["aiplane-published-at"]) > 0 and sent[0]["Nats-Msg-Id"] == "e"


async def test_nats_subscribe_runs_the_handler_in_the_senders_trace(reader):
    from opentelemetry import trace

    cbs = []

    class Client:
        async def subscribe(self, subject, queue="", cb=None):
            cbs.append(cb)

    seen = []

    async def handler(subject, payload):
        seen.append(format(trace.get_current_span().get_span_context().trace_id, "032x"))

    await NatsBus(Client()).subscribe("ai.", handler)
    msg = types_ns(subject="ai.t.job.j.completed", data=b"{}", headers=INBOUND | {"aiplane-published-at": "1.0"})
    await cbs[0](msg)
    assert seen == [TRACE]
    assert points(reader, "aiplane.bus.delivery_lag")[0].count == 1
    assert not trace.get_current_span().get_span_context().is_valid  # detached afterwards


def types_ns(**kw):
    import types

    return types.SimpleNamespace(**kw)


async def test_gateway_and_host_adapter_requests_carry_traceparent(inbound):
    seen = []

    def handler(request):
        seen.append(request.headers.get("traceparent"))
        return httpx.Response(200, json={"model": "m", "choices": [{"message": {"content": "x"}}], "usage": {}, "principals": []})

    t = httpx.MockTransport(handler)
    await GatewayLLMClient("http://gw", transport=t).chat([Message(role="user", content="hi")], "m")
    await HttpPrincipalResolver("http://host", transport=t).principals("t", "u")
    assert [s.split("-")[1] for s in seen] == [TRACE, TRACE]


async def test_inbound_span_from_the_sdk_reaches_nats():
    provider = TracerProvider()
    sent = []

    class Client:
        async def publish(self, subject, data, headers=None):
            sent.append(headers["traceparent"])

    with provider.get_tracer("t").start_as_current_span("req") as span:
        await NatsBus(Client()).publish("s", {})
        assert sent[0].split("-")[1] == format(span.get_span_context().trace_id, "032x")


async def test_auth_rejection_counts_without_ids(reader):
    class Rejects:
        async def verify(self, token):
            raise PermissionError

    with pytest.raises(HTTPException) as e:
        await verified_identity(Rejects(), "tok-secret")
    assert e.value.status_code == 401
    pts = points(reader, "aiplane.auth.rejected")
    assert pts[0].value == 1 and not pts[0].attributes


async def test_verified_identity_sets_the_log_tenant():
    class Ok:
        async def verify(self, token):
            return Identity(tenant_id="t9", user_id="u")

    await verified_identity(Ok(), "tok")
    assert correlation.tenant.get() == "t9"
    correlation.tenant.set(None)


def make_logger(redact=None):
    import io

    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(correlation.JsonFormatter(service="svc", redact=redact or str))
    handler.addFilter(correlation.CorrelationFilter())
    if redact:
        handler.addFilter(correlation.RedactFilter(redact))
    log = logging.getLogger("t.json")
    log.handlers[:] = [handler]
    log.propagate = False
    log.setLevel(logging.INFO)
    return log, stream


def test_json_log_line_carries_ids_and_redacts(inbound):
    log, stream = make_logger(lambda s: s.replace("hunter2", "[redacted]"))
    c = correlation.current.set("corr-7")
    t = correlation.tenant.set("t1")
    try:
        log.info("login with %s", "hunter2")
        try:
            raise ValueError("boom hunter2")
        except ValueError:
            log.exception("failed")
    finally:
        correlation.current.reset(c)
        correlation.tenant.reset(t)
    first, second = (json.loads(line) for line in stream.getvalue().splitlines())
    assert first["msg"] == "login with [redacted]"
    assert (first["service"], first["tenant_id"], first["correlation_id"], first["trace_id"], first["level"]) == ("svc", "t1", "corr-7", TRACE, "INFO")
    assert {"ts", "logger", "span_id"} <= first.keys()
    assert "ValueError" in second["exc"] and "hunter2" not in second["exc"]
