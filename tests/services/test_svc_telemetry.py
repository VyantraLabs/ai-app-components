"""Services wiring of telemetry: logs, SDK activation, request middleware, audit emitter, bridge correlation."""
from __future__ import annotations

import json
import logging
import sys

import httpx
import pytest
from fastapi import FastAPI
from genflow.fake_temporal import FakeTemporalClient
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pydantic import SecretStr

from aiplane.connectors.contracts import AuditRecord
from aiplane.connectors.harness import InMemoryAuditSink
from aiplane.core import correlation, telemetry
from aiplane.core.bus import NatsBus
from aiplane.core.events import job_subject
from aiplane.core.models import JobEvent
from aiplane.services import bridge, chat_api, compose, job_api, retrieval_api, worker
from aiplane.services import correlation as middleware
from aiplane.services import telemetry as sdk
from aiplane.services.compose import Resources
from aiplane.services.health import liveness
from aiplane.services.serve import configure_logging
from aiplane.services.settings import Settings, SettingsError, load_settings

TRACE = "0af7651916cd43dd8448eb211c80319c"
PARENT = "b7ad6b7169203331"


@pytest.fixture(autouse=True)
def reset_emitter():
    yield
    telemetry.install(None)


def fresh_root_logger(monkeypatch):
    """Called inside the test: pytest adds its own handlers after fixtures run, which would make basicConfig a no-op."""
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", [])
    monkeypatch.setattr(root, "level", root.level)


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


@pytest.fixture
def spans(monkeypatch):
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(middleware, "_tracer", lambda: provider.get_tracer("aiplane"))
    return exporter


def points(reader, name):
    data = reader.get_metrics_data()
    return [p for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points]


class Collect:
    def __init__(self):
        self.events = []

    async def record(self, event):
        self.events.append(event)


# ---------------------------------------------------------------- logs

def test_production_logs_json_with_the_service_and_without_the_header_secret(monkeypatch, capsys):
    fresh_root_logger(monkeypatch)
    settings = Settings(mode="production", otlp_headers=SecretStr("Authorization=Bearer s3cr3t,x-key=k3y"))
    configure_logging(settings, service="chat-api")
    token = correlation.current.set("req-1")
    try:
        logging.getLogger("aiplane.test").warning("auth failed with %s and k3y", "s3cr3t")
    finally:
        correlation.current.reset(token)
    raw = capsys.readouterr().err
    line = json.loads(raw)
    assert (line["service"], line["correlation_id"], line["level"]) == ("chat-api", "req-1", "WARNING")
    assert "s3cr3t" not in raw and "k3y" not in raw and "[redacted]" in line["msg"]


def test_dev_logs_text_unless_the_format_is_set(monkeypatch, capsys):
    fresh_root_logger(monkeypatch)
    configure_logging(Settings(mode="dev"))
    logging.getLogger("aiplane.test").warning("hello")
    assert capsys.readouterr().err.lstrip()[0] != "{"


def test_log_format_is_read_from_the_environment():
    assert load_settings({"AIPLANE_LOG_FORMAT": "text"}).log_format == "text"
    with pytest.raises(SettingsError, match="AIPLANE_LOG_FORMAT must be json or text"):
        load_settings({"AIPLANE_LOG_FORMAT": "xml"})


# ---------------------------------------------------------------- SDK activation

def captured_providers(monkeypatch):
    from opentelemetry import metrics, trace

    got = {}
    monkeypatch.setattr(trace, "set_tracer_provider", lambda p: got.setdefault("tracer", p))
    monkeypatch.setattr(metrics, "set_meter_provider", lambda p: got.setdefault("meter", p))
    return got


def test_nothing_is_configured_without_an_endpoint(monkeypatch):
    got = captured_providers(monkeypatch)
    assert sdk.configure_telemetry("job-api", Settings(mode="production")) is None and got == {}


def test_an_endpoint_sets_up_both_providers_with_the_service_name(monkeypatch):
    monkeypatch.delenv("OTEL_SERVICE_NAME", raising=False)
    got = captured_providers(monkeypatch)
    shutdown = sdk.configure_telemetry("job-api", Settings(mode="dev", otlp_endpoint="http://127.0.0.1:1"))
    assert callable(shutdown)
    assert got["tracer"].resource.attributes["service.name"] == "job-api"
    assert got["meter"]._sdk_config.resource.attributes["service.name"] == "job-api"


@pytest.mark.parametrize("mode", ["production", "dev"])
def test_a_missing_sdk_stops_production_only(monkeypatch, mode):
    monkeypatch.setitem(sys.modules, "opentelemetry.sdk.trace", None)
    settings = Settings(mode=mode, otlp_endpoint="http://127.0.0.1:1")
    if mode == "production":
        with pytest.raises(SettingsError, match="otel"):
            sdk.configure_telemetry("job-api", settings)
    else:
        assert sdk.configure_telemetry("job-api", settings) is None


def test_temporal_runtime_metrics_go_to_the_same_endpoint(monkeypatch):
    import temporalio.runtime as rt

    made = {}

    class FakeRuntime:
        def __init__(self, *, telemetry):
            made["config"] = telemetry

        @staticmethod
        def set_default(runtime, *, error_if_already_set=True):
            made["default"] = runtime

    monkeypatch.setattr(rt, "Runtime", FakeRuntime)
    captured_providers(monkeypatch)
    settings = Settings(mode="dev", otlp_endpoint="http://collector:4318", otlp_headers=SecretStr("a=b, c=d"))
    sdk.configure_telemetry("worker-bulk", settings)
    metrics_config = made["config"].metrics
    assert (metrics_config.url, metrics_config.http, dict(metrics_config.headers)) == ("http://collector:4318", True, {"a": "b", "c": "d"})
    assert isinstance(made["default"], FakeRuntime)


async def test_the_temporal_client_carries_the_tracing_interceptor(dev_settings, monkeypatch):
    from temporalio.client import Client
    from temporalio.contrib.opentelemetry import TracingInterceptor

    seen = {}

    async def connect(*args, **kwargs):
        seen.update(kwargs)
        return type("C", (), {"service_client": None})()

    monkeypatch.setattr(Client, "connect", connect)
    await compose.connect_temporal(Resources(dev_settings()))
    assert any(isinstance(i, TracingInterceptor) for i in seen["interceptors"])


# ---------------------------------------------------------------- request middleware

def make_app():
    app = FastAPI()
    seen = {}

    @app.get("/items/{item_id}")
    async def item(item_id: str) -> dict:
        seen["ids"] = correlation.trace_ids()
        return {}

    @app.get("/boom")
    async def boom() -> dict:
        raise RuntimeError("x")

    middleware.add_correlation(app, service="svc")
    return app, seen


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://svc")


async def test_a_request_is_a_server_span_in_the_callers_trace_and_a_duration_point(reader, spans):
    app, seen = make_app()
    async with client(app) as http:
        r = await http.get("/items/abc123", headers={"traceparent": f"00-{TRACE}-{PARENT}-01", "X-Correlation-Id": "c-1"})
    assert r.status_code == 200
    (span,) = spans.get_finished_spans()
    assert (format(span.context.trace_id, "032x"), format(span.parent.span_id, "016x")) == (TRACE, PARENT)
    assert span.name == "GET /items/{item_id}" and seen["ids"][0] == TRACE
    (point,) = points(reader, "http.server.request.duration")
    assert dict(point.attributes) == {
        "http.request.method": "GET", "http.route": "/items/{item_id}", "http.response.status_code": 200, "service": "svc",
    }
    assert point.count == 1 and correlation.current.get() is None


async def test_unmatched_paths_and_failures_keep_the_attribute_set_closed(reader, spans):
    app, _ = make_app()
    async with client(app) as http:
        assert (await http.get("/nope/secret-id")).status_code == 404
        assert (await http.get("/boom")).status_code == 500
        assert (await http.get("/items/x", headers={"X-Correlation-Id": "bad id"})).status_code == 422
    found = {(p.attributes["http.route"], p.attributes["http.response.status_code"]) for p in points(reader, "http.server.request.duration")}
    assert found == {("unmatched", 404), ("/boom", 500), ("unmatched", 422)}


# ---------------------------------------------------------------- health

def test_liveness_reports_the_version():
    from importlib.metadata import version

    assert liveness(Resources(Settings(mode="dev")))[1]["version"] == version("aiplane")


# ---------------------------------------------------------------- the audit emitter in each entrypoint

def audit_lines(caplog):
    return [json.loads(r.getMessage()) for r in caplog.records if r.name == "aiplane.audit"]


async def audited_service(res, caplog):
    caplog.clear()
    caplog.set_level(logging.INFO, logger="aiplane.audit")
    telemetry.audit("access.denied", tenant_id="t1", reason="x")
    await res.aclose()
    (line,) = audit_lines(caplog)
    return line["service"]


async def test_every_entrypoint_installs_the_emitter_under_its_own_name(dev_settings, caplog, monkeypatch):
    _, res = await chat_api.build_app(dev_settings())
    assert await audited_service(res, caplog) == "chat-api"
    _, res = await retrieval_api.build_app(dev_settings())
    assert await audited_service(res, caplog) == "retrieval-api"
    _, res = await job_api.build_app(dev_settings(), temporal=FakeTemporalClient())
    assert await audited_service(res, caplog) == "job-api"
    _, res = await bridge.build(dev_settings())
    assert await audited_service(res, caplog) == "bridge"
    monkeypatch.setattr(worker, "build_workers", lambda *a, **k: [])
    _, res = await worker.build(dev_settings(), "interactive", temporal=FakeTemporalClient())
    assert await audited_service(res, caplog) == "worker-interactive"
    assert telemetry._emitter is None  # closing uninstalls


PORT_MEMORY = {p: {"adapter": "memory"} for p in compose._HOST_PORTS}


async def test_production_with_an_empty_audit_list_does_not_start(dev_settings, monkeypatch):
    async def spec(res, secrets):
        return {**PORT_MEMORY, "audit": []}

    monkeypatch.setattr(compose, "load_host_port_spec", spec)
    with pytest.raises(SettingsError, match="audit"):
        await compose.build_host_ports(Resources(dev_settings(mode="production")), None)


async def test_the_bus_sink_publishes_to_the_tenants_audit_subject(dev_settings, monkeypatch):
    async def spec(res, secrets):
        return {**PORT_MEMORY, "audit": [{"adapter": "bus"}]}

    monkeypatch.setattr(compose, "load_host_port_spec", spec)
    res = Resources(dev_settings(), service="chat-api")
    await compose.build_host_ports(res, None)
    telemetry.audit("access.denied", tenant_id="t1", reason="x")
    await res.aclose()
    (subject, payload), = res.bus.published
    assert subject == "ai.t1.audit.access" and payload["service"] == "chat-api"


async def test_the_bus_sink_with_events_off_is_refused(dev_settings, monkeypatch):
    async def spec(res, secrets):
        return {**PORT_MEMORY, "audit": [{"adapter": "bus"}]}

    monkeypatch.setattr(compose, "load_host_port_spec", spec)
    with pytest.raises(SettingsError, match="AIPLANE_EVENTS"):
        await compose.build_host_ports(Resources(dev_settings(events="off")), None)


# ---------------------------------------------------------------- connector calls

@pytest.mark.parametrize("outcome,detail,expected", [
    ("ok", "", ("success", "")),
    ("denied", "rate_limited", ("denied", "rate_limited")),
    ("error", "upstream_500", ("error", "upstream_500")),
    ("timeout", "timeout", ("error", "timeout")),
    ("circuit_open", "circuit_open", ("error", "circuit_open")),
])
async def test_a_connector_audit_record_becomes_one_call_event_and_still_reaches_the_ledger(outcome, detail, expected):
    sink = Collect()
    emitter = telemetry.AuditEmitter([sink])
    telemetry.install(emitter, service="chat-api")
    inner = InMemoryAuditSink()
    record = AuditRecord(
        ts=1.0, tenant_id="t1", user_id="u1", connection_id="c-1", connector="m365", operation="search", kind="search",
        args_hash="abc123", outcome=outcome, detail=detail, result_bytes=7, duration_ms=12, correlation_id="req-1",
    )
    token = correlation.current.set("req-1")
    try:
        await compose.AuditToEvents(inner).record(record)
    finally:
        correlation.current.reset(token)
    await emitter.aclose()
    (event,) = sink.events
    assert (event.action, event.outcome, event.reason) == ("connector.call", *expected)
    assert (event.tenant_id, event.user_id, event.target, event.duration_ms, event.correlation_id) == (
        "t1", "u1", {"connection_id": "c-1"}, 12, "req-1")
    assert event.attributes["args_hash"] == "abc123" and event.attributes["connector"] == "m365"
    assert inner.records == [record]


# ---------------------------------------------------------------- bridge

class FakeNats:
    is_closed = False

    def __init__(self):
        self.subscribed = []

    async def subscribe(self, subject, queue="", cb=None):
        self.subscribed.append((subject, queue))


async def test_the_bridge_listens_to_job_subjects_only(dev_settings, monkeypatch):
    nc = FakeNats()

    async def connect(res):
        return NatsBus(nc)

    monkeypatch.setattr(compose, "connect_bus", connect)
    _, res = await bridge.build(dev_settings(events_durability="core"))
    await res.aclose()
    assert nc.subscribed == [("ai.*.job.>", bridge.QUEUE_GROUP)]


async def test_each_message_runs_under_its_own_correlation_and_tenant(dev_settings, monkeypatch):
    from aiplane.realtime import BusToRealtimeBridge

    seen = []

    async def spy(self, subject, payload, *, strict=False):
        seen.append((correlation.current.get(), correlation.tenant.get()))

    monkeypatch.setattr(BusToRealtimeBridge, "handle", spy)
    _, res = await bridge.build(dev_settings())
    bus = res.bus
    for cid in ("req-1", None, "bad id"):
        event = JobEvent(tenant_id="t1", job_id="j", kind="progress", correlation_id=cid)
        await bus.publish(job_subject("t1", "j", "progress"), event.model_dump())
    await res.aclose()
    assert seen == [("req-1", "t1"), (None, "t1"), (None, "t1")]
    assert correlation.current.get() is None and correlation.tenant.get() is None


async def test_the_nats_bus_reports_whether_the_client_is_connected():
    class Client:
        is_connected = False

    assert NatsBus(Client()).connected is False


def test_the_request_duration_metric_keeps_only_the_closed_attribute_set():
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], views=sdk.metric_views())
    provider.get_meter("x").create_histogram("http.server.request.duration").record(
        1, {"http.request.method": "GET", "http.route": "/a", "http.response.status_code": 200, "service": "s",
            "network.protocol.version": "1.1", "url.scheme": "http"})
    (point,) = points(reader, "http.server.request.duration")
    assert set(point.attributes) == {"http.request.method", "http.route", "http.response.status_code", "service"}


def test_the_sdk_setup_installs_the_views(monkeypatch):
    captured_providers(monkeypatch)
    monkeypatch.setattr(sdk, "metric_views", lambda: ["marker"])
    seen = {}
    real = MeterProvider
    monkeypatch.setattr("opentelemetry.sdk.metrics.MeterProvider", lambda **kw: seen.update(kw) or real(**{**kw, "views": []}))
    sdk.configure_telemetry("job-api", Settings(mode="dev", otlp_endpoint="http://127.0.0.1:1"))
    assert seen["views"] == ["marker"]


async def test_a_pre_auth_log_line_never_carries_the_previous_requests_tenant():
    app = FastAPI()
    lines = []

    @app.get("/auth")
    async def auth() -> dict:
        correlation.tenant.set("tenant-a")  # what authenticate() does
        return {}

    @app.get("/pre")
    async def pre() -> dict:
        lines.append(correlation.tenant.get())
        return {}

    middleware.add_correlation(app, service="svc")
    correlation.tenant.set("leaked-from-before")
    async with client(app) as http:
        await http.get("/auth")
        await http.get("/pre")
    assert lines == [None] and correlation.tenant.get() == "leaked-from-before"
