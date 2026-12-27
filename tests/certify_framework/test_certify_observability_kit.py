"""The observability suite's kit, offline: the OTLP receiver decodes real exports, the event parser is strict, log lines are told apart."""
import gzip
import importlib.util
import json
import sys
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)

from aiplane.certify import NotCertifiable

ROOT = Path(__file__).resolve().parents[2]
SUITE = ROOT / "tests" / "certify" / "observability"


def load(name: str, path: Path):
    sys.dont_write_bytecode = True   # tests/deploy scans deploy/ as text; keep every suite free of stray .pyc too
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


kit = load("obs_kit", SUITE / "obs_kit.py")   # under the name the suite's conftest imports


def post(port, path, body, headers=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body, headers=headers or {}, method="POST")
    try:
        return urllib.request.urlopen(req, timeout=5).status
    except urllib.error.HTTPError as exc:
        return exc.code


@pytest.fixture
def receiver():
    r = kit.OtlpReceiver("127.0.0.1:0").start()
    yield r
    r.stop()


def metrics_body(name, route, count, tenant_attr=False):
    req = ExportMetricsServiceRequest()
    m = req.resource_metrics.add().scope_metrics.add().metrics.add()
    m.name = name
    p = m.sum.data_points.add()
    p.as_int = count
    kv = p.attributes.add()
    kv.key, kv.value.string_value = "http.route", route
    kv = p.attributes.add()
    kv.key, kv.value.int_value = "http.response.status_code", 403
    if tenant_attr:
        kv = p.attributes.add()
        kv.key, kv.value.string_value = "tenant_id", "acme"
    h = req.resource_metrics[0].scope_metrics[0].metrics.add()
    h.name = "http.server.request.duration"
    hp = h.histogram.data_points.add()
    hp.count, hp.sum = 2, 0.5
    return req.SerializeToString()


def test_the_receiver_decodes_metric_points_and_histograms(receiver):
    port = receiver.port
    assert post(port, "/v1/metrics", metrics_body("aiplane.audit.dropped", "/x", 3)) == 200
    assert post(port, "/v1/metrics", gzip.compress(metrics_body("aiplane.audit.dropped", "/x", 5)), {"content-encoding": "gzip"}) == 200
    data = receiver.data
    assert data.named("aiplane.audit.dropped") == [({"http.route": "/x", "http.response.status_code": 403}, 3),
                                                   ({"http.route": "/x", "http.response.status_code": 403}, 5)]
    assert data.total("aiplane.audit.dropped") == 5   # cumulative: the highest per attribute set, not the sum of exports
    assert data.named("http.server.request.duration") == [({}, 0.5), ({}, 0.5)]


def test_the_receiver_decodes_spans_by_trace_id(receiver):
    req = ExportTraceServiceRequest()
    span = req.resource_spans.add().scope_spans.add().spans.add()
    span.trace_id, span.name = bytes.fromhex("ab" * 16), "GET /healthz"
    kv = span.attributes.add()
    kv.key, kv.value.string_value = "service", "chat-api"
    assert post(receiver.port, "/v1/traces", req.SerializeToString()) == 200
    assert receiver.data.spans_of("ab" * 16) == [("GET /healthz", {"service": "chat-api"})]
    assert receiver.data.spans_of("cd" * 16) == []


def test_the_receiver_refuses_unknown_paths_and_undecodable_bodies_and_stays_up(receiver):
    assert post(receiver.port, "/v1/nothing", b"") == 404
    assert post(receiver.port, "/v1/metrics", b"\xff\xff\xff not protobuf") == 400
    assert post(receiver.port, "/v1/logs", b"whatever") == 200
    assert post(receiver.port, "/v1/metrics", metrics_body("m", "/y", 1)) == 200


def event(**over):
    base = {"v": 1, "event_id": "e", "tenant_id": "acme", "service": "chat-api", "action": "access.denied", "outcome": "denied",
            "reason": "not_member", "correlation_id": "c", "trace_id": "t"}
    return json.dumps({**base, **over}).encode()


def test_the_event_parser_accepts_the_contract_and_refuses_anything_else():
    assert kit.parse_event(event())["action"] == "access.denied"
    for bad in (b"not json", b"[1]", event(v=2), event(outcome="maybe"), json.dumps({"v": 1}).encode()):
        with pytest.raises(AssertionError):
            kit.parse_event(bad)


def test_no_content_finds_a_sent_text_and_never_prints_it():
    kit.no_content(kit.parse_event(event()), "secret question")
    with pytest.raises(AssertionError) as exc:
        kit.no_content(kit.parse_event(event(reason="secret question")), "secret question")
    assert "secret question" not in str(exc.value)


def test_ids_and_subjects():
    cid, trace, headers = kit.new_ids()
    assert kit.TRACE_ID.fullmatch(headers["traceparent"]).group(1) == trace and headers["X-Correlation-Id"] == cid
    assert kit.tenant_audit("acme") == "ai.acme.audit.>"
    assert kit.tenant_audit("a.b").startswith("ai.~") and kit.tenant_audit("a.b").endswith(".audit.>")   # an id with a dot is hashed, like every subject


def test_log_lines_are_told_apart():
    objects, other = kit.json_lines('{"a": 1}\n\nINFO plain line\n[1, 2]\n{"b": 2}\n')
    assert objects == [{"a": 1}, {"b": 2}] and other == 2


def test_the_suite_is_not_certified_without_its_options():
    conftest = load("obs_conftest", SUITE / "conftest.py")

    cfg = SimpleNamespace(options={}, urls={})

    for fixture in (conftest.nats_url, conftest.api):
        with pytest.raises(NotCertifiable):   # the plugin reports it as 'not certified', never passed
            fixture.__wrapped__(cfg)
    with pytest.raises(NotCertifiable):
        next(conftest.otlp.__wrapped__(cfg))


def test_a_log_line_before_authentication_may_lack_a_tenant_but_never_carry_another():
    assert kit.tenant_labelled_ok({"tenant_id": None}, "a")
    assert kit.tenant_labelled_ok({"tenant_id": "a"}, "a")
    assert not kit.tenant_labelled_ok({"tenant_id": "b"}, "a")


def test_the_turns_log_lines_must_include_one_with_the_own_tenant():
    assert not kit.own_tenant_seen([{"tenant_id": None}, {"tenant_id": None}], "a")
    assert not kit.own_tenant_seen([{"tenant_id": "b"}], "a")
    assert kit.own_tenant_seen([{"tenant_id": None}, {"tenant_id": "a"}], "a")
