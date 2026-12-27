"""Observability suite helpers (a uniquely named module: suite directories have no __init__.py).

Three things the deployment is observed through, none of them internal: the audit bus (NATS subjects `ai.{tenant}.audit.>`), an OTLP/HTTP
receiver the deployment's `OTEL_EXPORTER_OTLP_ENDPOINT` points at, and the pod logs (the chaos hook). The API under test is the chat API.
"""
import asyncio
import gzip
import json
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

from aiplane.certify import NotCertifiable, ensure
from aiplane.core.events import audit_subject

TRACE_ID = re.compile(r"00-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}")
EVENT_KEYS = ("v", "event_id", "tenant_id", "service", "action", "outcome", "reason", "correlation_id", "trace_id")
METRIC_ATTRIBUTES = {"http.request.method", "http.route", "http.response.status_code", "service"}   # docs/OBSERVABILITY.md: the closed set


def tenant_labelled_ok(line: dict, tenant: str) -> bool:
    """A line logged before the principal resolves has no tenant yet; one with another tenant is a leak."""
    return line["tenant_id"] in (None, tenant)


def own_tenant_seen(lines: list[dict], tenant: str) -> bool:
    """Null is allowed before authentication, so some line of the turn must prove the tenant is set at all."""
    return any(line["tenant_id"] == tenant for line in lines)


LOG_KEYS = ("ts", "level", "logger", "msg", "service", "tenant_id", "correlation_id")
PROTOBUF = "application/x-protobuf"


def tenant_audit(tenant: str) -> str:
    """Every audit subject of the tenant: `ai.{tenant}.audit.>` (the tenant segment is encoded like every subject)."""
    return audit_subject(tenant, "x").rsplit(".", 1)[0] + ".>"


def new_ids() -> tuple[str, str, dict]:
    """(correlation id, trace id, request headers) for one request, unique to this run."""
    cid, trace = f"certify-obs-{uuid.uuid4().hex[:12]}", uuid.uuid4().hex
    return cid, trace, {"X-Correlation-Id": cid, "traceparent": f"00-{trace}-{uuid.uuid4().hex[:16]}-01"}


def parse_event(data: bytes) -> dict:
    """One audit event from a bus message. A message that is not a JSON object with the contract's keys fails the check."""
    try:
        event = json.loads(data)
    except ValueError:
        raise AssertionError("an audit message is not JSON") from None
    ensure(isinstance(event, dict), "an audit message is not a JSON object")
    missing = [k for k in EVENT_KEYS if k not in event]
    ensure(not missing, f"an audit event lacks {missing}")
    ensure(event["v"] == 1 and event["outcome"] in ("success", "denied", "error"), "an audit event has an unknown version or outcome")
    return event


def no_content(event: dict, *needles: str) -> None:
    """The event holds none of the texts the caller sent (query, prompt) and none of the tokens."""
    text = json.dumps(event)
    leaked = [n for n in needles if n and n in text]
    ensure(not leaked, f"an audit event carries {len(leaked)} text(s) the caller sent")


def watch(nats_url: str, subjects: list[str], action, settle_s: float = 3.0):
    """Subscribe to every subject, run `action()` (sync, in a thread) and return (its result, {subject: [(subject, data)]}) after `settle_s`."""
    try:
        import nats
    except ImportError:
        raise NotCertifiable("nats-py is not installed (the `bus` extra): the audit bus cannot be observed") from None

    async def run():
        nc = await nats.connect(nats_url, connect_timeout=5, max_reconnect_attempts=0)
        got: dict[str, list] = {s: [] for s in subjects}

        def collector(s):
            async def cb(m):
                got[s].append((m.subject, m.data))
            return cb

        for s in subjects:
            await nc.subscribe(s, cb=collector(s))
        await nc.flush()
        result = await asyncio.to_thread(action)
        await asyncio.sleep(settle_s)
        await nc.drain()
        return result, got

    return asyncio.run(run())


def _value(v) -> object:
    kind = v.WhichOneof("value")
    return getattr(v, kind) if kind else None


def _attrs(kvs) -> dict:
    return {kv.key: _value(kv.value) for kv in kvs}


@dataclass
class Otlp:
    """Decoded exports: metric points as (name, attributes, value) and spans as (trace id hex, name, attributes). Thread-safe."""
    points: list = field(default_factory=list)
    spans: list = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def ingest_metrics(self, body: bytes) -> None:
        from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
            ExportMetricsServiceRequest,
        )
        req = ExportMetricsServiceRequest.FromString(body)
        rows = []
        for rm in req.resource_metrics:
            for sm in rm.scope_metrics:
                for m in sm.metrics:
                    data = getattr(m, m.WhichOneof("data") or "gauge")
                    for p in data.data_points:
                        value = p.sum if hasattr(p, "count") else (p.as_int or p.as_double)   # histogram: its sum
                        rows.append((m.name, _attrs(p.attributes), value))
        with self.lock:
            self.points += rows

    def ingest_traces(self, body: bytes) -> None:
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
            ExportTraceServiceRequest,
        )
        req = ExportTraceServiceRequest.FromString(body)
        rows = [(s.trace_id.hex(), s.name, _attrs(s.attributes)) for rs in req.resource_spans for ss in rs.scope_spans for s in ss.spans]
        with self.lock:
            self.spans += rows

    def named(self, metric: str) -> list:
        with self.lock:
            return [(a, v) for n, a, v in self.points if n == metric]

    def total(self, metric: str) -> float:
        """Cumulative counters: the highest value seen per attribute set, summed."""
        best: dict = {}
        for a, v in self.named(metric):
            k = tuple(sorted((k, str(x)) for k, x in a.items()))
            best[k] = max(best.get(k, 0), v)
        return sum(best.values())

    def spans_of(self, trace_id: str) -> list:
        with self.lock:
            return [(n, a) for t, n, a in self.spans if t == trace_id]

    def wait(self, ready, timeout_s: float) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if ready():
                return True
            time.sleep(0.5)
        return ready()


class OtlpReceiver:
    """OTLP/HTTP on `host:port`: POST /v1/metrics and /v1/traces (protobuf, optionally gzip). Anything else is a 404; /v1/logs is accepted and ignored."""

    def __init__(self, listen: str):
        host, _, port = listen.rpartition(":")
        self.data = Otlp()
        data = self.data

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("content-length", 0)))
                if self.headers.get("content-encoding") == "gzip":
                    body = gzip.decompress(body)
                route = {"/v1/metrics": data.ingest_metrics, "/v1/traces": data.ingest_traces, "/v1/logs": lambda b: None}.get(self.path)
                if route is None:
                    return self.send_error(404)
                try:
                    route(body)
                except Exception:  # noqa: BLE001 - a body that does not decode is the sender's problem; the receiver stays up
                    return self.send_error(400)
                self.send_response(200)
                self.send_header("content-type", PROTOBUF)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, *args):  # silence the access log
                pass

        self._server = ThreadingHTTPServer((host or "0.0.0.0", int(port)), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    def start(self) -> "OtlpReceiver":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def json_lines(text: str) -> tuple[list[dict], int]:
    """(the log lines that are JSON objects, the count of the other non-blank lines)."""
    objects, other = [], 0
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except ValueError:
            value = None
        if isinstance(value, dict):
            objects.append(value)
        else:
            other += 1
    return objects, other


@dataclass
class Api:
    base: str
    timeout: float = 30

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)

    def turn(self, token: str, message: str, session: str, headers: dict | None = None) -> httpx.Response:
        body = {"conversation_id": f"c-{uuid.uuid4().hex[:12]}", "message": message, "session_id": session}
        return self.call("POST", "/v1/chat/turns", token, headers, json=body)
