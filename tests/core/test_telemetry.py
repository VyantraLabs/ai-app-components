"""Audit events: the shape makes free text impossible; the emitter never blocks a request."""
import asyncio
import logging

import pytest
from pydantic import ValidationError

from aiplane.core import telemetry
from aiplane.core.bus import InMemoryBus
from aiplane.core.events import audit_subject
from aiplane.core.telemetry import AuditEmitter, AuditEvent, BusSink, LogSink


def ev(**kw):
    base = {"event_id": "e1", "ts": 1.0, "tenant_id": "t1", "service": "s", "action": "chat.turn", "outcome": "success"}
    return AuditEvent(**(base | kw))


@pytest.mark.parametrize("kw", [
    {"reason": "the user asked about salaries"},
    {"reason": "x" * 65},
    {"attributes": {"q": "what is the salary of bob"}},
    {"attributes": {"q": {"nested": 1}}},
    {"target": {"title": "x"}},
    {"target": {"Session_id": "x"}},
    {"target": {"session_id": "x" * 257}},
    {"tenant_id": "   "},
    {"tenant_id": ""},
    {"action": "Chat.Turn"},
    {"action": "chat"},
    {"outcome": "maybe"},
])
def test_validators_reject_free_text_and_bad_shape(kw):
    with pytest.raises(ValidationError):
        ev(**kw)


def test_good_event_is_frozen_and_accepts_ids_and_codes():
    e = ev(target={"session_id": "x" * 256}, reason="NotSessionMember", attributes={"n": 3, "ok": True, "kind": "a.b:c-d"})
    with pytest.raises(ValidationError):
        e.tenant_id = "other"


class Collect:
    def __init__(self):
        self.got = []

    async def record(self, event):
        self.got.append(event)


class Boom:
    async def record(self, event):
        raise RuntimeError("secret-token-123")


async def test_one_failing_sink_does_not_stop_the_others(caplog):
    good = Collect()
    emitter = AuditEmitter([Boom(), good])
    emitter.emit(ev())
    await emitter.aclose()
    assert len(good.got) == 1
    assert "RuntimeError" in caplog.text and "secret-token-123" not in caplog.text


async def test_full_queue_drops_newest_and_never_blocks(caplog):
    sink = Collect()
    emitter = AuditEmitter([sink], max_queue=2)
    for i in range(5):  # no await: the drain task cannot run, so the queue fills
        emitter.emit(ev(event_id=f"e{i}"))
    assert emitter.dropped == 3
    await emitter.aclose()
    assert [e.event_id for e in sink.got] == ["e0", "e1"]
    assert sum("dropped" in r.message for r in caplog.records if r.levelno == logging.WARNING) == 1


async def test_aclose_counts_what_it_could_not_drain(monkeypatch):
    class Slow:
        async def record(self, event):
            await asyncio.sleep(10)

    monkeypatch.setattr(telemetry, "DRAIN_TIMEOUT_S", 0.05)
    emitter = AuditEmitter([Slow()])
    for i in range(3):
        emitter.emit(ev(event_id=f"e{i}"))
    await emitter.aclose()
    assert emitter.dropped >= 2


async def test_bus_sink_uses_audit_subject_and_event_id_for_dedup():
    bus = InMemoryBus()
    await BusSink(bus).record(ev(tenant_id="acme.corp", action="job.completed"))
    subject, payload = bus.published[0]
    assert subject == audit_subject("acme.corp", "job")
    assert "acme.corp" not in subject and payload["event_id"] == "e1" and payload["tenant_id"] == "acme.corp"


async def test_log_sink_writes_one_json_line(caplog):
    caplog.set_level(logging.INFO, logger="aiplane.audit")
    await LogSink().record(ev())
    rec = [r for r in caplog.records if r.name == "aiplane.audit"]
    assert len(rec) == 1 and AuditEvent.model_validate_json(rec[0].getMessage()).event_id == "e1"


async def test_audit_fills_context_and_is_a_noop_when_not_installed():
    telemetry.audit("chat.turn", tenant_id="t1")  # nothing installed: no error
    sink = Collect()
    emitter = AuditEmitter([sink])
    telemetry.install(emitter, service="chat-api")
    from aiplane.core import correlation

    token = correlation.current.set("corr-1")
    try:
        telemetry.audit("chat.turn", tenant_id="t1", user_id="u", target={"session_id": "s"}, duration_ms=5)
    finally:
        correlation.current.reset(token)
    await emitter.aclose()
    e = sink.got[0]
    assert (e.service, e.correlation_id, e.user_id, e.target, e.duration_ms) == ("chat-api", "corr-1", "u", {"session_id": "s"}, 5)


async def test_audit_never_raises_on_an_invalid_event(caplog):
    emitter = AuditEmitter([Collect()])
    telemetry.install(emitter)
    telemetry.audit("chat.turn", tenant_id="t1", reason="free text with spaces")
    telemetry.audit("chat.turn", tenant_id="")
    await emitter.aclose()
    assert "ValidationError" in caplog.text and "free text" not in caplog.text


async def test_trace_ids_flow_from_the_current_span():
    from opentelemetry import context, propagate

    ctx = propagate.extract({"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"})
    sink = Collect()
    emitter = AuditEmitter([sink])
    telemetry.install(emitter)
    tok = context.attach(ctx)
    try:
        telemetry.audit("chat.turn", tenant_id="t1")
    finally:
        context.detach(tok)
    await emitter.aclose()
    assert sink.got[0].trace_id == "0af7651916cd43dd8448eb211c80319c" and sink.got[0].span_id == "b7ad6b7169203331"


def test_every_audit_literal_is_in_the_closed_actions_tuple():
    import ast
    import pathlib

    src = pathlib.Path(telemetry.__file__).parents[1]
    used = set()
    for path in src.rglob("*.py"):
        for n in ast.walk(ast.parse(path.read_text("utf-8"))):
            name = getattr(getattr(n, "func", None), "attr", getattr(getattr(n, "func", None), "id", ""))
            if isinstance(n, ast.Call) and name == "audit" and n.args and isinstance(n.args[0], ast.Constant):
                used.add(n.args[0].value)
    assert "access.denied" in used and used <= set(telemetry.ACTIONS)
    assert len(set(telemetry.ACTIONS)) == len(telemetry.ACTIONS) == 27


def test_deterministic_event_id_is_stable_and_action_sensitive():
    a = telemetry.deterministic_event_id("wf-1", "act-1", "source.synced")
    assert a == telemetry.deterministic_event_id("wf-1", "act-1", "source.synced")
    assert a != telemetry.deterministic_event_id("wf-1", "act-1", "source.frozen")
    assert len(a) == 32 and int(a, 16) >= 0


async def test_audit_event_id_reaches_the_bus_payload_and_default_stays_unique():
    bus = InMemoryBus()
    emitter = AuditEmitter([BusSink(bus)])
    telemetry.install(emitter)
    try:
        eid = telemetry.deterministic_event_id("wf", "act", "job.completed")
        telemetry.audit("job.completed", tenant_id="t1", event_id=eid)
        telemetry.audit("job.completed", tenant_id="t1")
        telemetry.audit("job.completed", tenant_id="t1")
        await emitter.aclose()
    finally:
        telemetry.install(None)
    ids = [p["event_id"] for _, p in bus.published]
    assert ids[0] == eid and len(set(ids)) == 3


async def test_the_audit_log_line_carries_the_events_ids_not_those_of_the_request_that_started_the_drain():
    from aiplane.core import correlation
    seen: list[tuple[str, str]] = []

    class Capture(logging.Handler):
        def emit(self, record):
            seen.append((record.tenant_id, record.correlation_id))
    handler = Capture()
    handler.addFilter(correlation.CorrelationFilter())
    logging.getLogger("aiplane.audit").addHandler(handler)
    logging.getLogger("aiplane.audit").setLevel(logging.INFO)
    emitter = AuditEmitter([LogSink()])
    try:
        for tenant, cid in (("a", "ca"), ("b", "cb")):
            async def request(tenant=tenant, cid=cid):   # each request is its own task: its own context
                correlation.tenant.set(tenant)
                correlation.current.set(cid)
                emitter.emit(ev(tenant_id=tenant, correlation_id=cid))
            await asyncio.create_task(request())
        await emitter.aclose()
    finally:
        logging.getLogger("aiplane.audit").removeHandler(handler)
    assert seen == [("a", "ca"), ("b", "cb")]


class HeaderBus:
    """Stands in for NatsBus, which injects the current traceparent into the message headers."""
    def __init__(self):
        self.headers = []

    async def publish(self, subject, payload):
        h = {}
        telemetry.inject_traceparent(h)
        self.headers.append((payload["tenant_id"], h))


async def test_sink_failure_warning_carries_the_failing_events_tenant_not_the_previous_ones():
    from aiplane.core import correlation
    seen = []

    class Capture(logging.Handler):
        def emit(self, record):
            if "sink failed" in record.getMessage():
                seen.append(record.tenant_id)
    handler = Capture()
    handler.addFilter(correlation.CorrelationFilter())
    telemetry.log.addHandler(handler)
    emitter = AuditEmitter([Boom(), LogSink()])   # the failing sink runs before the log sink
    try:
        emitter.emit(ev(tenant_id="acme", correlation_id="c1"))
        emitter.emit(ev(tenant_id="globex", correlation_id="c2"))
        await emitter.aclose()
    finally:
        telemetry.log.removeHandler(handler)
    assert seen == ["acme", "globex"]


async def test_bus_message_and_log_line_carry_the_events_trace_not_the_requests():
    from opentelemetry import trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext

    from aiplane.core import correlation
    bus, lines = HeaderBus(), []

    class Capture(logging.Handler):
        def emit(self, record):
            lines.append(record.trace_id)
    handler = Capture()
    handler.addFilter(correlation.CorrelationFilter())
    logging.getLogger("aiplane.audit").addHandler(handler)
    logging.getLogger("aiplane.audit").setLevel(logging.INFO)
    emitter = AuditEmitter([BusSink(bus), LogSink()])
    tid, sid = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
    try:
        async def request_a():   # an active span of request A must not leak into the drain
            span = NonRecordingSpan(SpanContext(int("ab" * 16, 16), int("cd" * 8, 16), is_remote=True))
            with trace.use_span(span):
                emitter.emit(ev(tenant_id="a"))
        await asyncio.create_task(request_a())
        emitter.emit(ev(tenant_id="b"))                              # no trace ids
        emitter.emit(ev(tenant_id="c", trace_id=tid, span_id=sid))   # own trace ids
        await emitter.aclose()
    finally:
        logging.getLogger("aiplane.audit").removeHandler(handler)
    got = dict(bus.headers)
    assert "traceparent" not in got["a"] and "traceparent" not in got["b"]
    assert got["c"]["traceparent"].split("-")[1:3] == [tid, sid]
    assert lines == ["-", "-", tid]


class Hangs:
    async def record(self, event):
        await asyncio.sleep(3600)


class Disconnected:
    """What NatsBus looks like while nats-py reconnects: publish would buffer and return."""
    connected = False

    async def publish(self, subject, payload):
        pass  # nats-py would buffer and return


@pytest.fixture
def counted(monkeypatch):
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})

    def total(name):
        data = reader.get_metrics_data()
        return sum(p.value for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points)

    return total


async def test_a_sink_that_hangs_is_counted_as_a_failure_and_does_not_stop_the_drain(counted, monkeypatch):
    monkeypatch.setattr(telemetry, "SINK_TIMEOUT_S", 0.05)
    sink = Collect()
    emitter = AuditEmitter([Hangs(), sink])
    telemetry.install(emitter)
    for i in range(3):
        telemetry.audit("chat.turn", tenant_id="t1", event_id=f"e{i}")
    await asyncio.wait_for(emitter._queue.join(), 2)
    assert counted("aiplane.audit.sink_failures") == 3 and len(sink.got) == 3
    await emitter.aclose()


async def test_a_bus_sink_over_a_disconnected_bus_fails_instead_of_buffering(counted):
    emitter = AuditEmitter([BusSink(Disconnected())])
    emitter.emit(ev())
    await asyncio.wait_for(emitter._queue.join(), 2)
    assert counted("aiplane.audit.sink_failures") == 1
    await emitter.aclose()


async def test_cancelling_the_drain_as_a_sink_finishes_still_stops_it():
    # wait_for on 3.11 returns the result and swallows the cancel when the sink finished first: the drain then waited forever
    gate = asyncio.Event()

    class Gated:
        async def record(self, event):
            await gate.wait()

    emitter = AuditEmitter([Gated()])
    emitter.emit(ev())
    await asyncio.sleep(0)
    await asyncio.sleep(0)  # the drain is inside the sink call
    gate.set()
    await asyncio.sleep(0)  # the sink has finished; wait_for has not yet noticed
    task = emitter._task
    task.cancel()
    await asyncio.wait({task}, timeout=1)
    assert task.done()
