import httpx
import pytest
from connectors_helpers import StubBroker, build, conn

from aiplane.connectors.contracts import (
    AuditRecord,
    AuditSink,
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorError,
    ConnectorHarness,
    ConnectorManifest,
    OperationSpec,
)
from aiplane.connectors.errors import (
    CircuitOpen,
    InvalidArguments,
    RateLimitExceeded,
    UpstreamError,
)
from aiplane.connectors.harness import BusAuditSink, DefaultConnectorHarness, args_hash
from aiplane.core.bus import InMemoryBus
from aiplane.core.events import audit_subject
from aiplane.core.models import Identity

SCHEMA = {"type": "object", "required": ["q"], "additionalProperties": False, "properties": {"q": {"type": "string"}}}


def manifest(auth_mode="none", rate=120):
    return ConnectorManifest(
        name="demo", version="1", binding="rest", base_url="https://api.example.com/v1",
        allowed_hosts=["api.example.com"], auth_mode=auth_mode, rate_limit_per_minute=rate,
        operations=[
            OperationSpec(name="find", kind="search", input_schema=SCHEMA, timeout_s=1,
                          binding_config={"path": "/find", "query": {"q": "{q}"},
                                          "response": {"items": "rows", "passage": {"text": "t", "id": "id"}}}),
            OperationSpec(name="send", kind="action", input_schema=SCHEMA, timeout_s=1,
                          binding_config={"method": "POST", "path": "/send", "body": {"q": "{q}"}}),
        ],
    )


class Clock:
    def __init__(self):
        self.t = 5000.0

    def __call__(self):
        return self.t


def ok(request):
    return httpx.Response(200, json={"rows": [{"id": "1", "t": "hello"}], "secret_field": "S"})


ME = Identity(tenant_id="t1", user_id="u1", roles=["member"])


def only(audit):
    assert len(audit.records) == 1, audit.records
    return audit.records[0]


def test_protocol_compliance():
    h, audit, *_ = build(manifest(), ok)
    assert isinstance(h, ConnectorHarness) and isinstance(audit, AuditSink)


async def test_success_audit_and_raw_stripped():
    h, audit, *_ = build(manifest(), ok)
    res = await h.invoke(ME, "c1", "find", {"q": "x"})
    assert res.passages[0].text == "hello" and res.raw is None
    rec = only(audit)
    assert (rec.outcome, rec.tenant_id, rec.user_id, rec.connector, rec.operation, rec.kind) == ("ok", "t1", "u1", "demo", "find", "search")
    assert rec.args_hash == args_hash({"q": "x"}) and rec.result_bytes > 0 and rec.detail == ""


async def test_denial_matrix_one_audit_record_each():
    m = manifest()
    other = m.model_copy(deep=True)
    other.version = "2"
    cases = []

    async def case(label, expected_detail, expected_outcome, exc, *, harness_kw=None, conns=None, identity=ME,
                   cid="c1", op="find", args=None, call_kw=None, approve=True, handler=ok):
        h, audit, _registry, _ = build(m, handler, connections=conns, approve=approve, **(harness_kw or {}))
        with pytest.raises(exc):
            await h.invoke(identity, cid, op, args if args is not None else {"q": "x"}, **(call_kw or {}))
        rec = only(audit)
        assert (rec.outcome, rec.detail) == (expected_outcome, expected_detail), label
        cases.append(label)
        return rec

    await case("missing", "connection_not_found", "denied", ConnectorDenied, cid="nope")
    await case("cross_tenant", "connection_not_found", "denied", ConnectorDenied,
               conns=[conn(m, "c1", tenant="t2")])
    await case("disabled", "connection_disabled", "denied", ConnectorDenied, conns=[conn(m, enabled=False)])
    await case("role", "role_denied", "denied", ConnectorDenied, identity=Identity(tenant_id="t1", user_id="u", roles=["guest"]))
    await case("no_roles_on_connection", "role_denied", "denied", ConnectorDenied, conns=[conn(m, roles=())])
    await case("identity_without_roles", "role_denied", "denied", ConnectorDenied, identity=Identity(tenant_id="t1", user_id="u"))
    await case("persona", "persona_denied", "denied", ConnectorDenied, call_kw={"persona_allowed": ["other"]})
    await case("persona_empty", "persona_denied", "denied", ConnectorDenied, call_kw={"persona_allowed": []})
    await case("unapproved", "manifest_not_approved", "denied", ConnectorDenied, approve=False)
    await case("unknown_op", "unknown_operation", "denied", ConnectorDenied, op="delete_all")
    await case("bad_args", "invalid_args", "denied", InvalidArguments, args={"q": 1})
    await case("action_no_verifier", "actions_disabled", "denied", ConnectorDenied, op="send")
    assert len(cases) == 12


async def test_persona_allows_listed_connector():
    h, audit, *_ = build(manifest(), ok)
    await h.invoke(ME, "c1", "find", {"q": "x"}, persona_allowed=["demo"])
    assert only(audit).outcome == "ok"


async def test_cross_tenant_probing_looks_identical_to_not_found():
    m = manifest()
    h, audit, *_ = build(m, ok, connections=[conn(m, "secret-conn", tenant="t2")])
    errs, recs = [], []
    for cid in ("secret-conn", "no-such-conn"):
        audit.records.clear()
        with pytest.raises(ConnectorDenied) as ei:
            await h.invoke(ME, cid, "find", {"q": "x"})
        errs.append((type(ei.value), str(ei.value)))
        r = only(audit)
        recs.append((r.outcome, r.detail, r.connector, r.kind))
    assert errs[0] == errs[1] and recs[0] == recs[1]
    assert "t2" not in errs[0][1] and "secret-conn" not in errs[0][1]
    # and the other tenant's connection is not listed either
    assert await h.connections(ME) == []


async def test_store_returning_foreign_row_is_still_denied():
    m = manifest()
    h, audit, _, store = build(m, ok)

    async def leaky_get(tenant_id, connection_id):
        return conn(m, "c1", tenant="t2")
    store.get = leaky_get
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert only(audit).detail == "connection_not_found"


async def test_pinned_manifest_changed_is_blocked_until_reapproved():
    m = manifest()
    h, audit, registry, _ = build(m, ok)
    await h.invoke(ME, "c1", "find", {"q": "x"})
    m.allowed_hosts.append("evil.example.net")
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert audit.records[-1].detail == "manifest_changed" and len(audit.records) == 2
    registry.approve(m, "reviewer")
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert audit.records[-1].outcome == "ok"


async def test_actions_need_confirmation_and_verifier_gets_args_hash():
    seen = []

    def verifier(identity, connection_id, operation, ahash, confirmation):
        seen.append((identity.user_id, connection_id, operation, ahash, confirmation))
        return confirmation == "good"

    posted = []

    def handler(request):
        posted.append(request)
        return httpx.Response(200, json={})

    h, audit, *_ = build(manifest(), handler, confirmation_verifier=verifier)
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "send", {"q": "x"})
    assert audit.records[-1].detail == "confirmation_required" and seen == []
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "send", {"q": "x"}, confirmation="bad")
    assert audit.records[-1].detail == "confirmation_invalid" and posted == []
    await h.invoke(ME, "c1", "send", {"q": "x"}, confirmation="good")
    assert audit.records[-1].outcome == "ok" and len(posted) == 1
    assert seen[-1] == ("u1", "c1", "send", args_hash({"q": "x"}), "good")
    assert len(audit.records) == 3


async def test_confirmation_bound_to_args_by_verifier_and_async_and_raising_verifier():
    async def avf(identity, cid, op, ahash, conf):
        return conf == ahash
    h, audit, *_ = build(manifest(), lambda r: httpx.Response(200, json={}), confirmation_verifier=avf)
    await h.invoke(ME, "c1", "send", {"q": "x"}, confirmation=args_hash({"q": "x"}))
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "send", {"q": "y"}, confirmation=args_hash({"q": "x"}))

    def boom(*a):
        raise RuntimeError("verifier down")
    h, audit, *_ = build(manifest(), ok, confirmation_verifier=boom)
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "send", {"q": "x"}, confirmation="c")
    assert only(audit).detail == "confirmation_invalid"


async def test_rate_limit_sliding_window_with_clock():
    clock = Clock()
    m = manifest(rate=3)
    h, audit, *_ = build(m, ok, clock=clock)
    for _ in range(3):
        await h.invoke(ME, "c1", "find", {"q": "x"})
        clock.t += 10
    with pytest.raises(RateLimitExceeded):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert audit.records[-1].detail == "rate_limited" and audit.records[-1].outcome == "denied"
    clock.t += 31                       # first call (t=0) leaves the window, others remain
    await h.invoke(ME, "c1", "find", {"q": "x"})
    with pytest.raises(RateLimitExceeded):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    clock.t += 120
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert len(audit.records) == 7


async def test_rate_limit_is_per_tenant_and_connection():
    clock = Clock()
    m = manifest(rate=1)
    h, _audit, *_ = build(m, ok, clock=clock, connections=[conn(m, "c1"), conn(m, "c2"), conn(m, "c1", tenant="t2")])
    await h.invoke(ME, "c1", "find", {"q": "x"})
    await h.invoke(ME, "c2", "find", {"q": "x"})
    await h.invoke(Identity(tenant_id="t2", user_id="z", roles=["member"]), "c1", "find", {"q": "x"})
    with pytest.raises(RateLimitExceeded):
        await h.invoke(ME, "c1", "find", {"q": "x"})


async def test_circuit_breaker_open_half_open_close():
    clock = Clock()
    state = {"fail": True}

    def handler(request):
        return httpx.Response(503) if state["fail"] else httpx.Response(200, json={"rows": []})

    h, audit, *_ = build(manifest(), handler, clock=clock, breaker_threshold=3, breaker_cooldown_s=30)
    for _ in range(3):
        with pytest.raises(UpstreamError):
            await h.invoke(ME, "c1", "find", {"q": "x"})
    assert [r.outcome for r in audit.records] == ["error"] * 3 and audit.records[0].detail == "upstream_503"
    with pytest.raises(CircuitOpen):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert audit.records[-1].outcome == "circuit_open"
    clock.t += 31                                           # half-open: one probe
    with pytest.raises(UpstreamError):
        await h.invoke(ME, "c1", "find", {"q": "x"})        # probe fails: open again
    with pytest.raises(CircuitOpen):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    clock.t += 31
    state["fail"] = False
    await h.invoke(ME, "c1", "find", {"q": "x"})            # probe succeeds: closed
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert audit.records[-1].outcome == "ok"
    assert len(audit.records) == 3 + 1 + 1 + 1 + 1 + 1


async def test_breaker_counts_timeouts_not_client_errors_and_is_isolated():
    clock = Clock()
    m = manifest()

    def handler(request):
        return httpx.Response(404)

    h, audit, *_ = build(m, handler, clock=clock, breaker_threshold=2, connections=[conn(m, "c1"), conn(m, "c2")])
    for _ in range(5):
        with pytest.raises(UpstreamError):
            await h.invoke(ME, "c1", "find", {"q": "x"})       # 404 is not an outage
    assert all(r.detail == "upstream_404" for r in audit.records)

    def boom(request):
        raise httpx.ReadTimeout("slow", request=request)
    h, audit, *_ = build(m, boom, clock=clock, breaker_threshold=2, connections=[conn(m, "c1"), conn(m, "c2")])
    for _ in range(2):
        with pytest.raises(ConnectorError):
            await h.invoke(ME, "c1", "find", {"q": "x"})
    assert [r.outcome for r in audit.records] == ["timeout", "timeout"]
    with pytest.raises(CircuitOpen):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    with pytest.raises(ConnectorError) as ei:                  # c2 unaffected: reaches the transport
        await h.invoke(ME, "c2", "find", {"q": "x"})
    assert not isinstance(ei.value, CircuitOpen)


async def test_token_step_skip_for_none_and_broker_failures_audited():
    broker = StubBroker()
    h, audit, *_ = build(manifest("none"), ok, broker=broker)
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert broker.calls == []
    m = manifest("delegated_user")
    h, audit, *_ = build(m, ok, broker=broker)
    await h.invoke(ME, "c1", "find", {"q": "x"}, user_token="utok")
    assert broker.calls == [("demo", "u1", "utok")]

    class NeedsAuth:
        async def access_token(self, *a, **k):
            raise AuthorizationRequired("https://idp.example.com/auth?x=1")
    h, audit, *_ = build(m, ok, broker=NeedsAuth())
    with pytest.raises(AuthorizationRequired):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    rec = only(audit)
    assert (rec.outcome, rec.detail) == ("denied", "authorization_required")


async def test_authorization_required_does_not_trip_breaker():
    class NeedsAuth:
        async def access_token(self, *a, **k):
            raise AuthorizationRequired("https://idp.example.com/auth")
    h, audit, *_ = build(manifest("delegated_user"), ok, broker=NeedsAuth(), breaker_threshold=2)
    for _ in range(5):
        with pytest.raises(AuthorizationRequired):
            await h.invoke(ME, "c1", "find", {"q": "x"})
    assert all(r.outcome == "denied" for r in audit.records)


async def test_egress_denial_is_audited_denied():
    m = manifest()
    m.operations[0].binding_config["path"] = "/find"

    def handler(request):
        return httpx.Response(302, headers={"location": "https://169.254.169.254/latest"})
    h, audit, *_ = build(m, handler)
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert only(audit).outcome == "denied"


async def test_unexpected_exceptions_do_not_leak_messages():
    class Broken:
        async def access_token(self, *a, **k):
            raise ValueError("password=hunter2")
    h, audit, *_ = build(manifest("delegated_user"), ok, broker=Broken())
    with pytest.raises(ConnectorError) as ei:
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert "hunter2" not in str(ei.value) and "hunter2" not in repr(ei.value.__cause__)
    assert only(audit).detail == "internal"


async def test_connections_lists_enabled_role_matching():
    m = manifest()
    h, *_ = build(m, ok, connections=[
        conn(m, "a"), conn(m, "b", enabled=False), conn(m, "c", roles=("admin",)), conn(m, "d", roles=()),
        conn(m, "e", tenant="t2"), conn(m, "f", roles=("admin", "member")),
    ])
    assert sorted(c.connection_id for c in await h.connections(ME)) == ["a", "f"]


async def test_audit_sink_failure_does_not_break_calls():
    class Dead:
        async def record(self, record):
            raise RuntimeError("down")
    h, *_ = build(manifest(), ok, audit=Dead())
    await h.invoke(ME, "c1", "find", {"q": "x"})
    assert h.audit_failures == 1


async def test_bus_audit_sink_subject_and_payload():
    bus = InMemoryBus()
    h, *_ = build(manifest(), ok, audit=BusAuditSink(bus))
    await h.invoke(ME, "c1", "find", {"q": "x"})
    subject, payload = bus.published[0]
    assert subject == "ai.t1.audit.connector" and payload["outcome"] == "ok" and payload["tenant_id"] == "t1"
    await BusAuditSink(bus).record(AuditRecord(
        ts=1, tenant_id="a.b", user_id="u", connection_id=None, connector="", operation="", kind=None,
        args_hash="", outcome="denied"))
    assert bus.published[-1][0] == audit_subject("a.b", "connector")  # a dotted tenant id is encoded, not split (T65)


async def test_include_raw_keyword_only():
    h, *_ = build(manifest(), ok)
    res = await h.invoke(ME, "c1", "find", {"q": "x"}, include_raw=True)
    assert res.raw["secret_field"] == "S"
    assert isinstance(h, DefaultConnectorHarness)


async def test_call_metrics_use_manifest_names_and_no_ids(telem):
    h, *_ = build(manifest(), ok)
    await h.invoke(ME, "c1", "find", {"q": "x"})
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "c1", "drop table users", {})  # a caller-chosen name is not a manifest name
    with pytest.raises(ConnectorDenied):
        await h.invoke(ME, "nope", "find", {"q": "x"})
    calls = {(p.attributes["connector"], p.attributes["operation"], p.attributes["outcome"]) for p in telem.points("aiplane.connector.calls")}
    assert calls == {("demo", "find", "ok"), ("demo", "unknown", "denied"), ("unknown", "unknown", "denied")}
    assert len(telem.points("aiplane.connector.duration")) == 3
    assert all(set(p.attributes) == {"connector", "operation"} for p in telem.points("aiplane.connector.duration"))


async def test_an_open_circuit_is_its_own_outcome(telem):
    h, *_ = build(manifest(), lambda r: httpx.Response(503), breaker_threshold=1)
    with pytest.raises(UpstreamError):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    with pytest.raises(CircuitOpen):
        await h.invoke(ME, "c1", "find", {"q": "x"})
    assert {p.attributes["outcome"] for p in telem.points("aiplane.connector.calls")} == {"error", "circuit_open"}


async def test_completing_authorization_is_audited_with_ids_only(telem):
    import base64
    import json

    from connectors_helpers import conn as make_conn
    from connectors_helpers import m365_manifest

    class Broker(StubBroker):
        async def complete_authorization(self, manifest, connection, state, code, *, user_id):
            self.done = (state, code)

    m = m365_manifest().model_copy(deep=True)
    m.oauth = m.oauth.model_copy(update={"flow": "auth_code"})
    state = base64.urlsafe_b64encode(json.dumps({"c": "c1", "u": "u1"}).encode()).decode().rstrip("=") + ".sig"
    h, *_ = build(m, broker=Broker(), connections=[make_conn(m)])
    await h.complete_authorization(ME, state, "CODE-9")
    (e,) = await telem.events("connector.authorized")
    assert (e.tenant_id, e.user_id, e.target, e.outcome) == ("t1", "u1", {"connection_id": "c1"}, "success")
    assert "CODE-9" not in e.model_dump_json() and state not in e.model_dump_json()
