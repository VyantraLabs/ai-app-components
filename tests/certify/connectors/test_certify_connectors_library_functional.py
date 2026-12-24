"""LIBRARY MODE (`--connector-module`): the connector harness against an adopter's connector and its fake upstream, in process.

These checks are not about a deployment. Names start with test_library_. The upstream is the module's fake_transport(), never a network.
"""
import asyncio
import json

import httpx
import pytest
from connectors_kit import BODY_MARKER

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")


def test_library_conformance_kit_finds_nothing_wrong(connector_module, make_rig):
    from aiplane.connectors.bindings.plugin import DEFAULT_PREFIXES
    from aiplane.connectors.conformance import run_conformance
    from aiplane.connectors.harness import is_app_only

    rig = make_rig()
    prefix = (rig.manifest.plugin_class or "").split(":")[0]
    findings = asyncio.run(run_conformance(rig.manifest, dict(connector_module.SAMPLE_CALLS), connector_module.fake_transport(),
                                   profile="scheduled" if is_app_only(rig.manifest) else "interactive",
                                   plugin_prefixes=(*DEFAULT_PREFIXES, prefix + ".") if prefix else DEFAULT_PREFIXES))
    failed = sorted({f"{f.check}({f.operation or 'manifest'})" for f in findings if not f.ok})
    ensure(findings and not failed, f"conformance findings failed: {', '.join(failed) or 'none ran'}")


def test_library_one_call_returns_a_result_and_exactly_one_audit_record(connector_module, make_rig):
    from aiplane.connectors.harness import args_hash

    rig = make_rig()
    result = rig.go("a")
    ensure(result.connector == rig.manifest.name and result.operation == rig.op, "the result does not name the connector and operation")
    ensure(result.raw is None, "raw upstream data was returned to the caller")
    (rec,) = rig.audit.records
    ensure((rec.tenant_id, rec.user_id, rec.connection_id, rec.connector, rec.operation, rec.outcome) ==
           ("tenant-a", "u1", "conn-a", rig.manifest.name, rig.op, "ok"), "the audit record does not name who called what, with outcome ok")
    ensure(rec.args_hash == args_hash(rig.args), "args_hash is not the sha256 of the canonical arguments")
    ensure(len(rec.detail) < 64 and BODY_MARKER not in rec.model_dump_json(), "the audit detail is not a short reason code")
    ensure(len(rig.transport.seen) == 1, "one call made more than one upstream request")


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500, 503])
def test_library_an_upstream_error_status_becomes_one_upstream_error_and_one_audit_record(connector_module, make_rig, status):
    from aiplane.connectors.errors import UpstreamError

    rig = make_rig(threshold=100)
    rig.transport.mode = str(status)
    exc = rig.fails("a")
    ensure(isinstance(exc, UpstreamError) and exc.status == status, f"{status} was not mapped to UpstreamError({status}): got {type(exc).__name__}")
    ensure(BODY_MARKER not in str(exc) + repr(exc), "the exception carries the upstream response body")
    (rec,) = rig.audit.records
    ensure(rec.outcome == "error" and rec.detail == f"upstream_{status}" and BODY_MARKER not in rec.model_dump_json(),
           "the failure was not audited once as upstream_<status> without the body")


def test_library_a_timeout_and_a_network_failure_are_mapped_and_audited(connector_module, make_rig):
    from aiplane.connectors.errors import ConnectorTimeout, UpstreamError

    rig = make_rig(threshold=100)
    rig.transport.mode = "timeout"
    ensure(isinstance(rig.fails("a"), ConnectorTimeout), "a timeout did not surface as ConnectorTimeout")
    rig.transport.mode = "network"
    exc = rig.fails("a")
    ensure(isinstance(exc, UpstreamError) and exc.status is None, "a network failure did not surface as UpstreamError(None)")
    ensure([(r.outcome, r.detail) for r in rig.audit.records] == [("timeout", "timeout"), ("error", "upstream_network")],
           "the two failures were not audited once each as timeout and upstream_network")


def test_library_a_denied_call_makes_no_upstream_request_and_is_audited_once_each(connector_module, make_rig):
    from aiplane.connectors.contracts import ConnectorDenied
    from aiplane.connectors.errors import InvalidArguments

    rig = make_rig()
    wanted = [("connection_not_found", {"connection": "no-such-connection"}, ConnectorDenied),
              ("role_denied", {"roles": ["not-the-role"]}, ConnectorDenied),
              ("unknown_operation", {"op": "no_such_operation"}, ConnectorDenied),
              ("invalid_args", {"args": {"__unexpected__": 1}}, InvalidArguments)]
    for detail, kw, kind in wanted:
        ensure(isinstance(rig.fails("a", **kw), kind), f"{detail}: wrong exception type")
    ensure(not rig.transport.seen, "a denied call reached the upstream")
    ensure([(r.outcome, r.detail) for r in rig.audit.records] == [("denied", d) for d, _, _ in wanted], "denials were not audited once each with their reason")
    rig.go("a")   # positive control: the same connection answers when the call is allowed
    ensure(len(rig.transport.seen) == 1, "control: the allowed call did not reach the upstream")


def test_library_the_rate_limit_is_enforced_per_connection_and_recovers(connector_module, make_rig):
    from aiplane.connectors.errors import RateLimitExceeded

    rig = make_rig()
    limit = rig.manifest.rate_limit_per_minute
    if limit > 1000:
        raise NotCertifiable(f"rate_limit_per_minute is {limit}: too high to exercise here")
    for _ in range(limit):
        rig.go("a")
    ensure(isinstance(rig.fails("a"), RateLimitExceeded), f"call {limit + 1} within a minute was not refused")
    ensure(len(rig.transport.seen) == limit, "the refused call reached the upstream")
    ensure(rig.audit.records[-1].detail == "rate_limited" and rig.audit.records[-1].outcome == "denied", "the refusal was not audited as rate_limited")
    rig.go("b")   # another tenant's connection has its own budget
    rig.now += 61
    rig.go("a")   # the window moved on


def test_library_the_circuit_opens_after_consecutive_failures_and_closes_after_a_good_probe(connector_module, make_rig):
    from aiplane.connectors.errors import CircuitOpen, UpstreamError

    rig = make_rig(threshold=3, cooldown_s=30)
    if rig.manifest.rate_limit_per_minute < 8:
        raise NotCertifiable("rate_limit_per_minute is below 8: the breaker cannot be exercised before the rate limit")
    rig.transport.mode = "503"
    for _ in range(3):
        ensure(isinstance(rig.fails("a"), UpstreamError), "a 503 was not an UpstreamError")
    sent = len(rig.transport.seen)
    ensure(isinstance(rig.fails("a"), CircuitOpen), "the circuit did not open after 3 consecutive 503s")
    ensure(len(rig.transport.seen) == sent, "a call went to the upstream while the circuit was open")
    ensure((rig.audit.records[-1].outcome, rig.audit.records[-1].detail) == ("circuit_open", "circuit_open"), "the open circuit was not audited")
    rig.transport.mode = "ok"
    rig.go("b")   # control: another connection is unaffected
    ensure(isinstance(rig.fails("a"), CircuitOpen), "the circuit closed before the cooldown passed")
    rig.now += 31
    rig.go("a")   # the probe after the cooldown
    rig.go("a")
    ensure(rig.audit.records[-1].outcome == "ok", "the circuit did not close after a good probe")


def test_library_an_oversize_or_non_json_answer_never_leaks_its_body(connector_module, make_rig):
    rig = make_rig(threshold=100)
    rig.transport.inner = httpx.MockTransport(lambda r: httpx.Response(200, content=("<html>" + BODY_MARKER).encode(), headers={"content-type": "text/html"}))
    exc = rig.fails("a")
    blob = repr(exc) + str(exc) + json.dumps([r.model_dump(mode="json") for r in rig.audit.records])
    ensure(BODY_MARKER not in blob, "a non-JSON upstream answer leaked into the exception or the audit")
