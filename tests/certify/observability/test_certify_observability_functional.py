"""Audit, health, traces, metrics and logs of a deployment, seen from outside: the audit bus, an OTLP receiver and the pod logs.

A denied chat turn (a user who is not in the session) is the request every check uses: it needs no model, and it is audited.
Core emits `access.denied` and the chat runtime `chat.turn`: two actions, each exactly once.
"""
import pytest
from obs_kit import (
    LOG_KEYS,
    METRIC_ATTRIBUTES,
    json_lines,
    new_ids,
    no_content,
    own_tenant_seen,
    parse_event,
    tenant_audit,
    tenant_labelled_ok,
    watch,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")
QUESTION = "zqobservability secret question text"


def test_a_denied_request_is_one_audit_event_per_action_with_the_ids_and_no_content(cfg, api, alice, nats_url, denied_session):
    cid, trace, headers = new_ids()
    subject = tenant_audit(cfg.chat.tenant)
    r, got = watch(nats_url, [subject], lambda: api.turn(alice, QUESTION, denied_session, headers))
    ensure(r.status_code == 403, f"a non-member turn answered {r.status_code}, expected 403")
    events = [parse_event(data) for _, data in got[subject]]
    mine = [e for e in events if e["correlation_id"] == cid]
    ensure(mine, "no audit event on the bus carries the X-Correlation-Id that was sent (audit sink `bus` configured? nats_url right?)")
    ensure(len({e["action"] for e in mine}) == len(mine), "an action was audited more than once for one request")
    denied = [e for e in mine if e["action"] == "access.denied"]
    ensure(len(denied) == 1, f"expected exactly one access.denied event, got {len(denied)}")
    for e in mine:
        ensure(e["outcome"] == "denied" and e["reason"], f"{e['action']}: outcome {e['outcome']!r} with reason {e['reason']!r}, expected denied with a code")
        ensure(e["trace_id"] == trace, f"{e['action']}: the event's trace id is not the one in the sent traceparent")
        ensure(e["tenant_id"] == cfg.chat.tenant, f"{e['action']}: wrong tenant on the event")
        no_content(e, QUESTION, "zqobservability", alice)


def test_healthz_reports_a_version(cfg, api):
    r = api.call("GET", "/healthz")
    ensure(r.status_code == 200, f"/healthz answered {r.status_code}")
    version = r.json().get("version")
    ensure(isinstance(version, str) and version, "/healthz does not report a version")
    if cfg.deployed_version:
        ensure(version == cfg.deployed_version, f"/healthz reports {version}, the config says {cfg.deployed_version}")


def test_an_incoming_traceparent_is_continued_and_metrics_carry_no_ids(cfg, api, alice, otlp, otlp_wait_s, denied_session):
    _, trace, headers = new_ids()
    ensure(api.turn(alice, QUESTION, denied_session, headers).status_code == 403, "the denied turn did not answer 403")
    ensure(otlp.wait(lambda: otlp.spans_of(trace), otlp_wait_s), "no span of the sent trace id reached the collector (OTEL_EXPORTER_OTLP_ENDPOINT set?)")
    ensure(otlp.wait(lambda: otlp.named("http.server.request.duration"), otlp_wait_s), "metric http.server.request.duration never arrived")
    secrets = [cfg.chat.tenant, cfg.chat.other_tenant, cfg.chat.authorised_user, cfg.chat.unauthorised_user, cfg.chat.other_user, alice]
    for attributes, _ in otlp.named("http.server.request.duration"):
        ensure(set(attributes) <= METRIC_ATTRIBUTES, f"metric attributes outside the closed set: {sorted(set(attributes) - METRIC_ATTRIBUTES)}")
        ensure(not any(str(v) == s for v in attributes.values() for s in secrets), "a metric attribute holds a tenant, a user or a token")
    for _, attributes in otlp.spans_of(trace):
        ensure(not any(str(v) == s for v in attributes.values() for s in secrets), "a span attribute holds a tenant, a user or a token")


def test_pod_logs_are_json_lines_with_tenant_and_correlation_id(hooked, cfg, api, alice, chaos, denied_session):
    target = cfg.options.get("log_target", "chat")
    cid, _, headers = new_ids()
    ensure(api.turn(alice, QUESTION, denied_session, headers).status_code == 403, "the denied turn did not answer 403")
    logs = chaos.logs(target)   # NotCertifiable without a hook
    mine = [line for line in logs.splitlines() if cid in line]
    if not mine:
        raise NotCertifiable("no log line carries the request's correlation id (the `log` audit sink is what writes one for a denied turn)")
    objects, _ = json_lines("\n".join(mine))
    ensure(len(objects) == len(mine), "a log line that names the correlation id is not a JSON object (AIPLANE_LOG_FORMAT=json?)")
    for o in objects:
        missing = [k for k in LOG_KEYS if k not in o]
        ensure(not missing, f"a JSON log line lacks {missing}")
        ensure(o["correlation_id"] == cid and tenant_labelled_ok(o, cfg.chat.tenant), "a log line carries another correlation id or another tenant's id")
    ensure(own_tenant_seen(objects, cfg.chat.tenant), "no log line of the turn carries its tenant")
    ensure(QUESTION not in logs, "the request's text appears in the pod logs")
