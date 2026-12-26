"""A tenant's audit consumer receives that tenant's events and nothing of another tenant's actions."""
import pytest
from obs_kit import json_lines, new_ids, parse_event, tenant_audit, watch

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")


def test_another_tenants_audit_consumer_receives_nothing_of_this_tenants_actions(cfg, api, alice, carol, nats_url):
    a, b = cfg.chat.tenant, cfg.chat.other_tenant
    cid_a, _, h_a = new_ids()
    cid_b, _, h_b = new_ids()

    def both():   # alice asks for a session she is not in; carol does the same in her tenant
        return (api.turn(alice, "zq-iso-a", cfg.chat.other_tenant_session, h_a).status_code,
                api.turn(carol, "zq-iso-b", cfg.chat.session, h_b).status_code)

    (code_a, code_b), got = watch(nats_url, [tenant_audit(a), tenant_audit(b)], both)
    ensure((code_a, code_b) == (403, 403), f"the denied turns answered {code_a} and {code_b}, expected 403 and 403")
    seen = {t: [parse_event(d) for _, d in got[tenant_audit(t)]] for t in (a, b)}
    ensure(any(e["correlation_id"] == cid_a for e in seen[a]), "positive control: tenant A's consumer did not receive its own event")
    ensure(any(e["correlation_id"] == cid_b for e in seen[b]), "positive control: tenant B's consumer did not receive its own event")
    ensure(all(e["tenant_id"] == a for e in seen[a]), "tenant A's consumer received an event of another tenant")
    ensure(all(e["tenant_id"] == b for e in seen[b]), "tenant B's consumer received an event of another tenant")
    ensure(not any(e["correlation_id"] == cid_a for e in seen[b]) and not any(e["correlation_id"] == cid_b for e in seen[a]),
           "a tenant's consumer received an event caused by the other tenant's request")


def test_another_tenants_logs_and_telemetry_carry_nothing_of_this_tenants_requests(hooked, cfg, api, alice, carol, chaos, otlp, otlp_wait_s):
    a, b = cfg.chat.tenant, cfg.chat.other_tenant
    cid_a, trace_a, h_a = new_ids()
    cid_b, trace_b, h_b = new_ids()
    ensure(api.turn(alice, "zq-iso-log-a", cfg.chat.other_tenant_session, h_a).status_code == 403, "tenant A's denied turn did not answer 403")
    ensure(api.turn(carol, "zq-iso-log-b", cfg.chat.session, h_b).status_code == 403, "tenant B's denied turn did not answer 403")
    logs = chaos.logs(cfg.options.get("log_target", "chat")).splitlines()
    mine = {cid: [line for line in logs if cid in line] for cid in (cid_a, cid_b)}
    ensure(mine[cid_a] and mine[cid_b], "positive control: a tenant's request left no log line carrying its correlation id")
    # the tenant is judged by the line's own tenant_id field: a request may name another tenant's session id, and that id may hold the tenant's name
    lines = {cid: json_lines("\n".join(found))[0] for cid, found in mine.items()}
    ensure(all(o.get("tenant_id") in (None, a) for o in lines[cid_a]), "a log line of tenant A's request is labelled with another tenant")
    ensure(all(o.get("tenant_id") in (None, b) for o in lines[cid_b]), "a log line of tenant B's request is labelled with another tenant")
    ensure(any(o.get("tenant_id") == a for o in lines[cid_a]) and any(o.get("tenant_id") == b for o in lines[cid_b]), "positive control: a tenant's lines are not labelled with it")
    ensure(not any(v in line for line in mine[cid_b] for v in (alice, "zq-iso-log-a")), "a log line of tenant B's request holds tenant A's token or text")
    ensure(not any(v in line for line in mine[cid_a] for v in (carol, "zq-iso-log-b")), "a log line of tenant A's request holds tenant B's token or text")
    a_values, b_values = [a, cfg.chat.authorised_user, alice, "zq-iso-log-a"], [b, cfg.chat.other_user, carol, "zq-iso-log-b"]
    ensure(otlp.wait(lambda: otlp.spans_of(trace_a) and otlp.spans_of(trace_b), otlp_wait_s), "the spans of both requests did not reach the collector")
    ensure(otlp.wait(lambda: otlp.named("http.server.request.duration"), otlp_wait_s), "no request metric reached the collector")
    exported = [v for _, attrs in otlp.spans_of(trace_a) + otlp.spans_of(trace_b) for v in attrs.values()]
    exported += [v for name in ("http.server.request.duration",) for attrs, _ in otlp.named(name) for v in attrs.values()]
    ensure(not any(str(v) == s for v in exported for s in a_values + b_values), "a span or metric attribute holds a tenant, a user, a token or a request text")
