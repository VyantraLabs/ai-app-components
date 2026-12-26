"""A tenant's audit consumer receives that tenant's events and nothing of another tenant's actions."""
import pytest
from obs_kit import new_ids, parse_event, tenant_audit, watch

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
