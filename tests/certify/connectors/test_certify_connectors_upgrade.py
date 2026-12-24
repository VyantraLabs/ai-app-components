"""Upgrade: the previous version with its approvals, connections and audit trail in place, then the current one. Same answers,
same audit rows (none lost, none rewritten), and a new request is audited once with the same outcome as before."""
import pytest
from connectors_kit import AUTHORIZE, audit_rows, connector_uri, option, wait_ready

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def shape(r):
    """Status and body; an authorisation URL holds a fresh state every time, so only its presence counts."""
    return r.status_code, ("authorize_url" if "authorize_url" in r.text else r.text)


def probe(api, alice, bob, carol, options):
    uris = [connector_uri(options, option(options, k)) for k in ("connection_id", "other_connection_id")]
    got = {(who, u): shape(api.register(t, u)) for who, t in (("alice", alice), ("bob", bob), ("carol", carol)) for u in uris}
    got["authorize"] = shape(api.call("POST", AUTHORIZE, alice, json={"state": "e30.e30", "code": "c"}))
    return got


def test_connections_approvals_and_audit_survive_an_upgrade(api, routes, alice, bob, carol, options, cfg, upgrade):
    upgrade.prepare_old()   # the hook installs the old version with the connectors configured
    wait_ready(api, cfg.recovery_s)
    start = audit_rows(options)   # not certified without options.audit_rows
    answers_before = probe(api, alice, bob, carol, options)
    rows_before = audit_rows(options)
    added_before = rows_before[len(start):]
    ensure(added_before, "the old version audited none of the probe requests")
    upgrade.upgrade()
    wait_ready(api, cfg.recovery_s)
    ensure(audit_rows(options)[:len(rows_before)] == rows_before, "audit rows were lost or changed by the upgrade")
    answers_after = probe(api, alice, bob, carol, options)
    ensure(answers_after == answers_before, "the routes answer differently after the upgrade")
    added_after = audit_rows(options)[len(rows_before):]
    ensure(added_after == added_before, "the same requests are audited differently after the upgrade (a connection or approval did not survive)")
