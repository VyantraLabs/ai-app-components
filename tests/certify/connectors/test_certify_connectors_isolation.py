"""Tenant isolation and access rules on the connector routes, and credentials staying out of responses and logs.

Every 'gets nothing' check has a positive control: the same request, from the party that is allowed, behaves differently.
"""
import base64
import json

import pytest
from connectors_kit import (
    AUTHORIZE,
    REFUSED_BODY,
    SOURCES,
    audit_rows,
    classify_registration,
    connector_uri,
    option,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("isolation")
UNKNOWN = "connection-that-does-not-exist"


def answer(r) -> tuple[int, str]:
    return r.status_code, json.dumps(r.json(), sort_keys=True)


def test_another_tenants_connection_looks_exactly_like_one_that_does_not_exist(api, routes, carol, alice, options, record_property):
    mine = option(options, "connection_id")   # tenant A's
    foreign, unknown = api.register(carol, connector_uri(options, mine)), api.register(carol, connector_uri(options, UNKNOWN))
    ensure(answer(foreign) == answer(unknown), "tenant B can tell tenant A's connection id from an unknown one")
    ensure(classify_registration(foreign) == "refused", f"tenant B's attempt answered {foreign.status_code}, expected the documented 403")
    # positive control: the party that owns the connection is not answered as 'not found'
    if "audit_rows" in options:
        before = audit_rows(options)
        control = api.register(alice, connector_uri(options, mine))
        new = audit_rows(options)[len(before):]
        ensure(len(new) == 1 and new[0][:3] == ("acme", "alice", mine) and new[0][5] != "connection_not_found",
               "the owner's own request was audited as 'connection not found': the control does not discriminate")
        before = audit_rows(options)
        api.register(carol, connector_uri(options, mine))
        denied = audit_rows(options)[len(before):]
        ensure(len(denied) == 1 and denied[0][5] == "connection_not_found" and denied[0][0] == "globex",
               "tenant B's request for tenant A's connection was not recorded as 'connection not found' under tenant B")
        record_property("note", f"owner's call {control.status_code}; tenant B's call refused as connection_not_found, audited under its own tenant")
    elif classify_registration(api.register(alice, connector_uri(options, mine))) == "registered":
        record_property("note", "the owner registers the item; the other tenant gets the not-found answer")
    else:
        raise NotCertifiable("no positive control: the upstream is unreachable and options.audit_rows is not configured, so the owner's "
                             "request cannot be told apart from the refused one")


def test_the_other_tenant_can_use_its_own_connection(api, routes, carol, options):
    r = api.register(carol, connector_uri(options, option(options, "other_connection_id")))
    ensure(classify_registration(r) in ("registered", "refused"), f"tenant B's own connection answered {r.status_code} with an undocumented body")
    if "audit_rows" not in options and classify_registration(r) != "registered":
        raise NotCertifiable("cannot tell the connection was admitted: upstream unreachable and options.audit_rows not configured")
    if "audit_rows" in options:
        rows = [x for x in audit_rows(options) if x[0] == "globex" and x[2] == options["other_connection_id"]]
        ensure(rows and rows[-1][5] != "connection_not_found", "tenant B's own connection was refused as not found")


def test_a_member_is_refused_assigned_access_before_any_connector_call(api, routes, bob, alice, options):
    if "audit_rows" not in options:
        raise NotCertifiable("options.audit_rows is not configured: cannot show that no connector call happened")
    uri = connector_uri(options, option(options, "connection_id"))
    before = audit_rows(options)
    ensure(api.register(bob, uri).status_code == 422, "the same-tenant member was not refused")
    ensure(audit_rows(options) == before, "the refused member's request still produced a connector call")
    api.register(alice, uri)   # positive control: the administrator's request does reach the connector
    ensure(len(audit_rows(options)) == len(before) + 1, "the control request left no audit row")


def test_sources_are_visible_to_their_owner_only(api, routes, alice, bob, carol, options):
    r = api.register(alice, connector_uri(options, option(options, "connection_id")))
    if classify_registration(r) != "registered":
        raise NotCertifiable(f"no source to look for: registration answered {r.status_code} (needs a reachable upstream)")
    sid = r.json()["source_id"]
    ensure(api.call("GET", f"{SOURCES}/{sid}", alice).status_code == 200, "control: the owner cannot read the source")   # positive control
    for who, token in (("same-tenant member", bob), ("other tenant", carol)):
        for method, path in (("GET", sid), ("POST", f"{sid}/sync"), ("POST", f"{sid}/freeze")):
            got = api.call(method, f"{SOURCES}/{path}", token)
            ensure(got.status_code == 404 and got.json() == {"detail": "source not found"},
                   f"{who}: {method} on someone else's source answered {got.status_code}, expected the same 404 as an unknown id")


def test_a_state_issued_to_someone_else_is_refused_like_garbage(api, routes, alice, bob, carol):
    forged = base64.urlsafe_b64encode(json.dumps({"t": "acme", "c": "x", "u": "alice", "n": "n", "e": 9e12}).encode()).decode().rstrip("=") + ".AAAA"
    body = {"state": forged, "code": "c"}
    garbage = api.call("POST", AUTHORIZE, alice, json={"state": "garbage", "code": "c"})
    ensure(garbage.status_code == 400 and garbage.json() == REFUSED_BODY, "control: garbage was not refused with the fixed answer")
    for who, token in (("same-tenant member", bob), ("other tenant", carol), ("the named user, unsigned", alice)):
        got = api.call("POST", AUTHORIZE, token, json=body)
        ensure(got.status_code == 400 and got.json() == REFUSED_BODY, f"{who}: a forged state was not refused with the fixed answer")


def test_credentials_and_tokens_never_appear_in_any_response(api, routes, alice, bob, carol, options, cfg):
    secrets = [*cfg.secrets(), *options.get("secrets", [])]
    if not options.get("secrets"):
        raise NotCertifiable("options.secrets is empty: give the upstream credentials the suite must never see")
    seen = []
    for token in (alice, bob, carol, "unknown"):
        for conn in (option(options, "connection_id"), option(options, "other_connection_id"), UNKNOWN):
            seen.append(api.register(token, connector_uri(options, conn)))
        seen.append(api.call("POST", AUTHORIZE, token, json={"state": "e30.e30", "code": "c"}))
        seen.append(api.call("GET", f"{SOURCES}/x", token))
    for r in seen:
        blob = r.text + json.dumps(dict(r.headers))
        for s in secrets:
            ensure(s not in blob, "a response carried a credential or token")
    ensure(len(seen) >= 20, "too few responses collected")


def test_credentials_and_tokens_never_appear_in_the_pod_logs(api, routes, alice, bob, carol, options, cfg, chaos):
    secrets = [*cfg.secrets(), *options.get("secrets", [])]
    if not options.get("secrets"):
        raise NotCertifiable("options.secrets is empty: give the upstream credentials the suite must never see")
    for token in (alice, bob):   # make the service log: admitted calls, refusals, an upstream failure
        api.register(token, connector_uri(options, option(options, "connection_id")))
        api.call("POST", AUTHORIZE, token, json={"state": "e30.e30", "code": "code-in-a-log?"})
    text = chaos.logs("connectors")
    ensure(text.strip(), "the pod logs are empty: nothing was searched")
    for s in secrets:
        ensure(s not in text, "a pod log line carried a credential or token")
    ensure("code-in-a-log?" not in text, "a pod log line carried an authorisation code")
