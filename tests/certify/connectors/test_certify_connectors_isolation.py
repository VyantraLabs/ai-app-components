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
    is_admin_refusal,
    option,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("isolation")
UNKNOWN = "connection-that-does-not-exist"


def answer(r) -> tuple[int, str]:
    return r.status_code, json.dumps(r.json(), sort_keys=True)


def test_another_tenants_connection_looks_exactly_like_one_that_does_not_exist(api, routes, carol, alice, options, record_property):
    mine = option(options, "connection_id")   # tenant A's
    foreign, unknown = api.attempt(carol, options, mine), api.attempt(carol, options, UNKNOWN)
    if is_admin_refusal(foreign):
        raise NotCertifiable("tenant B has no source administrator, so connector items cannot reach its connections: set options.link")
    ensure(answer(foreign) == answer(unknown), "tenant B can tell tenant A's connection id from an unknown one")
    control = api.attempt(alice, options, mine)   # positive control: the owner is not answered as 'not found'
    ensure(classify_registration(control) in ("registered", "refused"), f"the owner's request answered {control.status_code} with an undocumented body")
    if answer(control) != answer(unknown):
        record_property("note", f"tenant B: {foreign.status_code} like an unknown id; the owner: {control.status_code}")
        return
    if "audit_rows" not in options:
        raise NotCertifiable("no positive control: the owner's answer equals the not-found answer and options.audit_rows is not configured")
    before = audit_rows(options)
    api.attempt(alice, options, mine)
    owner = audit_rows(options)[len(before):]
    ensure(len(owner) == 1 and owner[0][:3] == ("acme", "alice", mine) and owner[0][5] != "connection_not_found",
           "the owner's own request was audited as 'connection not found': the control does not discriminate")
    before = audit_rows(options)
    api.attempt(carol, options, mine)
    other = audit_rows(options)[len(before):]
    ensure(len(other) == 1 and other[0][5] == "connection_not_found" and other[0][0] == "globex",
           "tenant B's request for tenant A's connection was not recorded as 'connection not found' under tenant B")
    record_property("note", "same answer; the audit shows the owner admitted and tenant B refused as connection_not_found under its own tenant")


def test_the_other_tenant_can_use_its_own_connection(api, routes, carol, options):
    r = api.attempt(carol, options, option(options, "other_connection_id"))
    if is_admin_refusal(r):
        raise NotCertifiable("tenant B has no source administrator, so connector items cannot reach its connections: set options.link")
    ensure(classify_registration(r) in ("registered", "refused"), f"tenant B's own connection answered {r.status_code} with an undocumented body")
    ensure(answer(r) != answer(api.attempt(carol, options, UNKNOWN)) or "audit_rows" in options,
           "tenant B's own connection is answered like an unknown one: its connection is not usable")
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
    r = api.attempt(alice, options, option(options, "connection_id"))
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
            seen.append(api.attempt(token, options, conn))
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
        api.attempt(token, options, option(options, "connection_id"))
        api.call("POST", AUTHORIZE, token, json={"state": "e30.e30", "code": "code-in-a-log?"})
    text = chaos.logs("connectors")
    ensure(text.strip(), "the pod logs are empty: nothing was searched")
    for s in secrets:
        ensure(s not in text, "a pod log line carried a credential or token")
    ensure("code-in-a-log?" not in text, "a pod log line carried an authorisation code")
