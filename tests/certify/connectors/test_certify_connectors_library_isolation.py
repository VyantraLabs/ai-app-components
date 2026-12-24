"""LIBRARY MODE (`--connector-module`): tenant and credential isolation of an adopter's connector inside the harness.

Names start with test_library_. Every 'refused' check has a positive control (the allowed call on the same connection works).
"""
import logging
import traceback

import pytest
from connectors_kit import BODY_MARKER, needs_credentials

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")


def test_library_a_tenant_cannot_use_another_tenants_connection_and_cannot_tell_it_exists(connector_module, make_rig):
    from aiplane.connectors.contracts import ConnectorDenied

    rig = make_rig()
    rig.go("a")
    rig.go("b")   # controls: each tenant uses its own connection
    ensure(len(rig.transport.seen) == 2, "control: the tenants' own calls did not both reach the upstream")
    before = len(rig.transport.seen)
    foreign = rig.fails("a", connection="conn-b")
    unknown = rig.fails("a", connection="conn-nobody")
    ensure(isinstance(foreign, ConnectorDenied) and isinstance(unknown, ConnectorDenied), "a foreign or unknown connection was not denied")
    ensure(str(foreign) == str(unknown), "the denial message tells a foreign connection from an unknown one")
    ensure(len(rig.transport.seen) == before, "a denied cross-tenant call reached the upstream")
    last = rig.audit.records[-2:]
    ensure([(r.tenant_id, r.detail) for r in last] == [("tenant-a", "connection_not_found")] * 2,
           "the cross-tenant attempt was not audited under the caller's own tenant with the same reason as an unknown id")
    ensure(all(r.tenant_id == "tenant-a" for r in rig.audit.records[:1]) and rig.audit.records[1].tenant_id == "tenant-b", "audit records are not scoped to the calling tenant")


def test_library_each_callers_credential_goes_only_in_their_own_calls_and_only_in_the_authorization_header(connector_module, make_rig):
    rig = make_rig()
    needs_credentials(rig)
    for tenant, user in (("a", "u1"), ("a", "u2"), ("b", "u1")):
        rig.go(tenant, user=user)
    sent = [s[1] for s in rig.transport.seen]
    want = [f"Bearer cred-tenant-{t}-{u}-8c1f" for t, u in (("a", "u1"), ("a", "u2"), ("b", "u1"))]
    ensure(sent == want, "a call did not carry exactly its own caller's credential")
    creds = list(rig.credentials.values())
    ensure(len(set(creds)) == 3, "control: the broker did not issue distinct credentials")
    for _host, _auth, url, body in rig.transport.seen:
        ensure(not any(c in url or c.encode() in body for c in creds), "a credential was sent in the URL or the request body")
    ensure({h for h, *_ in rig.transport.seen} <= set(rig.manifest.allowed_hosts), "a request went to a host outside allowed_hosts")


def test_library_roles_gate_a_connection_inside_a_tenant(connector_module, make_rig):
    from aiplane.connectors.contracts import ConnectorDenied

    rig = make_rig()
    ensure(isinstance(rig.fails("a", roles=["somebody-else"]), ConnectorDenied), "a caller without an allowed role was not denied")
    ensure(not rig.transport.seen, "the denied caller's request reached the upstream")
    rig.go("a")   # control: the role that is allowed
    ensure(len(rig.transport.seen) == 1, "control: the allowed role did not reach the upstream")


def test_library_credentials_never_reach_results_audit_exceptions_or_logs(connector_module, make_rig, caplog):
    rig = make_rig(threshold=100)
    needs_credentials(rig)
    caplog.set_level(logging.DEBUG)
    out, problems = [], []
    result = rig.go("a")
    out.append(result.model_dump_json(exclude={"content"}) + repr(result.content))
    for mode in ("401", "500", "timeout", "network"):
        rig.transport.mode = mode
        exc = rig.fails("a")
        ensure(exc is not None, f"{mode}: no exception")
        out.append(repr(exc) + str(exc) + "".join(traceback.format_exception(exc)))
    for kw in ({"connection": "conn-b"}, {"roles": ["x"]}, {"op": "nope"}, {"args": {"bad": 1}}):
        exc = rig.fails("a", **kw)
        out.append(repr(exc) + str(exc))
    out.append("".join(r.model_dump_json() for r in rig.audit.records))
    out.append(caplog.text)
    blob = "\n".join(out)
    secrets = [*rig.credentials.values(), "user-token-a-u1", BODY_MARKER]
    for s in secrets:
        if s in blob:
            problems.append("credential, user token or upstream body")
    ensure(not problems, "found in results, exceptions, audit records or logs: " + ", ".join(sorted(set(problems))))
    ensure(len(rig.audit.records) == 9, f"expected one audit record per call (9), got {len(rig.audit.records)}")
