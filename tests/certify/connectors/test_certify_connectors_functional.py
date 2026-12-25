"""Functional contract of the connector routes on the job API: POST /v1/connector-authorizations and /v1/sources (connector items).

Success AND error cases. What cannot be reached without a connector upstream the job API can contact (a registration that
succeeds, an authorisation that completes) is reported as not certified, never as passed.
"""
import json

import pytest
from connectors_kit import (
    AUTHORIZE,
    REFUSED_BODY,
    SOURCES,
    classify_registration,
    connector_uri,
    option,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")
GOOD = {"state": "state-value", "code": "code-value-must-not-be-echoed"}


def test_the_job_api_is_ready(api, routes):
    r = api.call("GET", "/readyz")
    ensure(r.status_code == 200, f"/readyz answered {r.status_code}")
    ensure(api.call("GET", "/healthz").status_code == 200, "/healthz is not 200")


@pytest.mark.parametrize("headers", [{}, {"authorization": ""}, {"authorization": "Bearer"}, {"authorization": "Basic YTpi"},
                                     {"authorization": "Bearer not-a-token"}], ids=["none", "empty", "bearer-only", "basic", "unknown"])
def test_every_connector_route_needs_a_signed_in_user(api, routes, headers):
    for method, path in (("POST", AUTHORIZE), ("POST", SOURCES), ("GET", f"{SOURCES}/x"), ("POST", f"{SOURCES}/x/sync"),
                         ("POST", f"{SOURCES}/x/freeze")):
        r = api.call(method, path, headers=headers, json=GOOD)
        ensure(r.status_code == 401, f"{method} {path} answered {r.status_code} without valid credentials, expected 401")
        ensure("not-a-token" not in r.text, "a 401 echoed the presented token")


def test_authorization_route_is_post_only(api, routes, alice):
    for method in ("GET", "PUT", "DELETE"):
        ensure(api.call(method, AUTHORIZE, alice).status_code == 405, f"{method} on the authorisation route is not 405")


BAD_BODIES = {
    "not json": {"content": b"state=a&code=b", "headers": {"content-type": "application/json"}},
    "json array": {"json": [GOOD]},
    "empty object": {"json": {}},
    "no code": {"json": {"state": "s"}},
    "no state": {"json": {"code": "c"}},
    "extra field": {"json": {**GOOD, "tenant_id": "other"}},
    "empty strings": {"json": {"state": "", "code": ""}},
    "numbers": {"json": {"state": 1, "code": 2}},
    "state too long": {"json": {"state": "s" * 4097, "code": "c"}},
    "code too long": {"json": {"state": "s", "code": "c" * 2049}},
    "body over the cap": {"content": json.dumps({"state": "s", "code": "c" * 9000}).encode(), "headers": {"content-type": "application/json"}},
    "unknown state": {"json": GOOD},
    "state shaped like a real one": {"json": {"state": "e30.e30", "code": "c"}},
}


@pytest.mark.parametrize("name", list(BAD_BODIES))
def test_authorization_route_refuses_a_bad_request_with_one_fixed_answer(api, routes, alice, name):
    r = api.call("POST", AUTHORIZE, alice, **BAD_BODIES[name])
    ensure(r.status_code == 400, f"{name}: answered {r.status_code}, expected 400")
    ensure(r.json() == REFUSED_BODY, f"{name}: the answer is not the fixed invalid_authorization body")
    ensure("code-value-must-not-be-echoed" not in r.text, f"{name}: the authorisation code was echoed")


@pytest.mark.parametrize("kind,reason", [("upload", "uploads cannot be registered here"), ("storage", "storage sources have no adapter")])
def test_sources_refuse_kinds_that_are_not_offered(api, routes, alice, kind, reason):
    r = api.call("POST", SOURCES, alice, json={"kind": kind, "uri": "x"})
    ensure(r.status_code == 422 and reason in r.text, f"{kind}: expected 422 naming why, got {r.status_code}")


def test_sources_refuse_modes_and_kinds_the_deployment_does_not_support(api, routes, alice):
    for body, why in (({"kind": "link", "uri": "x", "access_mode": "verify_at_query"}, "verify_at_query is not offered"),
                      ({"kind": "connector", "uri": "x"}, "connector items only support assigned access"),
                      ({"kind": "weird", "uri": "x", "access_mode": "assigned"}, "only links and connector items")):
        r = api.call("POST", SOURCES, alice, json=body)
        ensure(r.status_code == 422 and why in r.text, f"{body['kind']}/{body.get('access_mode', 'mirror')}: expected 422 '{why}', got {r.status_code}")


def test_assigned_access_needs_a_source_administrator(api, routes, bob, options):
    r = api.register(bob, connector_uri(options, option(options, "connection_id")))
    ensure(r.status_code == 422 and "needs a source administrator" in r.text, f"a member registering assigned access got {r.status_code}, expected 422")


@pytest.mark.parametrize("body", [{}, {"uri": ""}, {"uri": "x" * 2049}, {"uri": "x", "unknown": 1}, {"uri": "x", "options": {"max_items": 0}},
                                  {"uri": "x", "options": {"max_items": 501}}, {"uri": "x", "options": {"extra": 1}},
                                  {"uri": "x", "assigned_principals": [""]}, {"uri": "x", "assigned_principals": ["p"] * 101}])
def test_source_body_is_validated(api, routes, alice, body):
    r = api.call("POST", SOURCES, alice, json={"kind": "connector", "access_mode": "assigned", **body})
    ensure(r.status_code == 422, f"{sorted(body)}: expected 422, got {r.status_code}")


def test_a_malformed_connector_uri_is_a_422(api, routes, alice):
    for uri in ("not-a-uri", "connector://conn", "connector://conn/a/b", "connector:///op"):
        r = api.register(alice, uri)
        ensure(r.status_code == 422, f"{uri!r}: expected 422, got {r.status_code}")


def test_an_unknown_source_is_404_on_every_route(api, routes, alice):
    for method, path in (("GET", f"{SOURCES}/no-such-source"), ("POST", f"{SOURCES}/no-such-source/sync"),
                         ("POST", f"{SOURCES}/no-such-source/freeze")):
        r = api.call(method, path, alice)
        ensure(r.status_code == 404 and r.json() == {"detail": "source not found"}, f"{method} {path}: expected the fixed 404, got {r.status_code}")


def test_a_link_needs_a_known_connection_and_a_supported_host(api, routes, alice, options):
    if not options.get("link"):
        raise NotCertifiable("options.link is not configured (link sources are picked by host: SharePoint or Google Drive)")
    for body, why in (({"kind": "link", "uri": options["link"]}, "a link source needs a connection_id"),
                      ({"kind": "link", "uri": options["link"], "connection_id": "no-such-connection"}, "unknown connection"),
                      ({"kind": "link", "uri": "https://example.invalid/x", "connection_id": options["connection_id"]}, "not supported by any connector"),
                      ({"kind": "link", "uri": "http://contoso.sharepoint.com/x", "connection_id": options["connection_id"]}, "invalid link")):
        r = api.call("POST", SOURCES, alice, json=body)
        ensure(r.status_code == 422 and why in r.text, f"{why!r}: expected 422 with that text, got {r.status_code}")


def test_registering_a_connector_item_gives_one_of_the_documented_answers(api, routes, alice, options, record_property):
    r = api.attempt(alice, options, option(options, "connection_id"))
    kind = classify_registration(r)
    ensure(kind != "other", f"registration answered {r.status_code} with a body that is none of the documented ones")
    record_property("note", f"answered {r.status_code} ({kind})")


def test_a_registered_source_can_be_read_synced_frozen_and_registered_again(api, routes, alice, options):
    first = api.attempt(alice, options, option(options, "connection_id"))
    if classify_registration(first) != "registered":
        raise NotCertifiable(f"registration answered {first.status_code}: a success needs a connector upstream the job API can reach "
                             "(https, public address); not reachable here")
    sid = first.json()["source_id"]
    ensure(api.attempt(alice, options, options["connection_id"]).json()["source_id"] == sid, "registering the same item twice made a second source")
    ensure(api.call("GET", f"{SOURCES}/{sid}", alice).json()["source_id"] == sid, "GET did not return the source")
    ensure(api.call("POST", f"{SOURCES}/{sid}/sync", alice).status_code == 202, "sync was not accepted")
    ensure(api.call("POST", f"{SOURCES}/{sid}/freeze", alice).json()["status"] == "frozen", "freeze did not freeze")
    ensure(api.call("POST", f"{SOURCES}/{sid}/sync", alice).status_code == 409, "a frozen source accepted a sync")


def test_a_valid_authorization_completes_with_204(api, routes):
    raise NotCertifiable("completing an authorisation needs an auth_code connector, a writable secret store and a token endpoint the job API "
                         "can reach; the 204 path is exercised only in library tests (tests/services/test_svc_authorization_api.py)")
