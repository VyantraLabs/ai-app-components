"""The /v1/sources routes: the refusals and the not-found behaviour. Registering a real link needs a real connector and a
reachable SharePoint or Drive, which a black-box suite cannot supply: those checks are reported 'not certified'. This suite never
writes source rows itself."""
import pytest
from sources_kit import LEAKS

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")
LINK = "https://contoso.sharepoint.com/sites/x/doc.docx"


@pytest.fixture(scope="module")
def routes(jobs, alice):
    r = jobs.call("POST", "/v1/sources", alice, json={"kind": "upload", "uri": "notes"})
    if r.status_code == 404:
        raise NotCertifiable("the job API does not serve /v1/sources here: the routes exist only when connector manifests are configured")
    return jobs


def register(api, token, **body):
    return api.call("POST", "/v1/sources", token, json={"uri": LINK, **body})


@pytest.mark.parametrize("body", [
    {"kind": "upload", "uri": "notes"},
    {"kind": "storage", "uri": "s3://bucket/prefix", "access_mode": "assigned", "assigned_principals": ["group:eng"]},
    {"kind": "link", "access_mode": "verify_at_query", "connection_id": "c"},
    {"kind": "connector", "uri": "connector://c/list", "access_mode": "mirror"},
    {"kind": "link", "uri": "http://contoso.sharepoint.com/x", "connection_id": "c"},
    {"kind": "no-such-kind", "uri": "x"},
    {"kind": "link", "connection_id": "c", "options": {"max_items": 0}},
    {"kind": "link", "connection_id": "c", "options": {"max_items": 501}},
    {"kind": "link", "connection_id": "c", "unknown_field": 1},
    {"kind": "link", "uri": "", "connection_id": "c"},
], ids=["upload", "storage", "verify_at_query", "connector-mirror", "plain-http", "unknown-kind", "max-items-0", "max-items-501", "extra-field", "empty-uri"])
def test_a_refused_registration_is_422_and_says_nothing_internal(routes, alice, body, record_property):
    r = routes.call("POST", "/v1/sources", alice, json={"uri": LINK, **body})
    ensure(r.status_code == 422, f"answered {r.status_code}, expected 422")
    ensure(not any(w in r.text.lower() for w in LEAKS) and alice not in r.text, "the refusal carries internals or the token")


def test_assigned_access_needs_a_source_administrator(routes, bob):
    r = register(routes, bob, kind="link", connection_id="c", access_mode="assigned", assigned_principals=["group:eng"])
    ensure(r.status_code == 422, f"a plain member registering an assigned source answered {r.status_code}, expected 422")


def test_a_host_that_is_not_a_known_connector_or_is_private_is_refused(routes, alice):
    for uri in ("https://127.0.0.1/x", "https://10.0.0.5/x", "https://169.254.169.254/latest", "https://sharepoint.com.evil.example/x", "https://sharepoint.com/x"):
        r = routes.call("POST", "/v1/sources", alice, json={"kind": "link", "uri": uri, "connection_id": "c"})
        ensure(r.status_code in (403, 422), f"{uri.split('/')[2]}: answered {r.status_code}, expected a refusal (403 or 422)")
        ensure(not any(w in r.text.lower() for w in LEAKS), "the refusal carries internals")


def test_routes_need_a_token_and_unknown_sources_are_404(routes, alice, bob, carol):
    for method, path in (("POST", "/v1/sources"), ("GET", "/v1/sources/s1"), ("POST", "/v1/sources/s1/sync"), ("POST", "/v1/sources/s1/freeze")):
        ensure(routes.call(method, path, json={"kind": "link", "uri": LINK} if method == "POST" and path == "/v1/sources" else None).status_code == 401,
               f"{method} {path} without a token is not 401")
    for token in (alice, bob, carol):
        for method, path in (("GET", "/v1/sources/src_unknown"), ("POST", "/v1/sources/src_unknown/sync"), ("POST", "/v1/sources/src_unknown/freeze")):
            ensure(routes.call(method, path, token).status_code == 404, f"{method} {path} for an unknown source is not 404")


def test_sync_freeze_and_isolation_of_a_registered_link_source(routes):
    raise NotCertifiable("needs a link or connector source the deployment can open (a configured, approved connector and a real or fake "
                         "SharePoint/Drive); the API refuses upload sources and public-https-only links, and this suite does not write source rows itself")
