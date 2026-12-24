"""Functional contract: every route of the retrieval API, success and error cases."""
import uuid

import pytest
from retrieval_kit import doc_ids

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("functional")


def test_healthz_is_open_and_ok(api):
    r = api.call("GET", "/healthz")
    ensure(r.status_code == 200 and r.json().get("status") == "ok", f"/healthz answered {r.status_code}")


def test_readyz_reports_every_check_ok(api):
    r = api.call("GET", "/readyz")
    ensure(r.status_code == 200, f"/readyz answered {r.status_code}")
    body = r.json()
    ensure(body.get("status") == "ready" and body.get("checks") and set(body["checks"].values()) == {"ok"}, "/readyz not all checks ok")


def test_search_finds_each_document_by_its_phrase(api, alice, seeded, docs_a):
    for d in docs_a:
        found = api.passages(alice, d.phrase)
        ensure(d.doc_id in doc_ids(found), f"phrase of {d.doc_id!r} not found for the authorised user")


def test_a_passage_has_the_documented_fields(api, alice, seeded, docs_a):
    passage = api.passages(alice, docs_a[0].phrase)[0]
    ensure({"chunk_id", "text", "score", "citation"} <= set(passage) and passage["text"], "passage fields missing")
    ensure(passage["citation"].get("doc_id"), "citation has no doc_id")
    ensure(isinstance(passage["score"], float), "score is not a number")


def test_k_limits_the_result_count(api, alice, seeded, docs_a):
    q = docs_a[0].phrase
    ensure(len(api.passages(alice, q, k=1)) == 1, "k=1 did not return exactly one passage")
    ensure(len(api.passages(alice, q, k=50)) <= 50, "k=50 returned more than 50 passages")


def test_k_defaults_without_being_sent(api, alice, seeded, docs_a):
    r = api.search(alice, docs_a[0].phrase)
    ensure(r.status_code == 200 and 1 <= len(r.json()) <= 8, "default k is not within 1..8")


def test_scope_doc_ids_narrows_the_search(api, alice, seeded, docs_a):
    target = docs_a[0]
    found = api.passages(alice, " ".join(d.phrase for d in docs_a), scope={"doc_ids": [target.doc_id]})
    ensure(found and doc_ids(found) == {target.doc_id}, "scope.doc_ids did not narrow to the one document")


def test_scope_with_an_empty_doc_list_finds_nothing(api, alice, seeded, docs_a):
    ensure(api.passages(alice, docs_a[0].phrase, scope={"doc_ids": []}) == [], "an empty doc_ids scope returned passages")


def test_blank_query_is_an_empty_result_not_an_error(api, alice):
    for query in ("", "   "):
        r = api.search(alice, query)
        ensure(r.status_code == 200 and r.json() == [], f"blank query answered {r.status_code}")


@pytest.mark.parametrize("body", [
    {"k": 0}, {"k": 51}, {"k": "many"}, {"k": 1.5}, {"scope": {"doc_ids": "notes"}}, {"scope": "all"}, {"query": ["a"]}, {"query": None},
], ids=["k0", "k51", "k-string", "k-float", "doc_ids-string", "scope-string", "query-list", "query-null"])
def test_invalid_search_bodies_are_422(api, alice, body):
    r = api.call("POST", "/v1/search", alice, json={"query": "x", **body})
    ensure(r.status_code == 422, f"invalid body answered {r.status_code}, expected 422")


def test_missing_query_and_non_json_are_422(api, alice):
    ensure(api.call("POST", "/v1/search", alice, json={"k": 3}).status_code == 422, "missing query is not 422")
    ensure(api.call("POST", "/v1/search", alice, content=b"not json", headers={"content-type": "application/json"}).status_code == 422,
           "a non-JSON body is not 422")


def test_wrong_method_and_unknown_path(api, alice):
    ensure(api.call("GET", "/v1/search", alice).status_code == 405, "GET /v1/search is not 405")
    ensure(api.call("GET", "/v1/nothing-here", alice).status_code == 404, "unknown path is not 404")


def test_outline_lists_the_sections_of_a_document(api, alice, seeded, docs_a):
    r = api.call("GET", f"/v1/documents/{docs_a[0].doc_id}/outline", alice)
    ensure(r.status_code == 200, f"outline answered {r.status_code}")
    sections = r.json()
    ensure(sections and all({"section_id", "title", "level", "heading_path"} <= set(s) for s in sections), "outline items lack documented fields")


def test_outline_of_an_unknown_document_is_404(api, alice):
    r = api.call("GET", f"/v1/documents/no-such-{uuid.uuid4().hex}/outline", alice)
    ensure(r.status_code == 404, f"unknown document answered {r.status_code}, expected 404")


@pytest.mark.parametrize("path", ["/v1/search", "/v1/documents/x/outline"])
@pytest.mark.parametrize("auth", [None, "", "Bearer", "Basic YWxpY2U6eA==", "Bearer not-a-real-token"],
                         ids=["none", "empty", "bearer-only", "basic-scheme", "unknown-token"])
def test_missing_or_bad_credentials_are_401(api, path, auth):
    headers = {} if auth is None else {"authorization": auth}
    method, kw = ("POST", {"json": {"query": "x"}}) if path == "/v1/search" else ("GET", {})
    r = api.call(method, path, headers=headers, **kw)
    ensure(r.status_code == 401, f"{auth!r} answered {r.status_code}, expected 401")
    ensure("not-a-real-token" not in r.text, "the 401 body echoes the token")


def test_a_valid_correlation_id_is_accepted_and_a_malformed_one_is_422(api, alice):
    ok = api.call("POST", "/v1/search", alice, json={"query": "x"}, headers={"X-Correlation-Id": "certify-1:abc"})
    ensure(ok.status_code == 200, f"valid correlation id answered {ok.status_code}")
    bad = api.call("POST", "/v1/search", alice, json={"query": "x"}, headers={"X-Correlation-Id": "has space!"})
    ensure(bad.status_code == 422, f"malformed correlation id answered {bad.status_code}, expected 422")


def test_search_results_carry_no_duplicate_chunks(api, alice, seeded, docs_a):
    found = api.passages(alice, " ".join(d.phrase for d in docs_a))
    ensure(len({p["chunk_id"] for p in found}) == len(found), "the same chunk appears twice in one result")
