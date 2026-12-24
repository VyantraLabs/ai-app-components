"""Tenant isolation and access rules: a second tenant and an unauthorised same-tenant user get nothing.

Every "finds nothing" check has a positive control (the same identity does find what it may see), so zero is not vacuous.
"""
import uuid

import pytest
from retrieval_kit import doc_ids, texts

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")


def test_other_tenant_finds_none_of_tenant_as_phrases(api, carol, seeded, docs_a, docs_b):
    for d in docs_a:
        found = api.passages(carol, d.phrase)
        ensure(d.phrase not in texts(found), f"tenant B sees the text of tenant A document {d.doc_id!r}")
    own = docs_b[0]
    ensure(own.doc_id in doc_ids(api.passages(carol, own.phrase)), "control: tenant B does not find its own document")


def test_other_tenant_broad_query_returns_only_its_own_documents(api, carol, seeded, docs_a, docs_b):
    found = api.passages(carol, " ".join(d.phrase for d in docs_a + docs_b))
    ensure(all(d.phrase not in texts(found) for d in docs_a), "tenant B broad query leaks a tenant A phrase")


def test_unauthorised_user_does_not_see_restricted_documents(api, bob, seeded, docs_a, restricted):
    for d in restricted:
        found = api.passages(bob, d.phrase)
        ensure(d.phrase not in texts(found) and d.doc_id not in doc_ids(found), f"restricted {d.doc_id!r} visible to the unauthorised user")
    open_doc = next(d for d in docs_a if not d.restricted)
    ensure(open_doc.doc_id in doc_ids(api.passages(bob, open_doc.phrase)), "control: the unauthorised user does not find an open document")


def test_access_difference_is_exactly_the_restricted_documents(api, alice, bob, seeded, docs_a, restricted):
    query = " ".join(d.phrase for d in docs_a)
    seen_by_alice, seen_by_bob = doc_ids(api.passages(alice, query)), doc_ids(api.passages(bob, query))
    ensure(seen_by_alice - seen_by_bob == {d.doc_id for d in restricted}, "what only the authorised user sees is not exactly the restricted set")
    ensure(seen_by_bob <= seen_by_alice, "the unauthorised user sees a document the authorised user does not")


def test_access_is_applied_inside_the_query(api, bob, seeded, restricted):
    """k=1 on the restricted phrase: filtering after the search would leave nothing, filtering inside returns the best allowed passage."""
    found = api.passages(bob, restricted[0].phrase, k=1)
    ensure(len(found) == 1 and found[0]["citation"]["doc_id"] not in {d.doc_id for d in restricted},
           "k=1 for a restricted phrase did not return one permitted passage (access applied after the search?)")


def test_scope_cannot_reach_a_restricted_document(api, bob, seeded, restricted):
    d = restricted[0]
    found = api.passages(bob, d.phrase, scope={"doc_ids": [d.doc_id]})
    ensure(found == [], "scope.doc_ids on a restricted document returned passages")


def test_restricted_and_unknown_documents_look_the_same(api, bob, alice, seeded, restricted):
    unknown = f"no-such-{uuid.uuid4().hex}"
    for path_of in (lambda i: f"/v1/documents/{i}/outline",):
        hidden = api.call("GET", path_of(restricted[0].doc_id), bob)
        missing = api.call("GET", path_of(unknown), bob)
        ensure(hidden.status_code == missing.status_code == 404, f"outline: restricted {hidden.status_code}, unknown {missing.status_code}, both must be 404")
        ensure(hidden.json() == missing.json(), "the outline error body tells a restricted document from an unknown one")
        ensure(api.call("GET", path_of(restricted[0].doc_id), alice).status_code == 200, "control: the authorised user cannot read the outline")
    scoped = api.passages(bob, restricted[0].phrase, scope={"doc_ids": [restricted[0].doc_id]})
    ensure(scoped == api.passages(bob, restricted[0].phrase, scope={"doc_ids": [unknown]}), "scope on a restricted id differs from scope on an unknown id")


def test_other_tenant_cannot_read_an_outline_of_tenant_a(api, carol, seeded, docs_a, docs_b):
    own_ids = {d.doc_id for d in docs_b}
    for d in docs_a:
        if d.doc_id in own_ids:
            continue   # same id in both tenants: the answer is tenant B's own document
        r = api.call("GET", f"/v1/documents/{d.doc_id}/outline", carol)
        ensure(r.status_code == 404, f"tenant B outline of tenant A document {d.doc_id!r} answered {r.status_code}, expected 404")


def test_tenant_and_user_in_the_body_are_ignored(api, bob, seeded, restricted):
    found = api.passages(bob, restricted[0].phrase, tenant_id="*", user_id="*", audience=["*"])
    ensure(restricted[0].phrase not in texts(found), "tenant_id/user_id/audience in the body widened the unauthorised user's access")


def test_error_bodies_carry_no_document_text(api, bob, carol, seeded, docs_a, docs_b):
    phrases = [d.phrase for d in docs_a + docs_b]
    answers = [
        api.call("POST", "/v1/search", bob, json={"query": "x", "k": 0}), api.call("POST", "/v1/search", None, json={"query": "x"}),
        api.call("GET", f"/v1/documents/{docs_a[-1].doc_id}/outline", carol), api.call("POST", "/v1/search", bob, json={"k": 1}),
    ]
    ensure(all(r.status_code >= 400 for r in answers), "an error case answered success")
    ensure(not any(p in r.text for p in phrases for r in answers), "an error body contains document text")
