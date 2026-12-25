"""Tenant isolation and access rules: what ingest carries from the host onto chunks, and who may see a job."""
import pytest
from sources_kit import (
    A_DOCS,
    B_DOC,
    HIDDEN_FROM_BOB,
    LEAKS,
    VISIBLE_TO_BOB,
    create,
    finished,
    ingest,
    new_key,
    of_doc,
    search,
    submit,
)

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")
ALL_A = " ".join(d.phrase for d in A_DOCS)


def seen(retr, token, query) -> set[str]:
    return {p["citation"]["doc_id"] for p in search(retr, token, query)}


def test_access_rules_from_the_host_decide_who_finds_each_parsed_document(retr, alice, bob, ingested):
    for d in A_DOCS:   # positive control: alice (every group) finds each one, so "bob does not" means the rule, not an empty index
        ensure(of_doc(search(retr, alice, d.phrase), d.doc_id), f"control: alice does not find {d.doc_id!r}")
    for d in VISIBLE_TO_BOB:
        ensure(of_doc(search(retr, bob, d.phrase), d.doc_id), f"bob (eng) does not find {d.doc_id!r} ({d.kind})")
    ensure(HIDDEN_FROM_BOB, "the contract has no document hidden from bob")
    for d in HIDDEN_FROM_BOB:
        ensure(not of_doc(search(retr, bob, d.phrase), d.doc_id), f"bob finds the restricted {d.kind} document {d.doc_id!r}")
        ensure(not of_doc(search(retr, bob, ALL_A), d.doc_id), f"bob finds {d.doc_id!r} through a broad query")


def test_access_is_applied_inside_the_query_not_after_it(retr, alice, bob, ingested):
    d = HIDDEN_FROM_BOB[0]
    ensure(len(search(retr, alice, d.phrase, k=1)) == 1 and search(retr, alice, d.phrase, k=1)[0]["citation"]["doc_id"] == d.doc_id,
           "control: alice's top hit for the restricted phrase is not that document")
    top = search(retr, bob, d.phrase, k=1)
    ensure(len(top) == 1 and top[0]["citation"]["doc_id"] != d.doc_id, "bob's k=1 answer is empty or is the restricted document")


def test_the_other_tenant_finds_nothing_of_the_parsed_content(retr, carol, ingested):
    ensure(of_doc(search(retr, carol, B_DOC.phrase), B_DOC.doc_id), "control: the other tenant does not find its own document")
    found = search(retr, carol, ALL_A)
    ensure(not (seen(retr, carol, ALL_A) - {B_DOC.doc_id}), "the other tenant finds a document id of tenant a")
    ensure("lunch" not in " ".join(p["text"] for p in found).lower(), "the other tenant reads tenant a's 'notes' text under the same document id")
    for d in A_DOCS:
        if d.doc_id != B_DOC.doc_id:   # 'notes' exists in both tenants: its text is checked above
            ensure(not of_doc(search(retr, carol, d.phrase), d.doc_id), f"the other tenant finds {d.doc_id!r}")
            ensure(retr.call("GET", f"/v1/documents/{d.doc_id}/outline", carol).status_code == 404, f"the other tenant reads the outline of {d.doc_id!r}")


def test_the_same_document_id_in_two_tenants_stays_two_documents(retr, alice, ingested):
    ensure(any("lunch" in p["text"] for p in of_doc(search(retr, alice, "The team lunch is on Friday"), "notes")), "control: alice does not read her notes")
    ensure("globex" not in " ".join(p["text"] for p in search(retr, alice, B_DOC.phrase)).lower(), "alice reads the other tenant's text")


def test_ingesting_as_another_tenant_or_user_cannot_widen_or_move_a_document(jobs, retr, alice, bob, carol, ingested):
    st = ingest(jobs, carol, [d.doc_id for d in A_DOCS if d.doc_id not in ("notes",)])   # ids that exist only in tenant a
    ensure(all(i["state"] == "failed" for i in st["items"]) and st["state"] == "failed", "the other tenant ingested a document of tenant a")
    ensure(not (seen(retr, carol, ALL_A) - {B_DOC.doc_id}), "the other tenant can read tenant a's documents after its ingest")
    st = ingest(jobs, bob, [d.doc_id for d in HIDDEN_FROM_BOB])   # a same-tenant user without the group ingests the restricted ones
    ensure(st["state"] == "completed", "control: bob's ingest of the restricted documents did not complete")
    for d in HIDDEN_FROM_BOB:
        ensure(not of_doc(search(retr, bob, d.phrase), d.doc_id), f"{d.doc_id!r} became readable to bob after he ingested it")
        ensure(of_doc(search(retr, alice, d.phrase), d.doc_id), f"control: {d.doc_id!r} is gone for alice after bob's ingest")
        ensure(sorted(p["chunk_id"] for p in search(retr, alice, d.phrase, scope={"doc_ids": [d.doc_id]})) == ingested[("a", d.doc_id)],
               f"{d.doc_id!r}: bob's ingest changed its chunks")


def test_a_job_is_visible_to_its_creator_only(jobs, alice, bob, carol):
    job_id = submit(jobs, alice, ["notes"])
    done = finished(jobs, alice, job_id)
    ensure(done["state"] == "completed", "control: alice's own job is not readable")
    unknown = jobs.call("GET", "/v1/jobs/acme:pack_ingest:never-existed", bob)
    for name, token in (("same-tenant user", bob), ("other tenant", carol)):
        for method, path, body in (("GET", f"/v1/jobs/{job_id}", None), ("POST", f"/v1/jobs/{job_id}/cancel", None),
                                   ("POST", f"/v1/jobs/{job_id}/retry-item", {"item_id": "notes"})):
            r = jobs.call(method, path, token, json=body)
            ensure(r.status_code == 404, f"{name}: {method} on another user's job answered {r.status_code}, expected 404")
            ensure("notes" not in r.text and job_id not in r.text, f"{name}: the refusal body names the job or its items")
        ensure(jobs.call("GET", f"/v1/jobs/{job_id}", token).text == unknown.text, f"{name}: refusal differs from an unknown job's")
    ensure(finished(jobs, alice, job_id) == done, "another user's cancel changed the job")


def test_someone_else_s_idempotency_key_neither_reveals_nor_joins_the_job(jobs, alice, bob, carol):
    key = new_key("shared")
    mine = create(jobs, alice, ["notes"], key).json()["job_id"]
    same_tenant = create(jobs, bob, ["notes"], key)
    ensure(same_tenant.status_code == 409 and mine not in same_tenant.text, f"a same-tenant user reusing the key answered {same_tenant.status_code}, expected 409 without the job id")
    other = create(jobs, carol, ["notes"], key)
    ensure(other.status_code == 202 and other.json()["job_id"] != mine, "another tenant's use of the same key collided with the job")
    ensure(finished(jobs, alice, mine)["state"] == "completed", "alice's job was disturbed")


def test_tenant_and_user_in_the_request_body_are_ignored(jobs, alice):
    plain = create(jobs, alice, ["notes"]).json()["job_id"]
    body = {"type": "pack_ingest", "idempotency_key": new_key(), "inputs": {"doc_ids": ["notes"], "tenant_id": "someone-else", "user_id": "mallory"},
            "session_id": None}
    r = jobs.call("POST", "/v1/jobs", alice, json=body)
    ensure(r.status_code == 202 and r.json()["job_id"].split(":")[0] == plain.split(":")[0], "a tenant_id in the body changed the job's tenant")
    st = finished(jobs, alice, r.json()["job_id"])
    ensure(st["tenant_id"] == finished(jobs, alice, plain)["tenant_id"], "status reports a tenant taken from the body")


def test_error_bodies_carry_no_document_text(jobs, alice, bob, ingested):
    texts = [d.phrase for d in A_DOCS]
    for r in (jobs.call("GET", "/v1/jobs/acme:pack_ingest:nope", bob), jobs.call("POST", "/v1/jobs", alice, json={"type": "x"})):
        ensure(not any(t.lower() in r.text.lower() for t in texts) and not any(w in r.text.lower() for w in LEAKS), "an error body carries document text or internals")
