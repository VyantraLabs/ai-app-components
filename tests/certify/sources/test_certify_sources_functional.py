"""Functional contract: the job API's pack_ingest job (every route, success and error), and what parsing produced, read through search."""
import pytest
from sources_kit import (
    A_DOCS,
    DOCS,
    HOSTILE,
    LEAKS,
    create,
    finished,
    ingest,
    items,
    new_key,
    of_doc,
    search,
    submit,
)

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("functional")


def test_both_apis_are_alive_and_ready(jobs, retr):
    for name, api in (("job API", jobs), ("retrieval API", retr)):
        ensure(api.call("GET", "/healthz").status_code == 200, f"{name} /healthz is not 200")
        r = api.call("GET", "/readyz")
        body = r.json()
        ensure(r.status_code == 200 and body.get("checks") and set(body["checks"].values()) == {"ok"}, f"{name} /readyz not all checks ok")


def test_a_job_is_accepted_and_runs_to_completed(jobs, alice, record_property):
    r = create(jobs, alice, ["notes"])
    ensure(r.status_code == 202, f"POST /v1/jobs answered {r.status_code}, expected 202")
    body = r.json()
    ensure({"job_id", "type", "status_url", "events_job_id"} <= set(body) and body["type"] == "pack_ingest", "accepted body lacks documented fields")
    ensure(body["status_url"] == f"/v1/jobs/{body['job_id']}", "status_url does not point at the job")
    st = finished(jobs, alice, body["job_id"])
    ensure(st["state"] == "completed" and st["percent"] == 100 and st["type"] == "pack_ingest", "the job did not complete at 100 percent")
    ensure(set(items(st)) == {"notes"} and items(st)["notes"]["state"] == "done" and items(st)["notes"]["error"] is None, "the item is not done")
    ensure(st["job_id"] == body["job_id"] and st["tenant_id"], "status lacks job_id or tenant_id")


def test_the_same_idempotency_key_is_the_same_job(jobs, alice):
    key = new_key("idem")
    first, again = create(jobs, alice, ["notes"], key), create(jobs, alice, ["notes"], key)
    ensure(first.status_code == again.status_code == 202, "a repeated key was not accepted")
    ensure(first.json()["job_id"] == again.json()["job_id"], "a repeated key started a second job")
    st = finished(jobs, alice, first.json()["job_id"])
    ensure(st["state"] == "completed" and len(st["items"]) == 1, "the repeated key did not give exactly one finished item")


@pytest.mark.parametrize("body", [
    {"type": "no_such_job", "idempotency_key": "k1", "inputs": {}},
    {"type": "pack_ingest", "idempotency_key": "has space", "inputs": {"doc_ids": ["notes"]}},
    {"type": "pack_ingest", "idempotency_key": "x" * 129, "inputs": {"doc_ids": ["notes"]}},
    {"type": "pack_ingest", "idempotency_key": "k2", "inputs": {}},
    {"type": "pack_ingest", "idempotency_key": "k3", "inputs": {"doc_ids": "notes"}},
    {"type": "pack_ingest", "idempotency_key": "k4", "inputs": {"doc_ids": [1, 2]}},
    {"type": "pack_ingest", "inputs": {"doc_ids": ["notes"]}},
    {"idempotency_key": "k5", "inputs": {}},
    {},
], ids=["unknown-type", "key-with-space", "key-too-long", "no-doc-ids", "doc-ids-string", "doc-ids-numbers", "no-key", "no-type", "empty"])
def test_a_malformed_job_request_is_422(jobs, alice, body):
    r = jobs.call("POST", "/v1/jobs", alice, json=body)
    ensure(r.status_code == 422, f"answered {r.status_code}, expected 422")
    ensure(alice not in r.text, "the error body echoes the token")


def test_a_body_that_is_not_json_is_422(jobs, alice):
    r = jobs.call("POST", "/v1/jobs", alice, content=b"not json", headers={"content-type": "application/json"})
    ensure(r.status_code == 422, f"answered {r.status_code}, expected 422")


@pytest.mark.parametrize("header", [None, "", "Bearer", "Bearer ", "Basic abc", "Bearer not-a-real-token"])
def test_a_missing_or_wrong_token_is_401_and_not_echoed(jobs, header):
    headers = {"content-type": "application/json"} | ({} if header is None else {"authorization": header})
    for method, path in (("POST", "/v1/jobs"), ("GET", "/v1/jobs/x:pack_ingest:y"), ("POST", "/v1/jobs/x:pack_ingest:y/cancel")):
        r = jobs.call(method, path, headers=headers, json={"type": "pack_ingest", "idempotency_key": "k", "inputs": {"doc_ids": ["notes"]}} if method == "POST" else None)
        ensure(r.status_code == 401, f"{method} {path} with header {header!r} answered {r.status_code}, expected 401")
        ensure("not-a-real-token" not in r.text, "the 401 body echoes the token")


def test_unknown_routes_and_methods(jobs, alice):
    ensure(jobs.call("GET", "/v1/nothing", alice).status_code == 404, "unknown route is not 404")
    ensure(jobs.call("PUT", "/v1/jobs", alice, json={}).status_code == 405, "PUT /v1/jobs is not 405")
    ensure(jobs.call("DELETE", "/v1/jobs/x:pack_ingest:y", alice).status_code == 405, "DELETE of a job is not 405")


def test_an_unknown_job_is_404_on_every_job_route(jobs, alice):
    job = "nobody:pack_ingest:never-existed"
    for method, path, body in (("GET", f"/v1/jobs/{job}", None), ("POST", f"/v1/jobs/{job}/cancel", None),
                               ("POST", f"/v1/jobs/{job}/retry-item", {"item_id": "x"})):
        ensure(jobs.call(method, path, alice, json=body).status_code == 404, f"{method} {path} for an unknown job is not 404")


def test_retry_item_is_refused_for_a_pack_ingest_job(jobs, alice):
    job_id = submit(jobs, alice, ["notes"])
    finished(jobs, alice, job_id)
    r = jobs.call("POST", f"/v1/jobs/{job_id}/retry-item", alice, json={"item_id": "notes"})
    ensure(r.status_code == 409, f"retry-item on a pack_ingest job answered {r.status_code}, expected 409")
    ensure(jobs.call("POST", f"/v1/jobs/{job_id}/retry-item", alice, json={}).status_code == 422, "retry-item without item_id is not 422")


def test_cancelling_a_running_job_ends_it_cancelled_without_a_stuck_item(jobs, alice):
    job_id = submit(jobs, alice, [d.doc_id for d in A_DOCS])
    r = jobs.call("POST", f"/v1/jobs/{job_id}/cancel", alice)
    ensure(r.status_code == 202 and r.json().get("requested") == "cancel", f"cancel answered {r.status_code}, expected 202")
    st = finished(jobs, alice, job_id)
    ensure(st["state"] == "cancelled", f"a job cancelled right after creation ended {st['state']}")
    ensure(not [i for i in st["items"] if i["state"] == "running"], "an item is still running in a cancelled job")


def test_a_correlation_id_header_is_validated(jobs, alice):
    ok = jobs.call(
        "POST", "/v1/jobs", alice, headers={"X-Correlation-Id": "certify-1:abc"},
        json={"type": "pack_ingest", "idempotency_key": new_key(), "inputs": {"doc_ids": ["notes"]}})
    ensure(ok.status_code == 202, f"a valid correlation id answered {ok.status_code}")
    bad = jobs.call("POST", "/v1/jobs", alice, headers={"X-Correlation-Id": "has space!"},
                    json={"type": "pack_ingest", "idempotency_key": new_key(), "inputs": {"doc_ids": ["notes"]}})
    ensure(bad.status_code == 422, f"a malformed correlation id answered {bad.status_code}, expected 422")


# ------------------------------------------------------------------ what parsing produced, read through retrieval search

def test_every_format_is_parsed_and_searchable(retr, alice, ingested):
    for d in A_DOCS:
        ensure(of_doc(search(retr, alice, d.phrase), d.doc_id), f"{d.kind} document {d.doc_id!r}: its phrase is not found after ingest")


def test_a_text_pdf_keeps_page_anchors_and_headings(retr, bob, ingested):
    p1 = of_doc(search(retr, bob, "Quarterly harbour inspection east pier"), "memo")
    p2 = of_doc(search(retr, bob, "crane certificate expires November"), "memo")
    ensure(any("harbour inspection" in p["text"] and p["citation"]["page"] == 1 for p in p1), "page 1 text has no page anchor 1")
    ensure(any("crane certificate" in p["text"] and p["citation"]["page"] == 2 for p in p2), "page 2 text has no page anchor 2")
    ensure(any(p["citation"]["heading_path"] for p in p1 + p2), "no section of the PDF has a heading path")


def test_a_scanned_pdf_is_read_by_ocr(retr, alice, ingested):
    d = next(d for d in DOCS if d.doc_id == "scan")
    found = of_doc(search(retr, alice, d.phrase), "scan")
    ensure(any("lamp" in p["text"].lower() for p in found), "the text that exists only as pixels was not recovered")


def test_docx_and_pptx_text_and_outline(retr, alice, ingested):
    ensure(any("third quarter" in p["text"] for p in of_doc(search(retr, alice, "Revenue grew third quarter"), "board")), "docx text missing")
    ensure(any("stub host" in p["text"] for p in of_doc(search(retr, alice, "Ship the stub host"), "roadmap")), "pptx text missing")
    for doc_id in ("board", "roadmap", "memo"):
        r = retr.call("GET", f"/v1/documents/{doc_id}/outline", alice)
        ensure(r.status_code == 200 and r.json(), f"outline of the parsed {doc_id!r} is not served")


def test_re_ingesting_documents_creates_no_duplicate_chunks(jobs, retr, alice, ingested):
    before = {k: v for k, v in ingested.items() if k[0] == "a"}
    st = ingest(jobs, alice, [d.doc_id for d in A_DOCS])
    ensure(st["state"] == "completed", f"the second ingest ended {st['state']}")
    for d in A_DOCS:
        now = sorted(p["chunk_id"] for p in search(retr, alice, d.phrase, scope={"doc_ids": [d.doc_id]}))
        ensure(now == before[("a", d.doc_id)], f"{d.doc_id!r}: chunk ids changed or multiplied on re-ingest")
        ensure(len(set(now)) == len(now), f"{d.doc_id!r}: duplicate chunk ids")


def test_a_hostile_document_fails_with_its_error_class_and_the_next_one_still_parses(jobs, retr, alice, ingested):
    st = ingest(jobs, alice, [HOSTILE, "notes", "roadmap"])
    got = items(st)
    ensure(got[HOSTILE]["state"] == "failed" and "ParseLimitExceeded" in (got[HOSTILE]["error"] or ""), "the hostile item did not fail with ParseLimitExceeded")
    ensure(got["notes"]["state"] == "done" and got["roadmap"]["state"] == "done", "the documents next to the hostile one did not finish")
    ensure(st["state"] == "completed_with_gaps", f"job state {st['state']}, expected completed_with_gaps")
    ensure(not any(w in (got[HOSTILE]["error"] or "").lower() for w in LEAKS), "the item error carries internals")
    ensure(retr.call("GET", f"/v1/documents/{HOSTILE}/outline", alice).status_code == 404, "the rejected document has an outline")
    after = ingest(jobs, alice, ["board"])
    ensure(after["state"] == "completed", "a document after the hostile one did not parse")


def test_an_unknown_document_fails_only_its_own_item(jobs, alice, ingested):
    st = ingest(jobs, alice, ["no-such-doc", "notes"])
    got = items(st)
    ensure(got["no-such-doc"]["state"] == "failed" and got["notes"]["state"] == "done" and st["state"] == "completed_with_gaps",
           "an unknown document did not fail alone")
    ensure("://" not in (got["no-such-doc"]["error"] or ""), "the item error carries a URL")


def test_a_job_whose_every_item_fails_is_failed(jobs, alice):
    st = ingest(jobs, alice, ["no-such-doc", "also-missing"])
    ensure(st["state"] == "failed" and all(i["state"] == "failed" for i in st["items"]), f"state {st['state']}, expected failed")
