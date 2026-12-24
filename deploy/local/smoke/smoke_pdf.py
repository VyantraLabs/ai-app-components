"""PDF parsing in the worker-parse pod (shape F). Usage: smoke_pdf.py <namespace>
`memo`: a PDF with a text layer, two pages, headings. `scan`: image-only PDF (a bitmap of text, acl group:finance): the text only exists
after Docling's OCR (rapidocr, onnx) ran INSIDE the sandboxed child of a pod whose NetworkPolicy has no internet egress, so the models
must come from the image. Then the text is searched with access rules: alice (finance) finds the scan, bob (eng) does not."""
import json
import sys
import urllib.request

from _jobs import run_job
from _k8s import check, port_forward

NS = sys.argv[1]


def passages(port: int, token: str, query: str) -> list[dict]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/search", data=json.dumps({"query": query, "k": 20}).encode(),
                                 headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=30))


def of_doc(rows: list[dict], doc_id: str) -> list[dict]:
    return [r for r in rows if r["citation"]["doc_id"] == doc_id]


with port_forward(NS, "svc/aiplane-job-api", 8080) as api, port_forward(NS, "svc/aiplane-retrieval-api", 8080) as ret:
    st = run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": ["memo"]}}, timeout_s=600)
    check(st["state"] == "completed" and st["items"][0]["state"] == "done", f"text PDF parsed and indexed: {[(i['item_id'], i['state'], i['error']) for i in st['items']]}")
    rows = of_doc(passages(ret, "dev-bob", "Quarterly harbour inspection east pier"), "memo")
    for r in rows:
        print("  memo passage:", json.dumps({"page": r["citation"]["page"], "heading_path": r["citation"]["heading_path"], "text": r["text"][:90]}))
    check(any("harbour inspection" in r["text"] and r["citation"]["page"] == 1 for r in rows), "text PDF: a passage with the page-1 text and its page anchor")
    p2 = of_doc(passages(ret, "dev-bob", "crane certificate expires November"), "memo")
    check(any("crane certificate" in r["text"] and r["citation"]["page"] == 2 for r in p2), "text PDF: page 2 text carries page anchor 2")
    check(any(r["citation"]["heading_path"] for r in rows + p2), "text PDF: sections have a heading path")

    st = run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": ["scan"]}}, timeout_s=900)
    check(st["state"] == "completed" and st["items"][0]["state"] == "done", f"scanned PDF parsed (OCR in the sandboxed child) and indexed: {[(i['item_id'], i['state'], i['error']) for i in st['items']]}")
    query = "Lighthouse lamp replacement approved by the finance committee"
    alice = of_doc(passages(ret, "dev-alice", query), "scan")
    for r in alice:
        print("  scan passage (OCR text):", json.dumps({"page": r["citation"]["page"], "text": r["text"][:120]}))
    check(any("lamp" in r["text"].lower() for r in alice), "alice (group:finance) finds a phrase that exists only as pixels in the scanned page")
    check(of_doc(passages(ret, "dev-bob", query), "scan") == [], "bob (eng, not finance) finds nothing of the scanned page")
    check(of_doc(passages(ret, "dev-carol", query), "scan") == [], "carol (other tenant) finds nothing of it")
print("SMOKE PDF PASS")
