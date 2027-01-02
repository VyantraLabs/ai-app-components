"""Shape F smoke (document pipeline): a pack_ingest job for acme/notes, salaries, report (docx) and roadmap (pptx) through the job API.
aiplane fetches each from the stub host, the worker-parse pod parses it in the sandboxed child, the ingest pool indexes it; then the
documents are searched through the retrieval API with access rules. Usage: smoke_f.py <namespace>. Re-runnable (ingest is an upsert)."""
import sys

from _jobs import run_job, search
from _k8s import check, port_forward

NS = sys.argv[1]
Q = "salary bands confidential team lunch Friday Revenue grew third quarter Ship the stub host"

with port_forward(NS, "svc/aiplane-job-api", 8080) as api, port_forward(NS, "svc/aiplane-retrieval-api", 8080) as ret:
    st = run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": ["notes", "salaries", "report", "roadmap"]}})
    check(st["state"] == "completed" and all(i["state"] == "done" for i in st["items"]) and len(st["items"]) == 4,
          "pack_ingest completed, 4 of 4 items done (fetch from the stub host -> parse in worker-parse -> index)")
    # documents a source sync indexed (shape G, staging_check.py) have src_ ids and are not what this smoke ingests
    alice, bob, carol = ([d for d in search(ret, t, Q) if not d.startswith("src_")] for t in ("dev-alice", "dev-bob", "dev-carol"))
    print("alice sees", alice, "| bob sees", bob, "| carol (globex) sees", carol)
    check(alice == ["notes", "report", "roadmap", "salaries"], "alice (finance, eng) finds all four, including the docx and pptx the pod parsed")
    check(bob == ["notes", "report", "roadmap"], "bob (eng) finds the docx, the pptx (acl group:eng) and notes, not salaries")
    check(carol == [], "carol (globex) finds nothing of acme's documents")
print("SMOKE F PASS")
