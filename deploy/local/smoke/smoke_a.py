"""Shape A smoke (retrieval only). Usage: smoke_a.py <namespace>. Re-runnable: ingest is an upsert."""
import json
import subprocess
import sys
import urllib.request

from _k8s import check, kubectl, port_forward

NS = sys.argv[1]


def search(port: int, token: str, query: str) -> list[str]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/search", data=json.dumps({"query": query, "k": 10}).encode(),
                                 headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    return sorted({p["citation"]["doc_id"] for p in json.load(urllib.request.urlopen(req, timeout=30))})


# the ingest Job already ran (shape-a.sh); search through the real API with the stub host tokens
with port_forward(NS, "svc/aiplane-retrieval-api", 8080) as port:
    q = "salary bands confidential team lunch Friday Revenue grew roadmap"
    alice, bob, carol = (search(port, t, q) for t in ("dev-alice", "dev-bob", "dev-carol"))
    print("alice sees", alice, "| bob sees", bob, "| carol (globex) sees", carol)
    check("salaries" in alice, "dev-alice (group:finance) sees acme/salaries")
    check("salaries" not in bob and "notes" in bob, "dev-bob does not see salaries but sees acme/notes")
    check("roadmap" in bob, "dev-bob sees roadmap (acl group:eng)")
    check(carol == ["notes"] and "salaries" not in carol, "globex user carol sees only globex's own notes, nothing of acme")
    try:
        search(port, "nope", q)
        check(False, "bad token refused")
    except urllib.error.HTTPError as e:
        check(e.code == 401, "unknown token is refused with 401")
print("SMOKE A PASS")
