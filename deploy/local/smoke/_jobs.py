"""Job API helpers shared by the shape F/G smoke scripts: create a job as a stub-host user and poll it to a final state."""
import json
import time
import urllib.error
import urllib.request

FINAL = ("completed", "completed_with_gaps", "failed", "cancelled")


def call(port: int, method: str, path: str, body: dict | None = None, token: str = "dev-alice"):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=30))


def run_job(port: int, body: dict, timeout_s: int = 600, token: str = "dev-alice") -> dict:
    """POST /v1/jobs and poll until a final state; returns the last JobStatus."""
    job = call(port, "POST", "/v1/jobs", {**body, "idempotency_key": f"{body['type']}-{time.time_ns()}"}, token)
    deadline, last = time.time() + timeout_s, None
    while time.time() < deadline:
        st = call(port, "GET", f"/v1/jobs/{job['job_id']}", token=token)
        if st["state"] != last:
            last = st["state"]
            print(f"  job {job['job_id'][:12]} state={last} percent={st['percent']} items={[(i['item_id'], i['state']) for i in st['items']]}")
        if last in FINAL:
            return st
        time.sleep(2)
    raise TimeoutError(f"job {job['job_id']} still {last} after {timeout_s}s")


def search(port: int, token: str, query: str) -> list[str]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/search", data=json.dumps({"query": query, "k": 20}).encode(),
                                 headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    return sorted({p["citation"]["doc_id"] for p in json.load(urllib.request.urlopen(req, timeout=30))})
