"""Sources and parsing suite helpers (a uniquely named module: suite directories have no __init__.py).

The component is reached through two public APIs: the job API (`urls.sources`: /v1/jobs, /v1/sources*) and retrieval's
search (`urls.retrieval`), which is how parsing results are observed. Documents come from the host's `document_source`.
"""
import time
import uuid
from dataclasses import dataclass

import httpx

from aiplane.certify import ensure

FINAL = ("completed", "completed_with_gaps", "failed", "cancelled")
LEAKS = ("traceback", "psycopg", "password", "secret", "s3://", "minio", "temporal")   # internals a response body must not carry
JOB_TIMEOUT_S = 900


@dataclass(frozen=True)
class Doc:
    """One document of the host contract (deploy/stubhost serves these). `group` is the access group on its ACL, None = tenant-wide."""
    doc_id: str
    tenant: str            # "a" = the authorised user's tenant, "b" = the other tenant
    kind: str
    phrase: str            # occurs in this document only
    group: str | None = None


# alice (tenant a) holds finance and eng, bob (tenant a) holds eng, carol is in tenant b.
DOCS = [
    Doc("notes", "a", "markdown", "The team lunch is on Friday"),
    Doc("salaries", "a", "markdown", "The salary bands are confidential", "finance"),
    Doc("report", "a", "docx", "Revenue grew in the third quarter"),
    Doc("roadmap", "a", "pptx", "Ship the stub host", "eng"),
    Doc("memo", "a", "pdf with a text layer", "Quarterly harbour inspection found no cracks in the east pier"),
    Doc("scan", "a", "scanned pdf (OCR)", "Lighthouse lamp replacement approved by the finance committee", "finance"),
    Doc("notes", "b", "markdown", "Only globex sees this"),
]
HOSTILE = "hostile"   # tenant a: an office file that is small on the wire and over the parser's element cap once parsed
BOB_GROUPS = {"eng"}
A_DOCS = [d for d in DOCS if d.tenant == "a"]
A_IDS = [d.doc_id for d in A_DOCS]
B_DOC = next(d for d in DOCS if d.tenant == "b")
VISIBLE_TO_BOB = [d for d in A_DOCS if d.group in (None, *BOB_GROUPS)]
HIDDEN_FROM_BOB = [d for d in A_DOCS if d not in VISIBLE_TO_BOB]


@dataclass
class Api:
    base: str
    timeout: float = 20

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)


def new_key(label: str = "c") -> str:
    return f"certify-{label}-{uuid.uuid4().hex[:12]}"


def create(jobs: Api, token: str, doc_ids: list[str], key: str | None = None, **extra) -> httpx.Response:
    body = {"type": "pack_ingest", "idempotency_key": key or new_key(), "inputs": {"doc_ids": doc_ids}, **extra}
    return jobs.call("POST", "/v1/jobs", token, json=body)


def submit(jobs: Api, token: str, doc_ids: list[str], key: str | None = None, timeout_s: float = 120) -> str:
    """Create a job and return its id. Retries the SAME key through transport errors and 5xx (a disturbance): the key makes it one job."""
    key, deadline, last = key or new_key(), time.monotonic() + timeout_s, "no answer"
    while time.monotonic() < deadline:
        try:
            r = create(jobs, token, doc_ids, key)
            if r.status_code == 202:
                return r.json()["job_id"]
            ensure(r.status_code >= 500, f"job creation answered {r.status_code}, expected 202")
            last = str(r.status_code)
        except httpx.TransportError:
            last = "transport error"
        time.sleep(1)
    raise AssertionError(f"job creation did not succeed within {timeout_s:.0f}s (last: {last})")


def status(jobs: Api, token: str, job_id: str) -> dict | None:
    """The job's status, or None while the API cannot answer (transport error or 5xx)."""
    try:
        r = jobs.call("GET", f"/v1/jobs/{job_id}", token)
    except httpx.TransportError:
        return None
    if r.status_code >= 500:
        return None
    ensure(r.status_code == 200, f"job status answered {r.status_code}, expected 200")
    return r.json()


def wait_until(jobs: Api, token: str, job_id: str, done, timeout_s: float = JOB_TIMEOUT_S, every: float = 1.0) -> dict:
    deadline, last = time.monotonic() + timeout_s, None
    while time.monotonic() < deadline:
        st = status(jobs, token, job_id)
        if st is not None:
            last = st
            if done(st):
                return st
        time.sleep(every)
    raise AssertionError(f"job not in the awaited state within {timeout_s:.0f}s (last state: {last and last['state']})")


def finished(jobs: Api, token: str, job_id: str, timeout_s: float = JOB_TIMEOUT_S) -> dict:
    return wait_until(jobs, token, job_id, lambda s: s["state"] in FINAL, timeout_s)


def ingest(jobs: Api, token: str, doc_ids: list[str], timeout_s: float = JOB_TIMEOUT_S) -> dict:
    return finished(jobs, token, submit(jobs, token, doc_ids), timeout_s)


def items(st: dict) -> dict[str, dict]:
    return {i["item_id"]: i for i in st["items"]}


def search(retr: Api, token: str, query: str, **body) -> list[dict]:
    r = retr.call("POST", "/v1/search", token, json={"query": query, "k": body.pop("k", 50), **body})
    ensure(r.status_code == 200, f"search answered {r.status_code}, expected 200")
    return r.json()


def of_doc(passages: list[dict], doc_id: str) -> list[dict]:
    return [p for p in passages if p["citation"]["doc_id"] == doc_id]


def chunk_ids(retr: Api, token: str, doc: Doc) -> list[str]:
    """Every chunk id the user can read of one document (a scoped search with room for all of them)."""
    return sorted(p["chunk_id"] for p in search(retr, token, doc.phrase, scope={"doc_ids": [doc.doc_id]}))


def eventually(fn, timeout_s: float, what: str):
    """Call fn until it returns without an httpx error or a failed ensure; the last error is the failure."""
    deadline, err = time.monotonic() + timeout_s, None
    while time.monotonic() < deadline:
        try:
            return fn()
        except (httpx.TransportError, AssertionError) as exc:
            err = exc
            time.sleep(1)
    raise AssertionError(f"{what}: not ok within {timeout_s:.0f}s ({type(err).__name__})")


def wait_ready(api: Api, timeout_s: float) -> None:
    eventually(lambda: ensure(api.call("GET", "/readyz").status_code == 200, "not ready"), timeout_s, "/readyz")
