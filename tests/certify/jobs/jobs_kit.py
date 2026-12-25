"""Jobs suite helpers (a uniquely named module: suite directories have no __init__.py). Public job API over HTTP only.

Model calls and stored results are counted through an optional URL that answers `GET /seen` like deploy/stubhost does:
`{"chat_requests": [{"text": ...}], "artifacts": [{"content": ...}]}`. Without it those checks are not certified.
"""
import contextlib
import json
import time
import uuid
from dataclasses import dataclass, field

import httpx

from aiplane.certify import NotCertifiable, ensure

TERMINAL = {"completed", "completed_with_gaps", "failed", "cancelled"}
STATES = TERMINAL | {"queued", "running"}


@dataclass
class Api:
    base: str
    timeout: float = 15

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)

    def submit(self, token: str | None, body: dict, **kw) -> httpx.Response:
        return self.call("POST", "/v1/jobs", token, json=body, **kw)

    def get(self, token: str | None, job_id: str) -> httpx.Response:
        return self.call("GET", f"/v1/jobs/{job_id}", token)

    def cancel(self, token: str | None, job_id: str) -> httpx.Response:
        return self.call("POST", f"/v1/jobs/{job_id}/cancel", token)

    def retry_item(self, token: str | None, job_id: str, body: dict) -> httpx.Response:
        return self.call("POST", f"/v1/jobs/{job_id}/retry-item", token, json=body)


def run_id() -> str:
    return uuid.uuid4().hex[:10]


def tenant_of(api: Api, token: str) -> str:
    """A tenant id is opaque and has no endpoint of its own; the job id of any accepted job starts with it."""
    r = api.submit(token, {"type": "translation", "idempotency_key": "certify-probe", "inputs": {"artifacts": [], "language": "fr"}})
    ensure(r.status_code == 202, f"probe submit answered {r.status_code}, expected 202")
    return r.json()["job_id"].rsplit(":", 2)[0]


def artifacts(tenant: str, marker: str, n: int = 1) -> list[dict]:
    """n artifacts whose text is unique to this run: no cache entry from an earlier run can answer them (one model call each)."""
    return [{"artifact_id": f"{marker}-{i}", "tenant_id": tenant, "type": "note", "language": "en",
             "content": {"title": f"Title {marker}-{i}", "body": f"Body {marker}-{i}"}} for i in range(n)]


def translation(key: str, arts: list[dict], **extra) -> dict:
    return {"type": "translation", "idempotency_key": key, "inputs": {"artifacts": arts, "language": "fr"}, **extra}


def submit_ok(api: Api, token: str, body: dict) -> str:
    r = api.submit(token, body)
    ensure(r.status_code == 202, f"submit answered {r.status_code}, expected 202")
    return r.json()["job_id"]


def wait_for(api: Api, token: str, job_id: str, done, timeout_s: float, every: float = 1.0) -> dict:
    """Poll GET until done(status); a status that is not 200 fails at once, a timeout fails with the last state."""
    deadline, last = time.monotonic() + timeout_s, None
    while time.monotonic() < deadline:
        r = api.get(token, job_id)
        ensure(r.status_code == 200, f"GET job answered {r.status_code}, expected 200")
        last = r.json()
        if done(last):
            return last
        time.sleep(every)
    raise AssertionError(f"job not in the awaited state within {timeout_s:.0f}s (last state {last and last.get('state')!r})")


def wait_terminal(api: Api, token: str, job_id: str, timeout_s: float = 120) -> dict:
    return wait_for(api, token, job_id, lambda s: s["state"] in TERMINAL, timeout_s)


def wait_running_items(api: Api, token: str, job_id: str, timeout_s: float = 60) -> dict:
    """An item is running once the worker has taken the job: with a slow model its call is in flight."""
    return wait_for(api, token, job_id, lambda s: any(i["state"] == "running" for i in s["items"]), timeout_s, every=0.5)


@dataclass
class Seen:
    """What the host and gateway stand-in recorded. Counts are by the run's marker text."""
    url: str
    timeout: float = 15

    def snapshot(self) -> dict:
        r = None
        for _ in range(30):   # the stand-in may have just restarted, and a port-forward to it with it
            try:
                r = httpx.get(self.url.rstrip("/") + "/seen", timeout=self.timeout)
                break
            except httpx.TransportError:
                time.sleep(1)
        ensure(r is not None, "/seen did not answer within 30 attempts")
        ensure(r.status_code == 200, f"/seen answered {r.status_code}")
        return r.json()

    def model_calls(self, marker: str) -> int:
        return sum(marker in c["text"] for c in self.snapshot()["chat_requests"])

    def stored(self, marker: str) -> int:
        return sum(marker in json.dumps(a.get("content", {})) for a in self.snapshot()["artifacts"])


def require_seen(cfg) -> Seen:
    if "seen" not in cfg.urls:
        raise NotCertifiable("no `seen` URL configured: model calls and stored results cannot be counted")
    return Seen(cfg.urls["seen"])


@contextlib.contextmanager
def slow_model(hook, seconds: int):
    """Every model call takes `seconds` while inside; normal speed is restored on the way out, also after a failure."""
    hook.set(seconds)
    try:
        yield
    finally:
        hook.set(0)


@dataclass
class Evidence:
    """What one disturbed run saw: statuses with their times, so several checks read one run."""
    marker: str
    job_id: str = ""
    n: int = 0
    killed_at: float = 0.0
    done_at: float = 0.0
    final: dict = field(default_factory=dict)
    samples: list = field(default_factory=list)   # (monotonic time, HTTP status or None for a transport error, status json, or the lowercased body of a non-200)
    model_calls: dict = field(default_factory=dict)
    stored: dict = field(default_factory=dict)


def poll_until_terminal(api: Api, token: str, job_id: str, ev: Evidence, timeout_s: float) -> None:
    """Poll through a disturbance: transport errors and 5xx are recorded, not raised."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        now = time.monotonic()
        try:
            r = api.get(token, job_id)
        except httpx.TransportError:
            ev.samples.append((now, None, None))
        else:
            body = r.json() if r.status_code == 200 else r.text.lower()
            ev.samples.append((now, r.status_code, body))
            if r.status_code == 200 and body["state"] in TERMINAL:
                ev.final, ev.done_at = body, now
                return
        time.sleep(1)
    raise AssertionError(f"job did not finish within {timeout_s:.0f}s of the disturbance")
