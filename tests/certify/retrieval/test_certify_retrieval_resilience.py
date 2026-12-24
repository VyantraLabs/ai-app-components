"""Resilience: kill the retrieval pod, restart PostgreSQL, while requests keep coming.

Pass means: every request either answered correctly or failed cleanly (transport error, or 5xx with no internals in the body),
none answered wrong or duplicated, and requests succeed again within `recovery_s`. Search is read-only, so "no lost or duplicated
work" is checked as "no wrong or duplicated results". Without a chaos hook the checks are not certified.
"""
import threading
import time

import httpx
import pytest
from retrieval_kit import doc_ids

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")
LEAKS = ("traceback", "postgres", "password", "://", "psycopg")


def classify(api, token, query, expect_doc) -> str:
    try:
        r = httpx.post(api.base + "/v1/search", json={"query": query, "k": 20}, headers={"authorization": f"Bearer {token}"}, timeout=5)
    except httpx.TransportError:
        return "clean"
    if r.status_code == 200:
        chunks = [p["chunk_id"] for p in r.json()]
        return "ok" if expect_doc in doc_ids(r.json()) and len(set(chunks)) == len(chunks) else "wrong"
    return "clean" if r.status_code >= 500 and not any(w in r.text.lower() for w in LEAKS) else "bad"


class Load:
    """A request loop in a thread; `kinds` is the ordered list of outcomes."""

    def __init__(self, api, token, doc):
        self.kinds: list[tuple[float, str]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, args=(api, token, doc.phrase, doc.doc_id), daemon=True)

    def _run(self, *args):
        while not self._stop.is_set():
            self.kinds.append((time.monotonic(), classify(*args)))
            time.sleep(0.1)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        self._thread.join(10)

    def settle(self, after: float, timeout_s: float, need: int = 10) -> bool:
        """True once the last `need` outcomes since `after` are all ok."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            tail = [k for t, k in list(self.kinds) if t > after][-need:]
            if len(tail) == need and set(tail) == {"ok"}:
                return True
            time.sleep(0.5)
        return False


def survive(api, alice, doc, cfg, disturb, note) -> None:
    with Load(api, alice, doc) as load:
        ensure(load.settle(0, 30, need=5), "the load was not stable (5 ok in a row) before the disturbance")
        start = time.monotonic()
        disturb()   # returns once the replacement is ready: a terminating pod may keep answering until then
        recovered = load.settle(time.monotonic(), cfg.recovery_s)
        took = time.monotonic() - start
    kinds = [k for t, k in load.kinds if t > start]
    ensure("wrong" not in kinds, "a request answered with a wrong or duplicated result")
    ensure("bad" not in kinds, "a request failed in an unclean way (4xx, or a 5xx body with internals)")
    ensure(recovered, f"requests did not succeed again within {cfg.recovery_s:.0f}s")
    note("note", f"{len(kinds)} requests during and after it: {kinds.count('ok')} ok, {kinds.count('clean')} clean failures, "
                        f"none wrong; {took:.0f}s from the disturbance to stable again")


def test_killing_the_retrieval_pod_mid_requests_recovers(api, alice, seeded, docs_a, cfg, chaos, record_property):
    chaos.wait_ready("retrieval", 5)   # not certified here without a hook; fails if the pod is not ready to begin with
    def kill_and_wait() -> None:
        chaos.kill_pod("retrieval")
        chaos.wait_ready("retrieval")

    survive(api, alice, docs_a[0], cfg, kill_and_wait, record_property)


def test_restarting_postgresql_recovers_with_the_data_in_place(api, alice, seeded, docs_a, cfg, chaos, record_property):
    chaos.wait_ready("postgres", 5)
    survive(api, alice, docs_a[0], cfg, lambda: chaos.restart_dependency("postgres"), record_property)
    for d in docs_a:
        ensure(d.doc_id in doc_ids(api.passages(alice, d.phrase)), f"document {d.doc_id!r} not found after the restart")
