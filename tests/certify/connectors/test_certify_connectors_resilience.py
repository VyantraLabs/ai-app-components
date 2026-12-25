"""Resilience: kill the job API pod, restart PostgreSQL (and the secret store, where there is one) while registrations keep coming.

Pass means: every request either answered with a documented answer or failed cleanly (transport error, or 5xx whose body has no
internals); the stored state is intact afterwards; and nothing was duplicated: the audit trail holds at most one row per request sent
and at least one per request that got a definitive answer, and no source was registered twice. Without a chaos hook, not certified.
"""
import threading
import time

import httpx
import pytest
from connectors_kit import Api, audit_rows, classify_registration, option

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")
THREADS = 4   # concurrent callers: a failure that needs a request in flight at the moment of the disturbance shows up reliably
LEAKS = ("traceback", "postgres", "password", "://", "psycopg", "secret")


def one(api, token, options, connection_id):
    """('definitive', source id) when the connector call ran and was answered (201 or the documented 403); 'documented' for another fixed text of
    the route; 'clean' when it could not answer and said so cleanly; 'bad' otherwise."""
    try:
        r = api.attempt(token, options, connection_id)
    except httpx.TransportError:
        return "clean", None
    kind = classify_registration(r)
    if kind in ("registered", "refused"):
        return "definitive", r.json().get("source_id")
    if kind == "documented":
        return "documented", None
    return ("clean" if r.status_code >= 500 and not any(w in r.text.lower() for w in LEAKS) else "bad"), None


class Load:
    def __init__(self, api, token, options, connection_id):
        self.outcomes: list[tuple[float, str, str | None]] = []
        self._stop = threading.Event()
        self._threads = [threading.Thread(target=self._run, args=(Api(api.base, 8), token, options, connection_id), daemon=True)
                         for _ in range(THREADS)]

    def _run(self, *args):
        while not self._stop.is_set():
            kind, sid = one(*args)
            self.outcomes.append((time.monotonic(), kind, sid))
            time.sleep(0.2)

    def __enter__(self):
        for t in self._threads:
            t.start()
        return self

    def __exit__(self, *_):
        self._stop.set()
        for t in self._threads:
            t.join(15)

    def settle(self, after: float, timeout_s: float, need: int = 8) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            tail = [k for t, k, _ in list(self.outcomes) if t > after][-need:]
            if len(tail) == need and set(tail) == {"definitive"}:
                return True
            time.sleep(0.5)
        return False


def survive(api, alice, options, cfg, disturb, note) -> None:
    connection_id = option(options, "connection_id")
    rows_before = audit_rows(options)   # not certified without options.audit_rows: duplicates cannot be ruled out otherwise
    with Load(api, alice, options, connection_id) as load:
        ensure(load.settle(0, 30, need=5), "the load was not stable (5 definitive answers in a row) before the disturbance")
        start = time.monotonic()
        disturb()
        recovered = load.settle(time.monotonic(), cfg.recovery_s)
        took = time.monotonic() - start
    sent = [(k, sid) for _, k, sid in load.outcomes]
    kinds = [k for k, _ in sent]
    ensure("bad" not in kinds, "a request failed in an unclean way (4xx, an undocumented body, or a 5xx body with internals)")
    ensure(recovered, f"requests did not succeed again within {cfg.recovery_s:.0f}s")
    ids = {sid for _, sid in sent if sid}
    ensure(len(ids) <= 1, f"the same registration produced {len(ids)} sources")
    new = audit_rows(options)[len(rows_before):]
    ensure(audit_rows(options)[:len(rows_before)] == rows_before, "audit rows that existed before the disturbance changed or vanished")
    definitive = kinds.count("definitive")
    ensure(len(new) <= len(sent), f"audit rows duplicated: {len(new)} rows for {len(sent)} requests sent")
    ensure(len(new) >= definitive, f"audit rows lost: {definitive} requests were answered after the connector call ran, but only {len(new)} audit "
                                   "rows exist (the harness logs and swallows a failed audit write: docs/CONNECTORS.md)")
    note("note", f"{len(sent)} requests: {definitive} answered, {kinds.count('clean')} failed cleanly; {len(new)} audit rows (no duplicates); "
                 f"{took:.0f}s from the disturbance to stable again")


def test_killing_the_job_api_pod_mid_requests_recovers_without_duplicates(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("connectors", 5)

    def kill_and_wait() -> None:
        chaos.kill_pod("connectors")
        chaos.wait_ready("connectors")

    survive(api, alice, options, cfg, kill_and_wait, record_property)


def test_restarting_postgresql_recovers_with_approvals_connections_and_audit_in_place(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("postgres", 5)
    survive(api, alice, options, cfg, lambda: chaos.restart_dependency("postgres"), record_property)


def test_restarting_the_secret_store_recovers(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("vault", 5)   # not certified when no secret store runs in the cluster (env secrets) or no hook exists
    survive(api, alice, options, cfg, lambda: chaos.restart_dependency("vault"), record_property)

