"""Resilience: kill the job API pod, restart PostgreSQL (and the secret store, where there is one) while registrations keep coming.

Pass means: every request either answered with a documented answer or failed cleanly (transport error, or 5xx whose body has no
internals); the stored state is intact afterwards; and nothing was duplicated: the audit trail holds at most one row per request sent
and no source was registered twice. The call ledger (`options.call_rows`, docs/CONNECTORS.md) is exact: every answered call has its
intent, a request refused 503 "audit unavailable" has none, and every intent gets an outcome within the sweep interval plus a margin
(`options.call_sweep_s`, default 60; after a pod kill only the calls in flight at that moment may stay open). Without a chaos hook, not certified.
"""
import threading
import time

import httpx
import pytest
from connectors_kit import (
    Api,
    audit_rows,
    call_rows,
    classify_registration,
    ledger,
    option,
)

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")
THREADS = 4   # concurrent callers: a failure that needs a request in flight at the moment of the disturbance shows up reliably
SWEEP_MARGIN_S = 30   # beyond the sweep interval: the sweep runs inside the pod and PostgreSQL has just come back
LEAKS = ("traceback", "postgres", "password", "://", "psycopg", "secret")


def one(api, token, options, connection_id):
    """('definitive', source id) when the connector call ran and was answered (201 or the documented 403); 'rejected' for the 503 "audit unavailable" (no call was made); 'documented' for another fixed text of
    the route; 'clean' when it could not answer and said so cleanly; 'bad' otherwise."""
    try:
        r = api.attempt(token, options, connection_id)
    except httpx.TransportError:
        return "clean", None
    kind = classify_registration(r)
    if kind == "rejected":
        return "rejected", None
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


def wait_for_outcomes(options, before, sweep_s, open_allowed):
    """New ledger rows once every new intent has an outcome, or after sweep_s plus a margin (an outcome waits for the next sweep)."""
    deadline = time.monotonic() + sweep_s + SWEEP_MARGIN_S
    while True:
        rows = [r for r in call_rows(options) if r not in before]
        intents, outcomes = ledger(rows)
        if len(intents - outcomes) <= open_allowed or time.monotonic() > deadline:
            return rows
        time.sleep(5)


def survive(api, alice, options, cfg, disturb, note, in_flight_allowed: int = 0) -> None:
    connection_id = option(options, "connection_id")
    rows_before = audit_rows(options)   # not certified without options.audit_rows: duplicates cannot be ruled out otherwise
    calls_before = call_rows(options)   # nor without options.call_rows: the ledger cannot be checked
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
    definitive, rejected = kinds.count("definitive"), kinds.count("rejected")
    ensure(len(new) <= len(sent), f"audit rows duplicated: {len(new)} rows for {len(sent)} requests sent")
    calls = wait_for_outcomes(options, set(calls_before), float(options.get("call_sweep_s", 60)), in_flight_allowed)
    ensure(set(calls_before) <= set(call_rows(options)), "ledger rows that existed before the disturbance vanished")
    intents, outcomes = ledger(calls)
    ensure(len(intents) == len([r for r in calls if r[2] == "intent"]), "a call has two intent rows")
    ensure(len(outcomes) == len([r for r in calls if r[2] == "outcome"]), "a call has two outcome rows")
    ensure(outcomes <= intents | ledger(calls_before)[0], "an outcome row has no intent: a call that was never announced")
    ensure(len(intents) >= definitive, f"{definitive} requests were answered after the connector call ran, but only {len(intents)} intents exist: "
                                       "a call was made without its intent")
    ensure(len(intents) <= len(sent) - rejected, f"{len(intents)} intents for {len(sent)} requests sent, {rejected} of them refused 503 "
                                                 "before any call: a refused request left an intent, or a request was recorded twice")
    open_calls = len(intents - outcomes)
    ensure(open_calls <= in_flight_allowed, f"{open_calls} intents still have no outcome {options.get('call_sweep_s', 60)}s (plus margin) after the "
                                            f"load stopped; {in_flight_allowed} allowed")
    note("note", f"{len(sent)} requests: {definitive} answered, {rejected} refused 503 (no call, no intent), {kinds.count('clean')} failed cleanly; "
                 f"{len(new)} audit rows (no duplicates); {len(intents)} intents, {len(outcomes)} outcomes, {open_calls} open; "
                 f"{took:.0f}s from the disturbance to stable again")


def test_killing_the_job_api_pod_mid_requests_recovers_without_duplicates(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("connectors", 5)

    def kill_and_wait() -> None:
        chaos.kill_pod("connectors")
        chaos.wait_ready("connectors")

    # a call in flight when the pod dies keeps its intent without an outcome (the alert reports it): at most one per caller thread
    survive(api, alice, options, cfg, kill_and_wait, record_property, in_flight_allowed=THREADS)


def test_restarting_postgresql_recovers_with_approvals_connections_and_audit_in_place(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("postgres", 5)
    survive(api, alice, options, cfg, lambda: chaos.restart_dependency("postgres"), record_property)


def test_restarting_the_secret_store_recovers(api, routes, alice, options, cfg, chaos, record_property):
    chaos.wait_ready("vault", 5)   # not certified when no secret store runs in the cluster (env secrets) or no hook exists
    survive(api, alice, options, cfg, lambda: chaos.restart_dependency("vault"), record_property)

