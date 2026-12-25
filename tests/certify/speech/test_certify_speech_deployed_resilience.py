"""DEPLOYED mode: kill the job API pod and restart PostgreSQL while transcripts are read.

No lost or duplicated work: every answer is EXACTLY the seeded transcript (same ids, same texts, same count) or a clean failure;
a partial, reordered or duplicated transcript fails the check. The data is back unchanged after PostgreSQL returns.
"""
import threading
import time

import httpx
import pytest
from speech_kit import LEAKS, texts

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")


def classify(api, token, session, expected) -> str:
    try:
        r = api.transcript(session, token, timeout=5)
    except httpx.TransportError:
        return "clean"
    if r.status_code == 200:
        rows = r.json()["segments"]
        return "ok" if [(x["segment_id"], x["text"]) for x in rows] == expected else "wrong"
    return "clean" if r.status_code in (500, 502, 503, 504) and not any(w in r.text.lower() for w in LEAKS) else "bad"


class Load:
    def __init__(self, *args):
        self.kinds: list[tuple[float, str]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, args=args, daemon=True)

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

    def settle(self, after, timeout_s, need=10) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            tail = [k for t, k in list(self.kinds) if t > after][-need:]
            if len(tail) == need and set(tail) == {"ok"}:
                return True
            time.sleep(0.5)
        return False


def survive(api, alice, contract, cfg, disturb, note):
    expected = [(x["segment_id"], x["text"]) for x in api.rows(contract.member_session, alice)]
    ensure([t for _, t in expected] == contract.visible, "positive control: the seeded transcript is not in place before the disturbance")
    with Load(api, alice, contract.member_session, expected) as load:
        ensure(load.settle(0, 30, need=5), "the load was not stable before the disturbance")
        start = time.monotonic()
        disturb()
        recovered = load.settle(time.monotonic(), cfg.recovery_s)
        took = time.monotonic() - start
    kinds = [k for t, k in load.kinds if t > start]
    ensure("wrong" not in kinds, "an answer was a partial, reordered or duplicated transcript")
    ensure("bad" not in kinds, "a request failed in an unclean way (4xx, or a body with internals)")
    ensure(recovered, f"requests did not succeed again within {cfg.recovery_s:.0f}s")
    after = [(x["segment_id"], x["text"]) for x in api.rows(contract.member_session, alice)]
    ensure(after == expected, "transcript ids or texts changed after the disturbance (lost or duplicated work)")
    note("note", f"{len(kinds)} requests: {kinds.count('ok')} ok, {kinds.count('clean')} clean failures, none wrong; {took:.0f}s to stable; "
                 f"{len(after)} segments, same ids before and after")


def test_killing_the_job_api_pod_mid_requests_recovers_with_the_same_transcript(api, alice, seeded, contract, cfg, chaos, record_property):
    chaos.wait_ready("speech", 5)
    def kill() -> None:
        chaos.kill_pod("speech")
        chaos.wait_ready("speech")
    survive(api, alice, contract, cfg, kill, record_property)


def test_restarting_postgresql_recovers_with_the_same_transcript(api, alice, carol, seeded, contract, cfg, chaos, record_property):
    chaos.wait_ready("postgres", 5)
    survive(api, alice, contract, cfg, lambda: chaos.restart_dependency("postgres"), record_property)
    ensure(texts(api.rows(contract.other_session, carol)) == contract.other_visible, "the other tenant's transcript changed after the restart")
