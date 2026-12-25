"""Resilience: kill the worker mid-job, kill the job API during submits, restart Temporal, PostgreSQL and the cache, lose the host.

Pass means: the job finishes under its own id, nothing is lost and no work is done twice beyond the documented retry (counted from the
host stand-in's record when `urls.seen` is configured), and the API answers cleanly (no 5xx body with internals) while a dependency is down.
Without a chaos hook the checks are not certified. Each scenario runs once and several checks read its evidence.
"""
import threading
import time

import httpx
import pytest
from jobs_kit import (
    Evidence,
    Seen,
    artifacts,
    poll_until_terminal,
    require_seen,
    run_id,
    slow_model,
    submit_ok,
    translation,
    wait_running_items,
    wait_terminal,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("resilience")
LEAKS = ("traceback", "postgres", "password", "://", "psycopg", "temporal", "redis")
RESUME_MAX_S = 30   # 4 kind runs of the shape B smoke: 18, 19, 21, 23 s (15 s heartbeat timeout plus the replacement pod)
N = 4               # artifacts per disturbed job: one wave of the worker's parallelism, so the model is called once per artifact


def snapshot(cfg, ev: Evidence) -> None:
    if "seen" in cfg.urls:
        seen = Seen(cfg.urls["seen"])
        ev.model_calls = {i: seen.model_calls(f"{ev.marker}-{i}") for i in range(ev.n)}
        ev.stored = {i: seen.stored(f"{ev.marker}-{i}") for i in range(ev.n)}


def clean(samples) -> bool:
    """Every sample while a part was down is a good answer, a transport error or a 5xx with nothing internal in it."""
    return all(code in (None, 200) or (code >= 500 and not any(w in body for w in LEAKS)) for _, code, body in samples)


@pytest.fixture(scope="module")
def worker_kill(api, alice, tenant_a, cfg, chaos, model_delay):
    """The bulk worker is SIGKILLed while its model calls are in flight; the stub then answers at once (the retry need not be slow)."""
    chaos.wait_ready("worker_bulk", 5)
    ev = Evidence(marker=run_id(), n=N)
    with slow_model(model_delay, 40):
        ev.job_id = submit_ok(api, alice, translation(f"r-{ev.marker}", artifacts(tenant_a, ev.marker, N)))
        wait_running_items(api, alice, ev.job_id)
        time.sleep(2)   # the calls are in flight now
        ev.killed_at = time.monotonic()
        chaos.kill_pod("worker_bulk", hard=True)
        restore = threading.Thread(target=model_delay.set, args=(0,))
        restore.start()
        poll_until_terminal(api, alice, ev.job_id, ev, 180)
        restore.join(60)
        snapshot(cfg, ev)
    chaos.wait_ready("worker_bulk")
    return ev


def test_a_job_survives_the_loss_of_its_worker_under_the_same_id(worker_kill, api, alice):
    ev = worker_kill
    ensure(ev.final["state"] == "completed", f"final state {ev.final['state']!r}, expected completed")
    ensure(len(ev.final["result_refs"]) == N and len(set(ev.final["result_refs"])) == N, "result_refs is not one distinct id per artifact")
    ensure(api.get(alice, ev.job_id).json()["state"] == "completed", "the job is not completed when asked again")


def test_work_resumes_within_the_time_limit_after_a_worker_is_killed(worker_kill, record_property):
    ev = worker_kill
    took = ev.done_at - ev.killed_at
    ensure(took < RESUME_MAX_S, f"{took:.0f}s from the kill to the finished job, limit {RESUME_MAX_S}s")
    record_property("note", f"{took:.0f}s from SIGKILL of the worker to the finished job (limit {RESUME_MAX_S}s)")


def test_the_status_is_answered_from_the_servers_record_while_no_worker_is_up(worker_kill):
    described = [b for _, code, b in worker_kill.samples if code == 200 and b.get("source") == "describe"]
    ensure(described, "no status answered with source: describe between the kill and the replacement: the fallback was not seen")
    ensure(all(b["state"] == "running" and b["job_id"] == worker_kill.job_id for b in described), "a record-based answer was not 'running' for this job")


def test_the_api_keeps_answering_while_the_worker_is_down(worker_kill):
    bad = [code for _, code, _ in worker_kill.samples if code != 200]
    ensure(not bad, f"{len(bad)} status requests did not answer 200 while only the worker was down (codes {sorted(set(map(str, bad)))})")


def test_no_model_call_is_repeated_after_the_worker_is_killed(worker_kill, cfg, record_property):
    require_seen(cfg)
    ev = worker_kill
    ensure(all(c == 1 for c in ev.model_calls.values()), f"model calls per artifact since the stub restarted: {sorted(ev.model_calls.values())}, expected one each")
    ensure(all(c == 1 for c in ev.stored.values()), f"results stored per artifact: {sorted(ev.stored.values())}, expected one each")
    record_property("note", "counted on the stand-in after its restart: calls in flight at the kill were never answered and are not counted")


@pytest.fixture(scope="module")
def submit_kill(api, alice, tenant_a, cfg, chaos):
    """The job API is SIGKILLed while one client retries eight keys in a loop."""
    chaos.wait_ready("job_api", 5)
    marker = run_id()
    keys = {f"r-{marker}-{i}": artifacts(tenant_a, f"{marker}-{i}") for i in range(8)}
    log, stop = [], threading.Event()

    def client():
        while not stop.is_set():
            for key, arts in keys.items():
                try:
                    r = api.submit(alice, translation(key, arts))
                    log.append((key, r.status_code, r.json().get("job_id") if r.status_code == 202 else r.text))
                except (httpx.TransportError, ValueError):
                    log.append((key, None, None))
                time.sleep(0.03)

    thread = threading.Thread(target=client, daemon=True)
    thread.start()
    time.sleep(1.5)
    chaos.kill_pod("job_api", hard=True)
    chaos.wait_ready("job_api")
    time.sleep(2)
    stop.set()
    thread.join(30)
    return marker, keys, log


def test_a_job_api_killed_during_submits_gives_the_same_job_on_resubmit(submit_kill, api, alice, tenant_a):
    _, keys, log = submit_kill
    ensure(any(code is None or code >= 500 for _, code, _ in log), "the kill failed no submit: it did not land during the submits")
    odd = {code for _, code, _ in log if code not in (None, 202) and not (code >= 500)}
    ensure(not odd, f"a submit answered {sorted(odd)} while the job API was killed (a client error for a valid request)")
    for key, code, job_id in log:
        ensure(code != 202 or job_id == f"{tenant_a}:translation:{key}", "an accepted submit named a job other than {tenant}:translation:{key}")
    for key, arts in keys.items():
        again = api.submit(alice, translation(key, arts))
        ensure(again.status_code == 202 and again.json()["job_id"] == f"{tenant_a}:translation:{key}", "resubmit after the kill did not return the same job")


def test_every_job_of_the_killed_submit_ran_once(submit_kill, api, alice, tenant_a, cfg):
    marker, keys, _ = submit_kill
    for key in keys:
        final = wait_terminal(api, alice, f"{tenant_a}:translation:{key}", 120)
        ensure(final["state"] == "completed" and len(final["result_refs"]) == 1, f"a job of the killed submit ended {final['state']!r} with {len(final['result_refs'])} results")
    seen = require_seen(cfg)
    counts = [(seen.model_calls(f"{marker}-{i}"), seen.stored(f"{marker}-{i}")) for i in range(len(keys))]
    ensure(all(c == (1, 1) for c in counts), f"(model calls, stored results) per job: {counts}, expected (1, 1) each")


@pytest.fixture(scope="module", params=["temporal", "postgres", "cache"])
def dependency_restart(request, api, alice, tenant_a, cfg, chaos, model_delay):
    """A job is running (slow model, so it is mid-flight) when the dependency restarts."""
    target = request.param
    chaos.wait_ready(target, 5)
    ev = Evidence(marker=run_id(), n=N)
    with slow_model(model_delay, 15):
        ev.job_id = submit_ok(api, alice, translation(f"r-{ev.marker}", artifacts(tenant_a, ev.marker, N)))
        wait_running_items(api, alice, ev.job_id)
        ev.killed_at = time.monotonic()
        chaos.restart_dependency(target)
        poll_until_terminal(api, alice, ev.job_id, ev, cfg.recovery_s + 120)
        snapshot(cfg, ev)
    return target, ev


def test_a_job_survives_the_restart_of_a_dependency_under_the_same_id(dependency_restart, api, alice, tenant_a, record_property):
    target, ev = dependency_restart
    ensure(ev.final["state"] == "completed", f"after the {target} restart the job ended {ev.final['state']!r}, expected completed")
    ensure(len(ev.final["result_refs"]) == N and len(set(ev.final["result_refs"])) == N, "result_refs is not one distinct id per artifact")
    ensure(api.submit(alice, translation(f"r-{ev.marker}", artifacts(tenant_a, ev.marker, N))).json()["job_id"] == ev.job_id, "resubmitting the key gave another job")
    record_property("note", f"{target} restarted mid-job; finished {ev.done_at - ev.killed_at:.0f}s later")


def test_the_api_answers_cleanly_while_a_dependency_restarts(dependency_restart):
    target, ev = dependency_restart
    ensure(clean(ev.samples), f"a status request answered a 4xx, or a 5xx with internals in its body, while {target} restarted")


def test_no_work_is_done_twice_beyond_the_documented_retry_after_a_dependency_restart(dependency_restart, cfg):
    target, ev = dependency_restart
    require_seen(cfg)
    ensure(all(1 <= c <= 2 for c in ev.model_calls.values()), f"{target}: model calls per artifact {sorted(ev.model_calls.values())}, expected 1 or 2 (the retry)")
    ensure(all(1 <= c <= 2 for c in ev.stored.values()), f"{target}: results stored per artifact {sorted(ev.stored.values())}, expected 1 or 2 (the sink is at-least-once)")


def test_a_host_that_cannot_answer_is_503_with_retry_after_and_never_401(api, alice, tenant_a, chaos):
    chaos.wait_ready("host", 5)
    probe = f"{tenant_a}:translation:certify-host-outage"
    ensure(api.get(alice, probe).status_code == 404, "positive control: with the host up, a known token and an unknown job must be 404")
    seen, stop = [], threading.Event()

    def poll():   # already running when the host dies: a replacement host is back within a second or two
        while not stop.is_set():
            try:
                r = httpx.get(api.base + f"/v1/jobs/{probe}", headers={"authorization": f"Bearer {alice}"}, timeout=5)
                seen.append((r.status_code, r.headers.get("retry-after"), r.text.lower()))
            except httpx.TransportError:
                seen.append((None, None, ""))
            time.sleep(0.02)

    thread = threading.Thread(target=poll, daemon=True)
    thread.start()
    time.sleep(1)
    chaos.kill_pod("host", hard=True)
    chaos.wait_ready("host")
    time.sleep(2)
    stop.set()
    thread.join(10)
    outage = [s for s in seen if s[0] == 503]
    ensure(all(code in (None, 404, 503) for code, _, _ in seen), f"during a host outage the API answered {sorted({str(c) for c, _, _ in seen})}, expected 503 (never 401 or 500)")
    if not outage:
        raise NotCertifiable("the host came back before one request saw it down: the outage window was not observed")
    ensure(all(ra and ra.isdigit() for _, ra, _ in outage), "a 503 lacks a numeric Retry-After")
    ensure(not any(w in body for _, _, body in outage for w in LEAKS), "a 503 body carries internals")
    ensure(api.get(alice, probe).status_code == 404, "after the host returned, the same token is not accepted again")
