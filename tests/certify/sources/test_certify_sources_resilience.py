"""Resilience: disturb the pipeline while a pack_ingest job is running. Pass means the job still finishes, each document was processed
exactly once (every item present once and done, chunk ids identical to a clean ingest: nothing lost, nothing duplicated) and the
access rules are unchanged. Without a chaos hook the checks are not certified; a job that is over before it can be disturbed is not
certified either.

Parse results are cached by document content, so only the FIRST ingest of a fresh deployment really parses: the worker-parse kill
that lands in the middle of a parse is that first ingest (conftest.py runs it first). The other disturbances hit a job right after
it was accepted, while its activities run or wait.
"""
import pytest
from sources_kit import (
    A_DOCS,
    FINAL,
    HIDDEN_FROM_BOB,
    chunk_ids,
    create,
    eventually,
    finished,
    ingest,
    new_key,
    search,
    status,
    submit,
    wait_ready,
    wait_until,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("resilience")
IDS = [d.doc_id for d in A_DOCS]


def parsing_started_not_finished(st) -> bool:
    """Some documents are indexed and some are not: parse and index work is in progress."""
    states = {i["state"] for i in st["items"]}
    return st["state"] not in FINAL and "done" in states and states != {"done"}


def running(st) -> bool:
    return st["state"] not in FINAL


def disturbed_job(jobs, alice, chaos_action, ready, why) -> tuple[str, str]:
    key = new_key("chaos")
    job_id = submit(jobs, alice, IDS, key)
    try:
        wait_until(jobs, alice, job_id, lambda s: ready(s) or s["state"] in FINAL, timeout_s=300, every=0.2)
    except AssertionError:
        raise NotCertifiable(f"the job never reached the point to disturb ({why})") from None
    now = status(jobs, alice, job_id)
    if now is None or not ready(now):
        raise NotCertifiable(f"the job was over before it could be disturbed ({why}); a mid-parse kill needs a freshly installed deployment, "
                             "because parse results are cached by content")
    chaos_action()
    return job_id, key


def verify(jobs, retr, alice, bob, cfg, job_id, key, expected, note) -> None:
    st = finished(jobs, alice, job_id)
    bad = [(i["item_id"], i["error"]) for i in st["items"] if i["state"] != "done"]
    ensure(st["state"] == "completed", f"after the disturbance the job ended {st['state']}: {bad}")
    ensure(sorted(i["item_id"] for i in st["items"]) == sorted(IDS), "an item is lost or duplicated in the job's items")
    again = create(jobs, alice, IDS, key)
    ensure(again.status_code == 202 and again.json()["job_id"] == job_id, "the same key no longer maps to the same job")
    for d in A_DOCS:
        got = eventually(lambda d=d: chunk_ids(retr, alice, d), cfg.recovery_s, "search after the disturbance")
        ensure(len(set(got)) == len(got) and got, f"{d.doc_id!r}: no chunks, or duplicate chunk ids")
        if expected is not None:
            ensure(got == expected[("a", d.doc_id)], f"{d.doc_id!r}: chunk ids differ from a clean ingest ({len(got)} against {len(expected[('a', d.doc_id)])})")
    for d in HIDDEN_FROM_BOB:
        ensure(not [p for p in search(retr, bob, d.phrase) if p["citation"]["doc_id"] == d.doc_id], f"bob finds {d.doc_id!r} after the disturbance")
    note("note", f"{len(IDS)} items done once each; {sum(len(chunk_ids(retr, alice, d)) for d in A_DOCS)} chunks, ids identical to a clean ingest")


def kill(chaos, target):
    def run():
        chaos.kill_pod(target)
        chaos.wait_ready(target)
    return run


def test_killing_worker_parse_in_the_middle_of_the_first_parse_loses_and_duplicates_nothing(jobs, retr, alice, bob, cfg, chaos, record_property):
    chaos.wait_ready("worker-parse", 5)   # not certified without a hook; fails if the pod is not ready to begin with
    job_id, key = disturbed_job(jobs, alice, kill(chaos, "worker-parse"), parsing_started_not_finished, "some documents indexed, others still parsing")
    # the expected chunks are those of a clean ingest of the same documents now (parse results cached, the index step recomputed)
    verify(jobs, retr, alice, bob, cfg, job_id, key, None, record_property)
    during = {d.doc_id: chunk_ids(retr, alice, d) for d in A_DOCS}
    ensure(ingest(jobs, alice, IDS)["state"] == "completed", "a clean ingest after the kill did not complete")
    ensure({d.doc_id: chunk_ids(retr, alice, d) for d in A_DOCS} == during, "a clean re-ingest changed the chunk ids the killed run left")


@pytest.mark.parametrize("target", ["worker-parse", "worker-ingest", "job-api"])
def test_killing_a_pod_during_a_job_loses_and_duplicates_nothing(target, jobs, retr, alice, bob, ingested, cfg, chaos, record_property):
    chaos.wait_ready(target, 5)
    job_id, key = disturbed_job(jobs, alice, kill(chaos, target), running, "job still running")
    verify(jobs, retr, alice, bob, cfg, job_id, key, ingested, record_property)


@pytest.mark.parametrize("dependency", ["postgres", "temporal", "cache"])
def test_restarting_a_dependency_during_a_job_loses_and_duplicates_nothing(dependency, jobs, retr, alice, bob, ingested, cfg, chaos, record_property):
    chaos.wait_ready(dependency, 5)
    job_id, key = disturbed_job(jobs, alice, lambda: chaos.restart_dependency(dependency), running, "job still running")
    verify(jobs, retr, alice, bob, cfg, job_id, key, ingested, record_property)


def test_both_apis_are_ready_again_after_all_of_it(jobs, retr, cfg, chaos):
    chaos.wait_ready("job-api", 5)
    wait_ready(jobs, cfg.recovery_s)
    wait_ready(retr, cfg.recovery_s)
