"""Resilience: disturb the pipeline while a pack_ingest job is running. Pass means the job still finishes, each document was processed
exactly once (every item present once and done, chunk ids identical to a clean ingest: nothing lost, nothing duplicated) and the
access rules are unchanged. Without a chaos hook the checks are not certified; a job that ends before it can be disturbed is not
certified either (the disturbance did not happen mid-flight)."""
import pytest
from sources_kit import (
    A_DOCS,
    FINAL,
    HIDDEN_FROM_BOB,
    Api,
    chunk_ids,
    create,
    eventually,
    finished,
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


def mid_flight(st) -> bool:
    """Some documents are indexed and some are not: parse and index work is in progress."""
    states = {i["state"] for i in st["items"]}
    return st["state"] not in FINAL and "done" in states and states != {"done"}


def disturb_and_verify(jobs: Api, retr: Api, alice, bob, ingested, cfg, disturb, note):
    key = new_key("chaos")
    job_id = submit(jobs, alice, IDS, key)
    try:
        wait_until(jobs, alice, job_id, lambda s: mid_flight(s) or s["state"] in FINAL, timeout_s=300, every=0.5)
    except AssertionError:
        raise NotCertifiable("the job never showed indexed and unindexed documents together, so it could not be disturbed mid-flight") from None
    if status(jobs, alice, job_id)["state"] in FINAL:
        raise NotCertifiable("the job finished before it could be disturbed mid-flight")
    disturb()
    st = finished(jobs, alice, job_id)
    got = [i["item_id"] for i in st["items"]]
    ensure(st["state"] == "completed", f"after the disturbance the job ended {st['state']}: {[(i['item_id'], i['error']) for i in st['items'] if i['state'] != 'done']}")
    ensure(sorted(got) == sorted(IDS), "an item is lost or duplicated in the job's items")
    ensure(all(i["state"] == "done" for i in st["items"]), "an item is not done")
    again = create(jobs, alice, IDS, key)
    ensure(again.status_code == 202 and again.json()["job_id"] == job_id, "the same key no longer maps to the same job")
    for d in A_DOCS:
        ids = eventually(lambda d=d: chunk_ids(retr, alice, d), cfg.recovery_s, "search after the disturbance")
        ensure(ids == ingested[("a", d.doc_id)], f"{d.doc_id!r}: chunk ids differ from a clean ingest ({len(ids)} against {len(ingested[('a', d.doc_id)])})")
    for d in HIDDEN_FROM_BOB:
        ensure(not [p for p in search(retr, bob, d.phrase) if p["citation"]["doc_id"] == d.doc_id], f"bob finds {d.doc_id!r} after the disturbance")
    note("note", f"job {len(IDS)} documents, {sum(len(v) for k, v in ingested.items() if k[0] == 'a')} chunks identical after the disturbance")


def kill(chaos, target):
    def run():
        chaos.kill_pod(target)
        chaos.wait_ready(target)
    return run


@pytest.mark.parametrize("target", ["worker-parse", "worker-ingest", "job-api"])
def test_killing_a_pod_mid_job_loses_and_duplicates_nothing(target, jobs, retr, alice, bob, ingested, cfg, chaos, record_property):
    chaos.wait_ready(target, 5)   # not certified without a hook; fails if the pod is not ready to begin with
    disturb_and_verify(jobs, retr, alice, bob, ingested, cfg, kill(chaos, target), record_property)


@pytest.mark.parametrize("dependency", ["postgres", "temporal", "cache"])
def test_restarting_a_dependency_mid_job_loses_and_duplicates_nothing(dependency, jobs, retr, alice, bob, ingested, cfg, chaos, record_property):
    chaos.wait_ready(dependency, 5)
    disturb_and_verify(jobs, retr, alice, bob, ingested, cfg, lambda: chaos.restart_dependency(dependency), record_property)


def test_both_apis_are_ready_again_after_all_of_it(jobs, retr, cfg, chaos):
    chaos.wait_ready("job-api", 5)
    wait_ready(jobs, cfg.recovery_s)
    wait_ready(retr, cfg.recovery_s)
