"""Tenant isolation and access rules. A job is visible to its creator (or, for a session job, to the session's members) and to nobody else.

Every "refused" check has a positive control: the owner reaches the same job in the same way. Another tenant's job and a job that does not
exist must look the same (status and body): no existence leak.
"""
import hashlib

import pytest
from jobs_kit import (
    TERMINAL,
    artifacts,
    run_id,
    slow_model,
    submit_ok,
    translation,
    wait_for,
    wait_running_items,
    wait_terminal,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("isolation")


def actions(api):
    return {"get": lambda t, j: api.get(t, j), "cancel": lambda t, j: api.cancel(t, j),
            "retry-item": lambda t, j: api.retry_item(t, j, {"item_id": "x"})}


def alices_job(api, alice, tenant_a, n=1):
    marker = run_id()
    job_id = submit_ok(api, alice, translation(f"i-{marker}", artifacts(tenant_a, marker, n)))
    return marker, job_id


def test_another_tenant_cannot_get_cancel_or_retry_a_job_and_it_looks_like_no_job(api, alice, carol, tenant_a, tenant_b):
    _, job_id = alices_job(api, alice, tenant_a)
    wait_terminal(api, alice, job_id)
    unknown_same_prefix = f"{tenant_b}:translation:certify-never-created"
    for name, call in actions(api).items():
        refused = call(carol, job_id)
        nothing = call(carol, unknown_same_prefix)
        ensure(refused.status_code == 404, f"{name}: another tenant got {refused.status_code}, expected 404")
        ensure((refused.status_code, refused.json()) == (nothing.status_code, nothing.json()),
               f"{name}: another tenant's job answers differently from a job that does not exist (existence leak)")
        ensure(job_id not in refused.text and tenant_a not in refused.text, f"{name}: the refusal names the job or its tenant")
    ensure(api.get(alice, job_id).status_code == 200, "positive control: the owner cannot read the job")


def test_the_other_tenants_prefixed_ids_are_not_a_way_in(api, alice, carol, tenant_a, tenant_b):
    _, job_id = alices_job(api, alice, tenant_a)
    key = job_id.rsplit(":", 1)[1]
    for guess in (f"{tenant_b}:translation:{key}", f"{tenant_b}:{job_id}", f"{job_id} ", f"{tenant_a}:translation:{key}"):
        r = api.get(carol, guess)
        ensure(r.status_code == 404, f"id {guess[:30]!r} answered {r.status_code} to the other tenant, expected 404")
    ensure(api.get(alice, job_id).status_code == 200, "positive control: the owner cannot read the job")


def test_the_same_key_in_two_tenants_is_two_unrelated_jobs(api, alice, carol, tenant_a, tenant_b):
    marker = run_id()
    key = f"i-{marker}"
    a = submit_ok(api, alice, translation(key, artifacts(tenant_a, f"A{marker}", 2)))
    b = submit_ok(api, carol, translation(key, artifacts(tenant_b, f"B{marker}", 1)))
    ensure(a != b and a.startswith(f"{tenant_a}:") and b.startswith(f"{tenant_b}:"), "one key gave the same job to two tenants")
    sa, sb = wait_terminal(api, alice, a), wait_terminal(api, carol, b)
    ensure(len(sa["result_refs"]) == 2 and len(sb["result_refs"]) == 1, "a tenant's job carries the other tenant's items")
    ensure(not set(sa["result_refs"]) & set(sb["result_refs"]), "two tenants' results share an artifact id")


def test_an_artifact_of_another_tenant_is_not_translated(api, alice, tenant_a, tenant_b):
    marker = run_id()
    job_id = submit_ok(api, alice, translation(f"i-{marker}", artifacts(tenant_b, marker)))
    final = wait_terminal(api, alice, job_id)
    ensure(final["state"] == "failed" and not final["result_refs"], f"a job over another tenant's artifact ended {final['state']!r} with results")


def test_a_user_of_the_same_tenant_cannot_get_cancel_or_retry_a_personal_job(api, alice, bob, tenant_a):
    _, job_id = alices_job(api, alice, tenant_a)
    wait_terminal(api, alice, job_id)
    for name, call in actions(api).items():
        r = call(bob, job_id)
        nothing = call(bob, f"{tenant_a}:translation:certify-never-created")
        ensure(r.status_code == 404, f"{name}: the unauthorised user got {r.status_code}, expected 404")
        ensure((r.status_code, r.json()) == (nothing.status_code, nothing.json()), f"{name}: refusal differs from an unknown job")
    ensure(api.get(alice, job_id).status_code == 200, "positive control: the creator cannot read the job")


def test_the_other_users_cancel_does_not_stop_the_job(api, alice, bob, carol, tenant_a, model_delay):
    marker = run_id()
    with slow_model(model_delay, 10):
        job_id = submit_ok(api, alice, translation(f"i-{marker}", artifacts(tenant_a, marker, 2)))
        wait_running_items(api, alice, job_id)
        ensure(api.cancel(bob, job_id).status_code == 404 and api.cancel(carol, job_id).status_code == 404, "a stranger's cancel was accepted")
        final = wait_terminal(api, alice, job_id, 90)
    ensure(final["state"] == "completed" and len(final["result_refs"]) == 2, f"the job ended {final['state']!r}: a refused cancel took effect")


def test_the_unauthorised_user_has_a_job_of_his_own_and_alice_cannot_see_it(api, alice, bob, tenant_a):
    marker = run_id()
    job_id = submit_ok(api, bob, translation(f"i-{marker}", artifacts(tenant_a, marker)))
    ensure(api.get(bob, job_id).status_code == 200, "positive control: bob cannot read his own job")
    ensure(api.get(alice, job_id).status_code == 404, "alice reads a personal job of bob")


def need_sessions(cfg):
    if not (cfg.sessions.shared and cfg.sessions.closed):
        raise NotCertifiable("no sessions configured (sessions.shared: both users are members, sessions.closed: neither)")
    return cfg.sessions.shared, cfg.sessions.closed


def test_a_session_job_is_for_the_sessions_members_only(api, cfg, alice, bob, carol, tenant_a):
    shared, _ = need_sessions(cfg)
    marker = run_id()
    r = api.submit(alice, translation(f"i-{marker}", artifacts(tenant_a, marker), session_id=shared))
    ensure(r.status_code == 202, f"a member could not start a job in the session: {r.status_code}")
    job_id = r.json()["job_id"]
    ensure(api.get(alice, job_id).status_code == 200, "positive control: the creator cannot read the session job")
    ensure(api.get(bob, job_id).status_code == 200, "a member of the session cannot read its job")
    ensure(api.get(carol, job_id).status_code == 404, "a user of another tenant reads a session job")
    wait_terminal(api, alice, job_id)


def test_only_a_member_may_start_a_job_in_a_session_and_nothing_is_created(api, cfg, alice, carol, tenant_a, tenant_b):
    shared, closed = need_sessions(cfg)
    marker = run_id()
    for who, tenant, session, label in ((alice, tenant_a, closed, "a session nobody belongs to"), (carol, tenant_b, shared, "another tenant's session")):
        key = f"i-{marker}-{label.split()[0]}"
        r = api.submit(who, translation(key, artifacts(tenant, marker), session_id=session))
        ensure(r.status_code == 403 and r.json().get("detail") == "not_a_session_member", f"{label}: answered {r.status_code}, expected 403 not_a_session_member")
        ensure(api.get(who, f"{tenant}:translation:{key}").status_code == 404, f"{label}: a refused start left a job behind")


def test_a_session_member_who_is_not_the_creator_may_cancel_and_a_stranger_may_not(api, cfg, alice, bob, carol, tenant_a, model_delay):
    shared, _ = need_sessions(cfg)
    marker = run_id()
    with slow_model(model_delay, 10):
        job_id = submit_ok(api, alice, translation(f"i-{marker}", artifacts(tenant_a, marker, 2), session_id=shared))
        wait_running_items(api, alice, job_id)
        ensure(api.cancel(carol, job_id).status_code == 404, "a stranger cancelled a session job")
        ensure(api.cancel(bob, job_id).status_code == 202, "a member of the session could not cancel its job")
        final = wait_terminal(api, alice, job_id, 90)
    ensure(final["state"] in TERMINAL, "job did not end")


def test_no_response_exposes_a_fairness_key(api, alice, tenant_a):
    """The fairness key is a hash of the tenant id; it orders work and is not a client concept."""
    _, job_id = alices_job(api, alice, tenant_a)
    submitted = api.submit(alice, translation(job_id.rsplit(":", 1)[1], artifacts(tenant_a, "x")))
    status = api.get(alice, job_id)
    key = hashlib.sha256(tenant_a.encode()).hexdigest()[:32]
    for r in (submitted, status):
        text = (r.text + str(dict(r.headers))).lower()
        ensure(key not in text, "a response carries the tenant's fairness key")
        ensure("fairness" not in text and "priority" not in text, "a response carries fairness or priority fields")


def test_one_tenants_backlog_does_not_hold_back_another_tenant(api, alice, carol, tenant_a, tenant_b, model_delay):
    """A tenant at its cap queues its own jobs (`queued`); another tenant's job still runs at once."""
    marker = run_id()
    with slow_model(model_delay, 15):
        a_jobs = [submit_ok(api, alice, translation(f"i-{marker}-{n}", artifacts(tenant_a, f"{marker}a{n}"))) for n in range(7)]
        b_job = submit_ok(api, carol, translation(f"i-{marker}-b", artifacts(tenant_b, f"{marker}b")))
        try:
            wait_for(api, alice, a_jobs[-1], lambda s: s["state"] == "queued", 45)
        except AssertionError:
            raise NotCertifiable("7 jobs of one tenant never queued: the tenant job cap is above 6, so per-tenant fairness was not exercised") from None
        started = wait_for(api, carol, b_job, lambda s: s["state"] != "queued", 30)
        ensure(started["state"] == "running", f"the other tenant's job is {started['state']!r} while tenant A queues its own")
        for j in a_jobs:
            wait_terminal(api, alice, j, 300)
        ensure(wait_terminal(api, carol, b_job, 60)["state"] == "completed", "the other tenant's job did not complete")
