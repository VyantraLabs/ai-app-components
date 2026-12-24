"""Upgrade: the old version with finished and running jobs in place, then the current one. Same jobs, same ids, no job run again."""
import time

import httpx
import pytest
from jobs_kit import (
    Seen,
    artifacts,
    run_id,
    slow_model,
    submit_ok,
    translation,
    wait_running_items,
    wait_terminal,
)

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def wait_ready(api, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if api.call("GET", "/readyz").status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise AssertionError(f"/readyz not 200 within {timeout_s:.0f}s")


def test_finished_jobs_and_their_keys_survive_an_upgrade(api, alice, tenant_a, cfg, upgrade):
    upgrade.prepare_old()   # the hook installs the old version
    wait_ready(api, cfg.recovery_s)
    marker = run_id()
    body = translation(f"u-{marker}", artifacts(tenant_a, marker, 2))
    job_id = submit_ok(api, alice, body)
    before = wait_terminal(api, alice, job_id)
    ensure(before["state"] == "completed", "before the upgrade: the job did not complete")
    calls = None
    if "seen" in cfg.urls:
        calls = Seen(cfg.urls["seen"]).model_calls(marker)
    upgrade.upgrade()
    wait_ready(api, cfg.recovery_s)
    after = api.get(alice, job_id)
    ensure(after.status_code == 200, f"after the upgrade the job answers {after.status_code}")
    ensure({k: after.json()[k] for k in ("state", "percent", "result_refs", "type", "tenant_id")} == {k: before[k] for k in ("state", "percent", "result_refs", "type", "tenant_id")},
           "the finished job's status changed across the upgrade")
    ensure(submit_ok(api, alice, body) == job_id, "the same key gave another job after the upgrade")
    if calls is not None:
        ensure(Seen(cfg.urls["seen"]).model_calls(marker) == calls, "the upgrade, or a resubmit after it, ran a finished job again")
    again = f"u-{run_id()}"
    ensure(wait_terminal(api, alice, submit_ok(api, alice, translation(again, artifacts(tenant_a, again))))["state"] == "completed",
           "a new job does not complete on the upgraded version")


def test_a_job_running_during_the_upgrade_finishes(api, alice, tenant_a, cfg, upgrade, model_delay):
    upgrade.prepare_old()
    wait_ready(api, cfg.recovery_s)
    marker = run_id()
    with slow_model(model_delay, 20):
        job_id = submit_ok(api, alice, translation(f"u-{marker}", artifacts(tenant_a, marker, 2)))
        wait_running_items(api, alice, job_id)
        upgrade.upgrade()
        wait_ready(api, cfg.recovery_s)
        final = wait_terminal(api, alice, job_id, cfg.recovery_s + 180)
    ensure(final["state"] == "completed" and len(set(final["result_refs"])) == 2, f"the job running during the upgrade ended {final['state']!r}")
