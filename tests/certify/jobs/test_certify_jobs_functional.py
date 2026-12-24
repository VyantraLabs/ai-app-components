"""Functional contract of the job API: every documented route, success and error. Tokens are never echoed in an error."""
import re

import pytest
from jobs_kit import (
    STATES,
    artifacts,
    require_seen,
    run_id,
    slow_model,
    submit_ok,
    translation,
    wait_running_items,
    wait_terminal,
)

from aiplane.certify import NotCertifiable, ensure

pytestmark = pytest.mark.certify("functional")
UNKNOWN_ID = "{tenant}:translation:certify-no-such-job"


def submit_and_finish(api, alice, tenant, n=2, key=None):
    marker = run_id()
    job_id = submit_ok(api, alice, translation(key or f"f-{marker}", artifacts(tenant, marker, n)))
    return marker, job_id, wait_terminal(api, alice, job_id)


def test_health_is_open_and_ready_reports_every_check_ok(api):
    ensure(api.call("GET", "/healthz").status_code == 200, "/healthz is not 200 without a token")
    r = api.call("GET", "/readyz")
    ensure(r.status_code == 200 and r.json().get("status") == "ready", "/readyz is not 200 ready")
    ensure(all(v == "ok" for v in r.json()["checks"].values()), f"a readiness check is not ok: {r.json()['checks']}")


def test_submit_answers_202_with_the_documented_fields(api, alice, tenant_a):
    key = f"f-{run_id()}"
    r = api.submit(alice, translation(key, artifacts(tenant_a, key)))
    ensure(r.status_code == 202, f"submit answered {r.status_code}, expected 202")
    body = r.json()
    ensure(set(body) >= {"job_id", "type", "events_job_id", "status_url"}, f"answer lacks documented fields: {sorted(body)}")
    ensure(body["job_id"] == f"{tenant_a}:translation:{key}", "job id is not {tenant}:{type}:{idempotency_key}")
    ensure(body["type"] == "translation" and body["status_url"] == f"/v1/jobs/{body['job_id']}", "type or status_url wrong")
    ensure(re.fullmatch(r"j[0-9a-f]{32}", body["events_job_id"]) is not None, "events_job_id is not j + 32 hex characters")


def test_a_job_runs_to_completion_and_its_status_has_the_documented_shape(api, alice, tenant_a):
    _, job_id, status = submit_and_finish(api, alice, tenant_a, n=3)
    ensure(status["state"] == "completed" and status["percent"] == 100, f"final state {status['state']!r} percent {status['percent']}")
    ensure(status["job_id"] == job_id and status["type"] == "translation" and status["tenant_id"] == tenant_a, "identity fields wrong")
    ensure(re.fullmatch(r"j[0-9a-f]{32}", status["events_job_id"]) is not None, "events_job_id missing from the status")
    ensure(len(status["result_refs"]) == 3 and len(set(status["result_refs"])) == 3, "result_refs must hold one distinct id per artifact")
    ensure(len(status["items"]) == 3 and all(i["state"] == "done" for i in status["items"]), "every item must be done")
    ensure("source" not in status, "a worker answered, so the status must not say it came from the server's record")


def test_every_state_seen_while_polling_is_a_documented_state(api, alice, tenant_a):
    key = f"f-{run_id()}"
    job_id = submit_ok(api, alice, translation(key, artifacts(tenant_a, key, 4)))
    seen = set()
    for _ in range(200):
        s = api.get(alice, job_id).json()
        seen.add(s["state"])
        ensure(0 <= s["percent"] <= 100, "percent out of range")
        if s["state"] in STATES - {"queued", "running"}:
            break
    ensure(seen <= STATES, f"undocumented state {sorted(seen - STATES)}")


def test_the_same_key_is_the_same_job_before_and_after_it_finished(api, alice, tenant_a, cfg):
    marker = run_id()
    body = translation(f"f-{marker}", artifacts(tenant_a, marker, 2))
    first = submit_ok(api, alice, body)
    again = submit_ok(api, alice, body)
    ensure(first == again, "a repeated key gave another job id")
    wait_terminal(api, alice, first)
    ensure(submit_ok(api, alice, body) == first, "a repeated key after completion gave another job id")
    other_inputs = translation(f"f-{marker}", artifacts(tenant_a, marker + "x", 1))
    ensure(submit_ok(api, alice, other_inputs) == first, "the same key with other inputs must still be the same job (the key names the job)")
    ensure(api.get(alice, first).json()["state"] == "completed", "the resubmits disturbed the finished job")


def test_a_different_key_is_a_different_job(api, alice, tenant_a):
    marker = run_id()
    ids = {submit_ok(api, alice, translation(f"f-{marker}-{i}", artifacts(tenant_a, f"{marker}{i}"))) for i in range(2)}
    ensure(len(ids) == 2, "two keys gave one job")


def test_a_resubmitted_job_ran_once(api, alice, tenant_a, cfg):
    seen = require_seen(cfg)
    marker = run_id()
    body = translation(f"f-{marker}", artifacts(tenant_a, marker, 2))
    job_id = submit_ok(api, alice, body)
    submit_ok(api, alice, body)
    wait_terminal(api, alice, job_id)
    submit_ok(api, alice, body)
    ensure(seen.model_calls(marker) == 2, f"{seen.model_calls(marker)} model calls for 2 artifacts submitted three times")
    ensure(seen.stored(marker) == 2, f"{seen.stored(marker)} results stored for 2 artifacts")


def test_the_result_is_stored_translated(api, alice, tenant_a, cfg):
    seen = require_seen(cfg)
    marker, _, status = submit_and_finish(api, alice, tenant_a, n=1)
    ensure(status["state"] == "completed", "job did not complete")
    ensure(seen.stored(marker) == 1, "the translated artifact did not reach the host's result sink exactly once")


BAD_BODIES = {
    "unknown type": {"type": "no-such-type", "idempotency_key": "k", "inputs": {}},
    "missing type": {"idempotency_key": "k", "inputs": {}},
    "missing key": {"type": "translation", "inputs": {}},
    "empty key": {"type": "translation", "idempotency_key": "", "inputs": {}},
    "key with a space": {"type": "translation", "idempotency_key": "a b", "inputs": {}},
    "key with a slash": {"type": "translation", "idempotency_key": "a/b", "inputs": {}},
    "key with a colon": {"type": "translation", "idempotency_key": "a:b", "inputs": {}},
    "key of 129 characters": {"type": "translation", "idempotency_key": "k" * 129, "inputs": {}},
    "key is a number": {"type": "translation", "idempotency_key": 7, "inputs": {}},
    "inputs is a list": {"type": "translation", "idempotency_key": "k", "inputs": []},
    "no language": {"type": "translation", "idempotency_key": "k", "inputs": {"artifacts": []}},
    "no artifacts": {"type": "translation", "idempotency_key": "k", "inputs": {"language": "fr"}},
    "artifacts is a string": {"type": "translation", "idempotency_key": "k", "inputs": {"artifacts": "x", "language": "fr"}},
    "artifact without content": {"type": "translation", "idempotency_key": "k", "inputs": {"artifacts": [{"artifact_id": "a"}], "language": "fr"}},
    "pack_ingest without doc_ids": {"type": "pack_ingest", "idempotency_key": "k", "inputs": {}},
}


@pytest.mark.parametrize("name", sorted(BAD_BODIES))
def test_a_bad_submit_is_422_and_creates_nothing(api, alice, tenant_a, name):
    r = api.submit(alice, BAD_BODIES[name])
    ensure(r.status_code == 422, f"{name}: answered {r.status_code}, expected 422")
    for job_type in ("translation", "pack_ingest"):
        ensure(api.get(alice, f"{tenant_a}:{job_type}:k").status_code == 404, f"{name}: a refused submit left a job behind")


def test_a_submit_that_is_not_json_is_422(api, alice):
    for content in (b"not json", b"[]", b"", b'"text"'):
        r = api.call("POST", "/v1/jobs", alice, content=content, headers={"content-type": "application/json"})
        ensure(r.status_code == 422, f"body {content!r}: answered {r.status_code}, expected 422")


def test_a_refused_submit_does_not_echo_the_input(api, alice, tenant_a):
    marker = f"secret-{run_id()}"
    r = api.submit(alice, {"type": "translation", "idempotency_key": "k", "inputs": {"artifacts": [{"artifact_id": marker, "content": marker}],
                                                                              "language": "fr", "extra": marker}})
    ensure(r.status_code == 422, f"answered {r.status_code}, expected 422")
    ensure(marker not in r.text, "the 422 body echoes the submitted input")


def test_artifacts_that_belong_to_a_session_are_refused(api, alice, tenant_a):
    art = {**artifacts(tenant_a, run_id())[0], "session_id": "some-session"}
    r = api.submit(alice, translation(f"f-{run_id()}", [art]))
    ensure(r.status_code == 422, f"answered {r.status_code}, expected 422 (session artifacts are translated by the job that made them)")


def test_tenant_and_user_in_the_body_are_ignored(api, alice, tenant_a, tenant_b):
    marker = run_id()
    body = translation(f"f-{marker}", artifacts(tenant_a, marker))
    body["inputs"].update({"tenant_id": tenant_b, "user_id": "someone-else", "roles": ["admin"], "artifact_type": "x"})
    body["tenant_id"] = tenant_b
    job_id = submit_ok(api, alice, body)
    ensure(job_id.startswith(f"{tenant_a}:"), "the job was created under a tenant taken from the body")
    ensure(wait_terminal(api, alice, job_id)["tenant_id"] == tenant_a, "the job's tenant came from the body")


def test_a_valid_correlation_id_is_accepted_and_a_malformed_one_is_422(api, alice, tenant_a):
    key = f"f-{run_id()}"
    ok = api.submit(alice, translation(key, artifacts(tenant_a, key)), headers={"X-Correlation-Id": "trace-1.a:b_c"})
    ensure(ok.status_code == 202, f"a valid X-Correlation-Id answered {ok.status_code}")
    for bad in ("has space", "x" * 129, "semi;colon"):
        r = api.submit(alice, translation(f"{key}b", artifacts(tenant_a, key)), headers={"X-Correlation-Id": bad})
        ensure(r.status_code == 422, f"X-Correlation-Id {bad[:10]!r} answered {r.status_code}, expected 422")


@pytest.mark.parametrize("method,path", [("POST", "/v1/jobs"), ("GET", "/v1/jobs/{job}"), ("POST", "/v1/jobs/{job}/cancel"),
                                         ("POST", "/v1/jobs/{job}/retry-item")])
def test_a_missing_or_bad_token_is_401_and_is_not_echoed(api, tenant_a, method, path):
    url = path.format(job=f"{tenant_a}:translation:certify-x")
    secret = f"not-a-token-{run_id()}"
    for headers in ({}, {"authorization": ""}, {"authorization": "Bearer"}, {"authorization": "Bearer "}, {"authorization": "Basic YTpi"},
                    {"authorization": f"Bearer {secret}"}):
        r = api.call(method, url, headers=headers, json={"type": "translation", "idempotency_key": "k", "item_id": "x", "inputs": {}})
        ensure(r.status_code == 401, f"{method} {path} with {sorted(headers.values())[:1] or 'no header'}: answered {r.status_code}, expected 401")
        ensure(secret not in r.text, "a 401 body echoes the token")


def test_unknown_routes_and_wrong_methods(api, alice, tenant_a):
    ensure(api.call("GET", "/v1/jobs", alice).status_code == 405, "GET /v1/jobs must be 405")
    ensure(api.call("PUT", "/v1/jobs", alice).status_code == 405, "PUT /v1/jobs must be 405")
    ensure(api.call("DELETE", f"/v1/jobs/{tenant_a}:translation:x", alice).status_code == 405, "DELETE a job must be 405")
    ensure(api.call("GET", "/v1/nothing", alice).status_code == 404, "an unknown route must be 404")


def test_an_unknown_or_malformed_job_id_is_404(api, alice, tenant_a):
    for job_id in (UNKNOWN_ID.format(tenant=tenant_a), f"{tenant_a}:translation:", "nonsense", f"{tenant_a}:", f"{tenant_a}:no-type:k", "%20"):
        for call in (lambda j: api.get(alice, j), lambda j: api.cancel(alice, j), lambda j: api.retry_item(alice, j, {"item_id": "x"})):
            r = call(job_id)
            ensure(r.status_code == 404, f"job id {job_id!r}: answered {r.status_code}, expected 404")


def test_cancel_stops_a_running_job_cooperatively(api, alice, tenant_a, model_delay):
    marker = run_id()
    with slow_model(model_delay, 12):
        job_id = submit_ok(api, alice, translation(f"f-{marker}", artifacts(tenant_a, marker, 8)))
        wait_running_items(api, alice, job_id)
        r = api.cancel(alice, job_id)
        ensure(r.status_code == 202 and r.json() == {"job_id": job_id, "requested": "cancel"}, f"cancel answered {r.status_code} {r.json()}")
        final = wait_terminal(api, alice, job_id, 90)
    ensure(final["state"] == "cancelled", f"final state {final['state']!r}, expected cancelled")
    ensure(len(final["result_refs"]) < 8, "a cancelled job still produced every result: no item was held back")


def test_cancel_of_a_finished_job_and_twice_are_clean(api, alice, tenant_a):
    _, job_id, status = submit_and_finish(api, alice, tenant_a, n=1)
    ensure(status["state"] == "completed", "job did not complete")
    for _ in range(2):
        r = api.cancel(alice, job_id)
        ensure(r.status_code in (202, 409), f"cancel of a finished job answered {r.status_code}, expected 202 or 409 (never a 5xx)")
    ensure(api.get(alice, job_id).json()["state"] == "completed", "cancelling a finished job changed its state")


def test_retry_item_is_for_map_reduce_jobs_only(api, alice, tenant_a):
    _, job_id, _ = submit_and_finish(api, alice, tenant_a, n=1)
    r = api.retry_item(alice, job_id, {"item_id": "x"})
    ensure(r.status_code == 409, f"retry-item on a translation job answered {r.status_code}, expected 409")
    ensure(api.retry_item(alice, job_id, {}).status_code == 422, "retry-item without item_id must be 422")
    ensure(api.call("POST", f"/v1/jobs/{job_id}/retry-item", alice, content=b"x").status_code == 422, "retry-item with a non-JSON body must be 422")


def test_retry_item_on_a_failed_item_of_a_map_reduce_job(api):
    raise NotCertifiable("needs a map_reduce job type (a domain pack's recipe); the durable-jobs shape ships only translation and pack_ingest")


def test_job_events_reach_the_host(api):
    raise NotCertifiable("job events leave through NATS or the bridge; shape B runs with events off (config.events: off), so no event is observable")
