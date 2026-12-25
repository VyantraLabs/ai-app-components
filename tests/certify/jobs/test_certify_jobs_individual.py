"""Individual use: the job API with its workers alone (shape B) is enough. Every other check in this suite ran with the job URL only
(`urls.seen` is optional and only counts calls)."""
import pytest
from jobs_kit import artifacts, run_id, submit_ok, translation, wait_terminal

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("nats", "centrifugo", "minio", "s3")


def test_readiness_depends_on_nothing_but_the_job_apis_own_dependencies(api):
    body = api.call("GET", "/readyz").json()
    ensure(body.get("status") == "ready", "not ready")
    ensure(not [c for c in body["checks"] if c in NOT_NEEDED], f"readiness checks depend on other components: {sorted(body['checks'])}")
    ensure(set(body["checks"]) <= {"temporal", "redis", "pg"}, f"unexpected readiness checks: {sorted(body['checks'])}")


def test_the_job_url_serves_no_other_component(api, alice):
    for method, path in (("POST", "/v1/search"), ("POST", "/v1/chat/turns"), ("GET", "/v1/documents/x/outline")):
        ensure(api.call(method, path, alice, json={}).status_code == 404, f"{method} {path} is served by the job API's URL")


def test_the_job_api_alone_runs_a_job_end_to_end(api, alice, tenant_a):
    marker = run_id()
    final = wait_terminal(api, alice, submit_ok(api, alice, translation(f"n-{marker}", artifacts(tenant_a, marker))))
    ensure(final["state"] == "completed", f"a job did not complete on the shape: {final['state']!r}")
