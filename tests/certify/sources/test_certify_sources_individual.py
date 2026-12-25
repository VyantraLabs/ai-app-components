"""Individual use: shape F alone (job API, retrieval API, workers incl. worker-parse, staging bucket) is enough."""
import pytest
from sources_kit import wait_ready

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("nats", "centrifugo", "bridge")


def test_neither_api_depends_on_events_or_real_time(jobs, retr, cfg):
    wait_ready(jobs, 5)
    for name, api in (("job API", jobs), ("retrieval API", retr)):
        body = api.call("GET", "/readyz").json()
        ensure(body.get("status") == "ready", f"{name} not ready")
        ensure(not [c for c in body["checks"] if any(w in c for w in NOT_NEEDED)], f"{name} readiness depends on {sorted(body['checks'])}")


def test_the_pipeline_works_with_only_the_two_urls_the_suite_was_given(jobs, retr, ingested):
    ensure(len(ingested) == 7 and all(ingested.values()), "ingest through the job API and search through retrieval did not give every document")
