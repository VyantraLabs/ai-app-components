"""Individual use: the connector routes need the job API with PostgreSQL, Temporal and the cache, and nothing else. Every other check in
this suite ran against that shape only (shapes/connectors.yaml: no worker, no bridge, no model gateway call)."""
import pytest

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("nats", "centrifugo", "minio")


def test_readiness_depends_on_nothing_but_the_job_apis_own_stores(api, routes):
    body = api.call("GET", "/readyz").json()
    ensure(body.get("status") == "ready", "not ready")
    ensure(not [c for c in body["checks"] if c in NOT_NEEDED], f"readiness checks depend on other components: {sorted(body['checks'])}")
