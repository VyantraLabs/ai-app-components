"""Individual use: retrieval alone (shape A) is enough. Every other check in this suite ran with only the retrieval URL."""
import pytest

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("temporal", "nats", "redis", "centrifugo", "minio")


def test_readiness_depends_on_nothing_but_retrieval_s_own_stores(api):
    body = api.call("GET", "/readyz").json()
    ensure(body.get("status") == "ready", "not ready")
    ensure(not [c for c in body["checks"] if c in NOT_NEEDED], f"readiness checks depend on other components: {sorted(body['checks'])}")
