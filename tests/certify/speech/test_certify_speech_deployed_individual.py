"""Individual use: the transcript route needs only the job API and PostgreSQL. Every other deployed check ran with that URL alone."""
import httpx
import pytest

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("centrifugo", "nats", "minio")


def test_readiness_depends_on_no_realtime_bus_or_object_store(api):
    body = httpx.get(api.base + "/readyz", timeout=10).json()
    ensure(body.get("status") == "ready", "not ready")
    ensure(not [c for c in body["checks"] if c in NOT_NEEDED], f"readiness depends on components speech does not need: {sorted(body['checks'])}")
    ensure("postgres" in body["checks"] or "pg" in str(sorted(body["checks"])).lower(), f"readiness does not check PostgreSQL: {sorted(body['checks'])}")


def test_the_transcript_is_served_with_no_engine_no_livekit_and_no_realtime_service(api, alice, seeded, contract):
    ensure(len(api.rows(contract.member_session, alice)) == len(contract.visible), "the transcript is not served")
