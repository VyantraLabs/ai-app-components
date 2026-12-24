"""Individual use: the chat API works with only its own stores. Retrieval is in-process and the answer goes to the real-time server
directly, so neither the retrieval API nor the bridge is needed to answer a turn. Without chaos targets for them these are not certified."""
import pytest
from agents_kit import marker

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("temporal", "minio", "s3", "retrieval", "bridge")


def test_readiness_depends_on_no_other_component(chat):
    body = chat.call("GET", "/readyz").json()
    ensure(body.get("status") == "ready", "not ready")
    ensure(not [c for c in body["checks"] if c in NOT_NEEDED], f"readiness checks depend on other components: {sorted(body['checks'])}")


@pytest.mark.parametrize("neighbour", ["retrieval", "bridge"])
def test_a_turn_is_answered_with_the_neighbouring_component_stopped(chat, alice, cfg, chaos, neighbour):
    chaos.wait_ready(neighbour, 5)
    chaos.scale(neighbour, 0)
    try:
        body = chat.answer(alice, f"{cfg.chat.question} {marker()}", cfg.chat.session)
        ensure(body["text"], f"no answer with the {neighbour} stopped")
    finally:
        chaos.scale(neighbour, 1)
