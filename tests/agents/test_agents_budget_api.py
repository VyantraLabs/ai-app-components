from conftest import FakeRetriever
from fastapi.testclient import TestClient

from aiplane.agents import AgentDeps, AgentRuntime, SessionBudget, create_app
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, Usage
from aiplane.limiter import InMemoryTokenLimiter


def test_degradation_order():
    b = SessionBudget(1000)
    assert b.degradation("t", "s") == "normal"
    b.record("t", "s", Usage(prompt_tokens=700, completion_tokens=100))
    assert b.degradation("t", "s") == "pause_insights"
    b.record("t", "s", Usage(prompt_tokens=100))
    assert b.degradation("t", "s") == "pause_interim_translation"
    assert b.degradation("t", "other") == "normal" and b.degradation("t2", "s") == "normal"


def test_api_chat_turn_and_auth(cfg):
    llm = FakeLLM(lambda m, model, schema: "Fine [E1].")
    rt = AgentRuntime(
        AgentDeps(
            llm=llm, limiter=InMemoryTokenLimiter(), config=cfg, retriever=FakeRetriever(),
            principals=InMemoryPrincipalResolver({}),
        )
    )
    verifier = InMemoryTokenVerifier({"tok": Identity(tenant_id="t1", user_id="u1", session_id="s1")})
    client = TestClient(create_app(rt, verifier))
    body = {"conversation_id": "c", "session_id": "s1", "message": "capital?", "persona_id": "risk"}
    assert client.post("/v1/chat/turns", json=body).status_code == 401
    assert client.post("/v1/chat/turns", json=body, headers={"Authorization": "Bearer bad"}).status_code == 401
    ok = client.post("/v1/chat/turns", json=body, headers={"Authorization": "Bearer tok"})
    assert ok.status_code == 200 and ok.json()["grounded"] is True
    body["persona_id"] = "nope"
    assert client.post("/v1/chat/turns", json=body, headers={"Authorization": "Bearer tok"}).status_code == 404
