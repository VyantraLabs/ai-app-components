import pytest
from conftest import FakeRetriever
from fastapi.testclient import TestClient

from aiplane.agents import (
    AgentDeps,
    AgentRuntime,
    SessionBudget,
    StaticSessionContext,
    create_app,
)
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
            session_context=StaticSessionContext(None, audience=["u1"]),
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


@pytest.mark.parametrize(("port", "status", "detail"), [
    ("outsiders", 403, "not_a_session_member"),
    ("down", 503, "session membership could not be checked"),
])
def test_api_refuses_a_turn_it_cannot_admit(cfg, port, status, detail, caplog):
    class Down(StaticSessionContext):
        async def audience(self, tenant_id, session_id):
            raise KeyError("password in the port error")

    llm = FakeLLM(lambda m, model, schema: "Fine [E1].")
    rt = AgentRuntime(
        AgentDeps(
            llm=llm, limiter=InMemoryTokenLimiter(), config=cfg, retriever=FakeRetriever(),
            principals=InMemoryPrincipalResolver({}),
            session_context=StaticSessionContext(None, audience=["u9"]) if port == "outsiders" else Down(None),
        )
    )
    verifier = InMemoryTokenVerifier({"tok": Identity(tenant_id="t1", user_id="u1")})
    body = {"conversation_id": "c", "session_id": "secret-session", "message": "capital?", "persona_id": "risk"}
    response = TestClient(create_app(rt, verifier)).post(
        "/v1/chat/turns", json=body, headers={"Authorization": "Bearer tok"}
    )
    assert (response.status_code, response.json()) == (status, {"detail": detail})
    assert llm.calls == [] and "password" not in caplog.text and "secret-session" not in caplog.text
