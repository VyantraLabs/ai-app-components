"""Chat API: a rejected token is 401, a host that cannot say is 503; no model runs either way."""
from conftest import FakeRetriever
from fastapi.testclient import TestClient
from support.auth_cases import TOKEN, cases, check_outcome, debug

from aiplane.agents import AgentDeps, AgentRuntime, create_app
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.limiter import InMemoryTokenLimiter


@cases
def test_chat(cfg, status, make, caplog):
    debug(caplog)
    llm = FakeLLM(lambda m, model, schema: "x")
    runtime = AgentRuntime(AgentDeps(
        llm=llm, limiter=InMemoryTokenLimiter(), config=cfg, retriever=FakeRetriever(),
        principals=InMemoryPrincipalResolver({}),
    ))
    body = {"conversation_id": "c", "session_id": "s", "message": "hi", "persona_id": "risk"}
    response = TestClient(create_app(runtime, make())).post(
        "/v1/chat/turns", json=body, headers={"Authorization": f"Bearer {TOKEN}"}
    )
    check_outcome(response, status, caplog)
    assert llm.calls == []


def test_a_caller_without_a_token_gets_401_before_the_body_is_checked(cfg):
    runtime = AgentRuntime(AgentDeps(
        llm=FakeLLM(lambda m, model, schema: "x"), limiter=InMemoryTokenLimiter(), config=cfg,
        retriever=FakeRetriever(), principals=InMemoryPrincipalResolver({}),
    ))
    response = TestClient(create_app(runtime, InMemoryTokenVerifier({}))).post("/v1/chat/turns", json={"nonsense": 1})
    assert response.status_code == 401
