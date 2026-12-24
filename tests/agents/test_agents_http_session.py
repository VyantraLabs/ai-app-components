"""The chat path with the real HTTP session adapter: members get in, everything else is refused."""
import logging

import httpx
import pytest
from conftest import FakeRetriever
from fastapi.testclient import TestClient

from aiplane.agents import AgentDeps, AgentRuntime, create_app
from aiplane.core.adapters.http import HttpSessionContext
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity
from aiplane.limiter import InMemoryTokenLimiter

TOKEN = "tok-never-logged"


def chat(cfg, handler):
    llm = FakeLLM(lambda m, model, schema: "Fine [E1].")
    runtime = AgentRuntime(
        AgentDeps(
            llm=llm, limiter=InMemoryTokenLimiter(), config=cfg, retriever=FakeRetriever(),
            principals=InMemoryPrincipalResolver({}),
            session_context=HttpSessionContext("http://host", transport=httpx.MockTransport(handler)),
        )
    )
    verifier = InMemoryTokenVerifier({TOKEN: Identity(tenant_id="acme", user_id="alice")})
    body = {"conversation_id": "c", "session_id": "s-acme", "message": "capital?", "persona_id": "risk"}
    response = TestClient(create_app(runtime, verifier)).post(
        "/v1/chat/turns", json=body, headers={"Authorization": f"Bearer {TOKEN}"}
    )
    return llm, response


def host(members=("alice", "bob"), tenant="acme", status=200):
    def handler(req):
        return httpx.Response(status, json={"tenant_id": tenant, "session_id": "s-acme", "audience": list(members)})

    return handler


def test_a_member_gets_an_answer(cfg):
    llm, response = chat(cfg, host())
    assert response.status_code == 200 and llm.calls


@pytest.mark.parametrize("handler", [
    host(members=("bob",)),                         # not a member
    host(members=()),                               # the host says nobody is in the session
    host(status=404),                               # unknown session
])
def test_everyone_else_is_refused_and_no_model_runs(cfg, handler, caplog):
    caplog.set_level(logging.DEBUG)
    llm, response = chat(cfg, handler)
    assert (response.status_code, response.json()) == (403, {"detail": "not_a_session_member"})
    assert llm.calls == [] and TOKEN not in caplog.text and "bob" not in caplog.text


@pytest.mark.parametrize("handler", [
    host(status=500),
    host(tenant="globex"),                          # another tenant's answer
    lambda req: httpx.Response(200, content=b"{"),  # malformed
])
def test_a_host_that_fails_or_lies_denies(cfg, handler, caplog):
    caplog.set_level(logging.DEBUG)
    llm, response = chat(cfg, handler)
    assert (response.status_code, response.json()) == (503, {"detail": "session membership could not be checked"})
    assert response.headers["retry-after"] == "5"   # a 503 tells the client when to retry
    assert llm.calls == [] and TOKEN not in caplog.text and "alice" not in caplog.text and "bob" not in caplog.text


class _HostDown:
    async def verify(self, token):
        raise httpx.ConnectError("host unreachable")


def test_a_host_that_cannot_verify_the_token_is_503_not_401(cfg):
    runtime = AgentRuntime(AgentDeps(
        llm=FakeLLM(lambda m, model, schema: "x"), limiter=InMemoryTokenLimiter(), config=cfg, retriever=FakeRetriever(),
        principals=InMemoryPrincipalResolver({}),
    ))
    body = {"conversation_id": "c", "session_id": "s-acme", "message": "capital?", "persona_id": "risk"}
    response = TestClient(create_app(runtime, _HostDown())).post("/v1/chat/turns", json=body, headers={"Authorization": f"Bearer {TOKEN}"})
    assert (response.status_code, response.json()) == (503, {"detail": "token could not be checked"})
    assert response.headers["retry-after"] == "5"
