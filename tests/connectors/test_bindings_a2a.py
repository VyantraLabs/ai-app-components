"""A2A binding against an in-process fake agent."""
from __future__ import annotations

import asyncio
import json
import logging
import re

import httpx
import pytest
from connectors_helpers import IDENT, build
from protocol_fakes import A2A_TASK, A2aServer

from aiplane.connectors.bindings import a2a, executor_for
from aiplane.connectors.bindings.base import BindingConfigError
from aiplane.connectors.conformance import run_conformance
from aiplane.connectors.contracts import ConnectorDenied, ConnectorManifest
from aiplane.connectors.errors import ConnectorTimeout, ResponseTooLarge, UpstreamError
from aiplane.connectors.tools import ConnectorToolProvider

URL = "https://a2a.example.com/rpc"
STRING = {"type": "string"}
SCHEMA = {
    "type": "object", "properties": {"query": STRING, "context_id": STRING, "task_id": STRING},
    "required": ["query"], "additionalProperties": False,
}
SAMPLES = {"ask": {"query": "x"}, "act": {"query": "y"}}


def operation(name="ask", kind="search", **over):
    return {"name": name, "kind": kind, "description": "Ask the agent", "input_schema": SCHEMA, **over}


def manifest(*ops, **over):
    data = {
        "name": "helper_agent", "version": "1", "binding": "a2a", "base_url": URL,
        "allowed_hosts": ["a2a.example.com"], "auth_mode": "api_key",
        "operations": list(ops) or [operation(), operation("act", "action")],
    }
    return ConnectorManifest.model_validate({**data, **over})


async def invoke(server, m=None, op="ask", args=None, **kw):
    h, *_ = build(m or manifest(), server, confirmation_verifier=lambda *a: True)
    try:
        return await h.invoke(IDENT, "c1", op, args or {"query": "x"}, confirmation="yes", **kw)
    finally:
        await h.aclose()


def state(name, *texts, **over):
    status = {"state": name}
    if texts:
        status["message"] = {"messageId": "m9", "role": "ROLE_AGENT", "parts": [{"text": t} for t in texts]}
    return {"task": {"id": "task-1", "status": status, **over}}


async def test_conformance():
    findings = await run_conformance(manifest(), SAMPLES, httpx.MockTransport(A2aServer()))
    assert findings and not [f for f in findings if not f.ok]


async def test_request_shape():
    server = A2aServer()
    await invoke(server)
    await invoke(server, manifest(operation(binding_config={"tenant": "acme"})),
                 args={"query": "again", "context_id": "ctx-1", "task_id": "task-1"})
    first = server.requests[0]
    assert first.method == "POST" and str(first.url) == URL
    for key, value in {
        "content-type": "application/json", "accept": "application/json", "a2a-version": "1.0",
        "authorization": "Bearer tok-123",
    }.items():
        assert first.headers[key] == value
    bodies = [json.loads(r.content) for r in server.requests]
    ids = [b["params"]["message"].pop("messageId") for b in bodies]
    assert ids[0] != ids[1] and all(re.fullmatch("[0-9a-f]{32}", i) for i in ids)
    configuration = {"acceptedOutputModes": ["text/plain", "application/json"], "returnImmediately": False}
    assert bodies[0] == {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {
        "message": {"role": "ROLE_USER", "parts": [{"text": "x"}]}, "configuration": configuration}}
    assert bodies[1]["params"] == {
        "message": {"role": "ROLE_USER", "parts": [{"text": "again"}], "taskId": "task-1", "contextId": "ctx-1"},
        "configuration": configuration, "tenant": "acme",
    }


async def test_no_token_means_no_authorization_header():
    server = A2aServer()
    await invoke(server, manifest(auth_mode="none"))
    assert "authorization" not in server.requests[0].headers


async def test_completed_task():
    result = await invoke(A2aServer(), include_raw=True)
    assert [(p.chunk_id, p.text, p.score) for p in result.passages] == [
        ("helper_agent:task-1:0", "first hit", 1.0), ("helper_agent:task-1:1", "second hit", 0.5),
    ]
    cite = result.passages[0].citation
    assert (cite.doc_id, cite.external_source) == ("task-1", "helper_agent")
    assert result.raw == {"task": A2A_TASK} and result.next_cursor is None


async def test_message_result():
    message = {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hello"}, {"data": {"a": 1}}]}
    result = await invoke(A2aServer({"message": message}))
    assert [(p.chunk_id, p.text) for p in result.passages] == [("helper_agent:m1:0", "hello")]


async def test_completed_without_artifact_text_uses_the_status_message():
    result = await invoke(A2aServer(state("TASK_STATE_COMPLETED", "done", artifacts=[{"parts": [{"data": {}}]}])))
    assert [p.text for p in result.passages] == ["done"]


@pytest.mark.parametrize("name", ["TASK_STATE_INPUT_REQUIRED", "TASK_STATE_AUTH_REQUIRED"])
async def test_waiting_action_gives_the_question_and_a_cursor(name):
    server = A2aServer(state(name, "which one?", artifacts=[{"parts": [{"text": "partial"}]}]))
    result = await invoke(server, op="act")
    assert [p.text for p in result.passages] == ["which one?"]
    assert result.next_cursor == "task-1"


@pytest.mark.parametrize(("name", "message"), [
    ("TASK_STATE_INPUT_REQUIRED", "a2a task input_required"),
    ("TASK_STATE_AUTH_REQUIRED", "a2a task auth_required"),
])
async def test_waiting_search_raises_without_remote_text(name, message):
    with pytest.raises(UpstreamError) as exc:
        await invoke(A2aServer(state(name, "remote text")))
    assert str(exc.value) == f"{message} (status 200)"


async def test_search_tool_runs_with_a_query():
    server = A2aServer()
    h, _, registry, store = build(manifest(), server)
    try:
        tool = (await ConnectorToolProvider(h, registry, store).tools(IDENT))[0]
        passages = await tool.run({"query": "x"})
    finally:
        await h.aclose()
    assert [p.text for p in passages] == ["first hit", "second hit"]
    assert json.loads(server.requests[0].content)["params"]["message"]["parts"] == [{"text": "x"}]


async def test_completed_task_without_any_text_is_empty():
    assert (await invoke(A2aServer(state("TASK_STATE_COMPLETED")))).passages == []


@pytest.mark.parametrize("kind", ["task", "message"])
async def test_id_length_limit(kind):
    key = "id" if kind == "task" else "messageId"
    body = {"status": {"state": "TASK_STATE_COMPLETED"}, "parts": [{"text": "t"}]}
    await invoke(A2aServer({kind: {**body, key: "i" * 256}}))
    with pytest.raises(UpstreamError) as exc:
        await invoke(A2aServer({kind: {**body, key: "i" * 257}}))
    assert str(exc.value) == "invalid a2a result (status 200)"


@pytest.mark.parametrize(("name", "message"), [
    ("TASK_STATE_FAILED", "a2a task failed"),
    ("TASK_STATE_CANCELED", "a2a task canceled"),
    ("TASK_STATE_REJECTED", "a2a task rejected"),
    ("TASK_STATE_SUBMITTED", "a2a task not finished"),
    ("TASK_STATE_WORKING", "a2a task not finished"),
    ("remote text", "a2a task not finished"),
    (["remote text"], "a2a task not finished"),
])
async def test_unfinished_states_raise_without_remote_text(name, message):
    with pytest.raises(UpstreamError) as exc:
        await invoke(A2aServer(state(name, "remote text")))
    assert str(exc.value) == f"{message} (status 200)"


@pytest.mark.parametrize("result", [
    {},
    {"task": A2A_TASK, "message": {"messageId": "m1", "parts": []}},
    {"task": "remote text"},
    {"task": {"status": {"state": "TASK_STATE_COMPLETED"}}},
    {"message": {"parts": [{"text": "remote text"}]}},
])
async def test_invalid_result(result):
    with pytest.raises(UpstreamError) as exc:
        await invoke(A2aServer(result))
    assert str(exc.value) == "invalid a2a result (status 200)"


@pytest.mark.parametrize("status", [200, 400])
async def test_errors_give_the_code_only(status, caplog):
    error = {"code": -32009, "message": "secret remote text tok-123", "data": {"x": "tok-123"}}
    body = {"jsonrpc": "2.0", "id": 1, "error": error}
    with caplog.at_level(logging.DEBUG), pytest.raises(UpstreamError) as exc:
        await invoke(lambda r: httpx.Response(status, json=body))
    assert str(exc.value) == f"jsonrpc error -32009 (status {status})"
    assert "tok-123" not in caplog.text and "secret remote" not in caplog.text


async def test_redirect_is_not_followed(caplog):
    seen = []

    def redirect(request):
        seen.append(request)
        return httpx.Response(307, headers={"location": "https://a2a.example.com/other"})

    with caplog.at_level(logging.DEBUG), pytest.raises(ConnectorDenied) as exc:
        await invoke(redirect)
    assert len(seen) == 1
    assert "tok-123" not in caplog.text + str(exc.value)


async def test_slow_agent_times_out(caplog):
    async def slow(request):
        await asyncio.sleep(5)

    with caplog.at_level(logging.DEBUG), pytest.raises(ConnectorTimeout) as exc:
        await invoke(slow, manifest(operation(timeout_s=0.05)))
    assert "tok-123" not in caplog.text + str(exc.value)


async def test_oversize_reply():
    ops = (operation(max_response_bytes=64), operation("act", "action", max_response_bytes=64))
    assert (await invoke(A2aServer(), manifest(*ops))).truncated
    with pytest.raises(ResponseTooLarge):
        await invoke(A2aServer(), manifest(*ops), op="act")


def _schema(**over):
    return manifest(operation(input_schema={**SCHEMA, **over}))


@pytest.mark.parametrize("m", [
    manifest(base_url=None),
    manifest(operation(binding_config={"skill": "s"})),
    manifest(operation(binding_config={"tenant": ""})),
    manifest(operation(binding_config={"tenant": 7})),
    _schema(properties={"query": STRING, "extra": STRING}),
    _schema(properties={"query": {"type": "integer"}}),
    _schema(properties={"query": STRING, "task_id": {"type": "object"}}),
    _schema(properties={"context_id": STRING}),
    _schema(required=[]),
    _schema(required="query"),
    _schema(required=None),
    _schema(required=5),
    _schema(properties=["query"]),
    _schema(properties=5),
    _schema(properties=None),
    _schema(properties={"text": STRING}, required=["text"]),
    _schema(additionalProperties=True),
    _schema(properties={"query": STRING, "task_id": True}),
])
def test_config_check(m):
    with pytest.raises(BindingConfigError):
        a2a.check_manifest(m)


async def test_config_check_fails_before_any_request():
    server = A2aServer()
    with pytest.raises(BindingConfigError):
        await invoke(server, manifest(operation(binding_config={"skill": "s"})))
    assert not server.requests


def test_registry():
    assert isinstance(executor_for("a2a"), a2a.A2aExecutor)
