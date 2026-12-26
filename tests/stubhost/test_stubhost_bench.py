"""The bench additions to the stub: streaming SSE at a token rate, a per-tenant token limiter answering 429, bench tenants and generated documents."""
from __future__ import annotations

import json
import threading
import time

import httpx
import pytest

from deploy.stubhost import stubhost


def serve(**kwargs) -> tuple[str, object]:
    server = stubhost.make_server(**kwargs)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}", server


@pytest.fixture
def stub():
    base, server = serve(bench_tenants=3, stream_tokens_per_s=200.0)
    yield base
    server.shutdown()
    server.server_close()


def chat(base: str, **extra) -> dict:
    return {"model": "m", "messages": [{"role": "user", "content": "hello there"}], **extra}


def test_streaming_sends_one_sse_event_per_token_then_done_after_the_first_token_delay(stub):
    t0, first = time.monotonic(), None
    events = []
    with httpx.stream("POST", f"{stub}/v1/chat/completions", json=chat(stub, stream=True),
                      headers={"x-stub-delay-s": "0.3", "x-stub-answer-tokens": "10"}) as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        for line in r.iter_lines():
            if line.startswith("data: "):
                first = first or time.monotonic() - t0
                events.append(line[6:])
    assert first >= 0.3 and events[-1] == "[DONE]"
    pieces = [json.loads(e)["choices"][0]["delta"].get("content", "") for e in events[:-1]]
    assert len([p for p in pieces if p]) == 10
    assert time.monotonic() - t0 >= 0.3 + 9 / 200  # tokens arrive at the configured rate, not at once


def test_the_answer_length_is_settable_per_request_for_plain_replies_too(stub):
    r = httpx.post(f"{stub}/v1/chat/completions", json=chat(stub), headers={"x-stub-answer-tokens": "7"})
    assert len(r.json()["choices"][0]["message"]["content"].split()) == 7 and r.json()["usage"]["completion_tokens"] == 7


def test_token_limiter_answers_429_with_retry_after_per_tenant_and_refills():
    base, server = serve(tokens_per_min=600)  # bucket of 600 tokens, refilled 10 a second
    try:
        body = chat(base)
        headers = {"x-stub-answer-tokens": "500", "x-tenant-id": "t01"}
        assert httpx.post(f"{base}/v1/chat/completions", json=body, headers=headers).status_code == 200
        limited = httpx.post(f"{base}/v1/chat/completions", json=body, headers=headers)
        assert limited.status_code == 429 and float(limited.headers["retry-after"]) > 0
        assert limited.json()["error"]["type"] == "rate_limit_exceeded"
        other = httpx.post(f"{base}/v1/chat/completions", json=body, headers={**headers, "x-tenant-id": "t02"})
        assert other.status_code == 200  # another tenant has its own bucket
        assert httpx.post(f"{base}/v1/embeddings", json={"input": ["x"]}, headers=headers).status_code == 200  # only chat is limited
    finally:
        server.shutdown()
        server.server_close()


def test_bench_tenants_get_tokens_principals_and_a_session(stub):
    ident = httpx.post(f"{stub}/verify", json={"token": "bench-t03-u7"}).json()
    assert ident == {"tenant_id": "t03", "user_id": "u7", "roles": ["member"]}
    assert httpx.post(f"{stub}/verify", json={"token": "bench-t04-u1"}).status_code == 401  # only 3 bench tenants here
    assert httpx.post(f"{stub}/verify", json={"token": "bench-t01-u21"}).status_code == 401
    assert httpx.get(f"{stub}/principals/t01/u7").json()["principals"] == ["user:u7", f"group:{stubhost.bench_group('u7')}"]
    audience = httpx.get(f"{stub}/sessions/t02/s-bench/audience").json()["audience"]
    assert audience == [f"u{i}" for i in range(1, stubhost.BENCH_USERS + 1)]
    assert httpx.get(f"{stub}/sessions/acme/s-bench/audience").status_code == 404


def test_without_bench_tenants_the_bench_tokens_are_unknown():
    base, server = serve()
    try:
        assert httpx.post(f"{base}/verify", json={"token": "bench-t01-u1"}).status_code == 401
    finally:
        server.shutdown()
        server.server_close()


def test_generated_documents_are_pdfs_with_the_requested_page_count(stub):
    meta = httpx.get(f"{stub}/documents/t01/pdf-200").json()
    assert meta["media_type"] == "application/pdf" and meta["acl_principals"] == []
    pdf = httpx.get(f"{stub}{meta['download_url']}").content
    assert pdf.startswith(b"%PDF-") and b"/Count 200" in pdf and pdf.count(b"/Type /Page /Parent") == 200
    scan = httpx.get(f"{stub}/files/t01/scan-3").content
    assert scan.count(b"/Type /Page") - scan.count(b"/Type /Pages") == 3 and b"/Image" in scan
    assert httpx.get(f"{stub}/documents/t01/scan-2-b").status_code == 200  # a suffix gives a second id of the same kind
    assert httpx.get(f"{stub}/documents/t01/pdf-0").status_code == 404
    assert httpx.get(f"{stub}/documents/t01/pdf-5000").status_code == 404
    assert httpx.get(f"{stub}/documents/t09/pdf-5").status_code == 404  # not a bench tenant
    assert httpx.get(f"{stub}/documents/t01/bigscan").status_code == 200


def test_the_two_page_memo_is_unchanged():
    assert stubhost._pdf_text().count(b"/Type /Page /Parent") == 2


def test_the_default_answer_length_comes_from_the_server_setting_and_the_header_still_wins():
    base, server = serve(answer_tokens=5)
    try:
        r = httpx.post(f"{base}/v1/chat/completions", json=chat(base))
        assert len(r.json()["choices"][0]["message"]["content"].split()) == 5
        r = httpx.post(f"{base}/v1/chat/completions", json=chat(base), headers={"x-stub-answer-tokens": "2"})
        assert len(r.json()["choices"][0]["message"]["content"].split()) == 2
    finally:
        server.shutdown()
        server.server_close()


async def test_the_gateway_client_streams_the_stubs_sse_in_order_at_the_token_rate():
    from aiplane.core.llm import GatewayLLMClient
    from aiplane.core.models import Message, Usage

    base, server = serve(answer_tokens=8, stream_tokens_per_s=100.0)
    client = GatewayLLMClient(base)
    try:
        t0, stamps, items = time.monotonic(), [], []
        async for item in client.chat_stream([Message(role="user", content="hi")], "m", headers={"x-stub-delay-s": "0.2"}):
            items.append(item)
            stamps.append(time.monotonic() - t0)
        assert "".join(i for i in items[:-1]) == "tok " * 7 + "tok" and isinstance(items[-1], Usage)
        assert stamps[0] >= 0.2 and stamps[-2] - stamps[0] >= 7 / 100 * 0.8  # arrives spread out, not all at the end
    finally:
        await client.aclose()
        server.shutdown()
        server.server_close()


def test_a_chat_only_default_delay_leaves_embeddings_fast_and_the_header_still_wins():
    base, server = serve(gateway_delay_s=0.4, delay_chat_only=True)
    try:
        def took(path: str, body: dict, **headers) -> float:
            t0 = time.monotonic()
            httpx.post(f"{base}{path}", json=body, headers=headers).raise_for_status()
            return time.monotonic() - t0
        assert took("/v1/embeddings", {"input": "x"}) < 0.2
        assert took("/v1/chat/completions", chat(base)) >= 0.4
        assert took("/v1/embeddings", {"input": "x"}, **{"x-stub-delay-s": "0.3"}) >= 0.3
    finally:
        server.shutdown()
        server.server_close()
