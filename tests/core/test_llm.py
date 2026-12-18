import json

import httpx
import pytest

from aiplane.core.llm import FakeLLM, GatewayLLMClient, call_headers
from aiplane.core.models import Message
from aiplane.core.ports import LLMClient, NonRetryable, RateLimited

MSGS = [Message(role="user", content="hi")]


def client(handler):
    return GatewayLLMClient("http://gw/", api_key="k", transport=httpx.MockTransport(handler))


def ok_body(content="hello"):
    return {
        "model": "m",
        "choices": [{"message": {"content": content}}],
        "usage": {"prompt_tokens": 5, "completion_tokens": 2},
    }


def test_call_headers():
    assert call_headers("t", "agenda") == {"x-tenant-id": "t", "x-feature": "agenda"}
    assert call_headers("t", "f", "s")["x-session-id"] == "s"


async def test_chat_success_and_request_shape():
    seen = {}

    def handler(req: httpx.Request):
        seen["url"] = str(req.url)
        seen["body"] = json.loads(req.content)
        seen["h"] = req.headers
        return httpx.Response(200, json=ok_body())

    c = client(handler)
    r = await c.chat(MSGS, "m", max_tokens=10, headers=call_headers("t", "f"))
    assert r.text == "hello" and r.parsed is None
    assert r.usage.prompt_tokens == 5 and r.usage.total == 7
    assert seen["url"] == "http://gw/v1/chat/completions"
    assert seen["body"]["max_tokens"] == 10 and "response_format" not in seen["body"]
    assert seen["h"]["authorization"] == "Bearer k" and seen["h"]["x-tenant-id"] == "t"
    await c.aclose()


async def test_chat_schema_parses_json():
    schema = {"type": "object"}
    seen = {}

    def handler(req):
        seen["body"] = json.loads(req.content)
        return httpx.Response(200, json=ok_body('{"a": 1}'))

    r = await client(handler).chat(MSGS, "m", response_schema=schema)
    assert r.parsed == {"a": 1}
    rf = seen["body"]["response_format"]
    assert rf == {"type": "json_schema", "json_schema": {"name": "output", "schema": schema, "strict": True}}


async def test_chat_invalid_json_is_non_retryable():
    c = client(lambda req: httpx.Response(200, json=ok_body("not json")))
    with pytest.raises(NonRetryable):
        await c.chat(MSGS, "m", response_schema={"type": "object"})


async def test_429_with_and_without_retry_after():
    c = client(lambda req: httpx.Response(429, headers={"Retry-After": "7"}))
    with pytest.raises(RateLimited) as ei:
        await c.chat(MSGS, "m")
    assert ei.value.retry_after == 7.0
    c = client(lambda req: httpx.Response(429))
    with pytest.raises(RateLimited) as ei:
        await c.chat(MSGS, "m")
    assert ei.value.retry_after is None


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
async def test_client_errors_non_retryable(status):
    with pytest.raises(NonRetryable):
        await client(lambda req: httpx.Response(status, text="bad")).chat(MSGS, "m")


async def test_server_error_is_http_status_error():
    with pytest.raises(httpx.HTTPStatusError):
        await client(lambda req: httpx.Response(503)).chat(MSGS, "m")


async def test_embed_orders_by_index():
    def handler(req):
        assert str(req.url) == "http://gw/v1/embeddings"
        return httpx.Response(
            200, json={"data": [{"index": 1, "embedding": [2.0]}, {"index": 0, "embedding": [1.0]}]}
        )

    assert await client(handler).embed(["a", "b"], "e") == [[1.0], [2.0]]


# ---------------------------------------------------------------- FakeLLM

def cos(a, b):
    return sum(x * y for x, y in zip(a, b))


async def test_fake_default_replies_and_records():
    f = FakeLLM()
    assert isinstance(f, LLMClient)
    r = await f.chat(MSGS, "m", headers={"x": "y"})
    assert r.text == "ok"
    schema = {
        "type": "object",
        "required": ["s", "n", "b", "arr", "o"],
        "properties": {
            "s": {"type": "string"}, "n": {"type": "integer"}, "b": {"type": "boolean"},
            "arr": {"type": "array"}, "o": {"type": "object", "required": ["z"], "properties": {"z": {"type": "number"}}},
            "optional": {"type": "string"},
        },
    }
    r = await f.chat(MSGS, "m", response_schema=schema)
    assert r.parsed == {"s": "text", "n": 1, "b": True, "arr": [], "o": {"z": 1.0}}
    assert json.loads(r.text) == r.parsed
    assert len(f.calls) == 2 and f.calls[0]["headers"] == {"x": "y"}
    assert f.calls[1]["response_schema"] is schema


async def test_fake_responder_dict_str_and_raise():
    f = FakeLLM(lambda m, model, s: {"k": "v"})
    r = await f.chat(MSGS, "m")
    assert r.parsed == {"k": "v"} and r.text == '{"k": "v"}'
    f = FakeLLM(lambda m, model, s: "x" * 40)
    r = await f.chat(MSGS, "m")
    assert r.usage.completion_tokens == 10 and r.parsed is None

    def boom(m, model, s):
        raise RuntimeError("down")

    with pytest.raises(RuntimeError):
        await FakeLLM(boom).chat(MSGS, "m")


async def test_fake_embed_similarity_and_determinism():
    f = FakeLLM(embed_dim=128)
    a, b, c = await f.embed(
        ["board approves annual budget", "annual budget approved by board", "weather is sunny"], "e"
    )
    assert cos(a, a) == pytest.approx(1.0)
    assert cos(a, b) > cos(a, c)
    assert await f.embed(["board approves annual budget"], "e") == [a]
    assert len(a) == 128
    (empty,) = await f.embed([""], "e")
    assert cos(empty, empty) == pytest.approx(1.0)
