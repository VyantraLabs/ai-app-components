"""The gateway client's streaming call against a fake SSE gateway."""
import json
import logging

import httpx
import pytest

from aiplane.core.llm import FakeLLM, GatewayLLMClient
from aiplane.core.models import Message, Usage
from aiplane.core.ports import NonRetryable, RateLimited

MSGS = [Message(role="user", content="hi")]


def sse(*events: dict | str) -> bytes:
    return b"".join(b"data: " + (e if isinstance(e, str) else json.dumps(e)).encode() + b"\n\n" for e in events)


def delta(text: str) -> dict:
    return {"choices": [{"index": 0, "delta": {"content": text}}]}


def client(handler) -> GatewayLLMClient:
    return GatewayLLMClient("http://gw", api_key="sekret-key", transport=httpx.MockTransport(handler))


async def collect(c: GatewayLLMClient) -> list:
    return [x async for x in c.chat_stream(MSGS, "m", max_tokens=9, headers={"x-tenant-id": "t"})]


async def test_deltas_arrive_in_order_then_the_gateways_usage_and_the_request_asks_for_a_stream():
    seen = {}

    def handler(req: httpx.Request):
        seen["body"] = json.loads(req.content)
        seen["tenant"] = req.headers["x-tenant-id"]
        usage = {"choices": [], "usage": {"prompt_tokens": 7, "completion_tokens": 3}}
        return httpx.Response(200, content=sse(delta("a "), {"choices": [{"delta": {"role": "assistant"}}]}, delta("b"), usage, "[DONE]"))

    items = await collect(client(handler))
    assert items == ["a ", "b", Usage(prompt_tokens=7, completion_tokens=3)]
    assert seen["body"]["stream"] is True and seen["body"]["max_tokens"] == 9 and seen["tenant"] == "t"


async def test_without_a_usage_chunk_the_prompt_is_reported_unknown_as_0_for_the_guard_to_fill_in():
    items = await collect(client(lambda r: httpx.Response(200, content=sse(delta("x" * 40), "[DONE]"))))
    assert items[-1] == Usage(prompt_tokens=0, completion_tokens=10)  # guarded_chat_stream adds the built prompt's tokens


@pytest.mark.parametrize(("status", "error"), [(429, RateLimited), (400, NonRetryable), (401, NonRetryable)])
async def test_http_errors_map_as_for_the_whole_answer_and_no_body_is_quoted(status, error):
    with pytest.raises(error) as err:
        await collect(client(lambda r: httpx.Response(status, text="SECRET-BODY", headers={"retry-after": "2"})))
    assert "SECRET-BODY" not in str(err.value)
    if status == 429:
        assert err.value.retry_after == 2.0


@pytest.mark.parametrize(
    "body",
    [
        sse(delta("part")),  # ends without [DONE]
        sse(delta("part"), {"error": {"message": "SECRET-BODY"}}, "[DONE]"),
        sse(delta("part"), "{not json SECRET-BODY"),
    ],
)
async def test_a_stream_that_breaks_midway_is_a_clean_error_without_the_body(body):
    got = []
    with pytest.raises(NonRetryable) as err:
        async for x in client(lambda r: httpx.Response(200, content=body)).chat_stream(MSGS, "m"):
            got.append(x)
    assert got == ["part"] and "SECRET-BODY" not in str(err.value)


async def test_a_dropped_connection_after_text_is_non_retryable_and_before_text_is_unchanged():
    def drops_late(req):
        class Broken(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield sse(delta("part"))
                raise httpx.ReadError("sekret-key")

        return httpx.Response(200, stream=Broken())

    with pytest.raises(NonRetryable) as err:
        await collect(client(drops_late))
    assert "sekret-key" not in str(err.value) and "sekret-key" not in repr(err.value.__cause__)

    def refuses(req):
        raise httpx.ConnectError("down")

    with pytest.raises(httpx.ConnectError):
        await collect(client(refuses))


async def test_no_credential_reaches_the_log(caplog):
    caplog.set_level(logging.DEBUG)
    await collect(client(lambda r: httpx.Response(200, content=sse(delta("x"), "[DONE]"))))
    assert "sekret-key" not in caplog.text


async def test_the_fake_streams_its_reply_in_words_then_usage():
    items = [x async for x in FakeLLM(lambda m, mo, s: "one two three").chat_stream(MSGS, "m")]
    assert "".join(i for i in items[:-1]) == "one two three" and len(items) == 4 and isinstance(items[-1], Usage)
