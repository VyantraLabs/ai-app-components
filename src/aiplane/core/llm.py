"""LLM access: an OpenAI-compatible gateway client and a deterministic fake for tests.

Why: every component talks to models through the LLMClient port. The gateway client
maps HTTP failures onto the two exception classes the retry layer understands
(RateLimited, NonRetryable); everything else stays retryable.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx

from . import telemetry
from .models import LLMResponse, Message, Usage
from .ports import NonRetryable, RateLimited

_NON_RETRYABLE_STATUS = {400, 401, 403, 404, 422}


def call_headers(tenant_id: str, feature: str, session_id: str | None = None) -> dict[str, str]:
    """Headers the gateway uses for per-tenant accounting and routing."""
    headers = {"x-tenant-id": tenant_id, "x-feature": feature}
    if session_id:
        headers["x-session-id"] = session_id
    return headers


def _retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("retry-after")
    if raw is None:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


class GatewayLLMClient:
    """LLMClient against an OpenAI-compatible HTTP gateway."""

    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        default_headers: dict[str, str] | None = None,
        timeout_s: float = 60.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self._base_url = base_url.rstrip("/")
        headers = dict(default_headers or {})
        if api_key:
            headers["authorization"] = f"Bearer {api_key}"
        self._client = httpx.AsyncClient(
            timeout=timeout_s, headers=headers, transport=transport, event_hooks={"request": [telemetry.inject_request]}
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _post(
        self, path: str, body: dict[str, Any], headers: dict[str, str] | None
    ) -> dict[str, Any]:
        response = await self._client.post(
            f"{self._base_url}{path}", json=body, headers=headers or {}
        )
        status = response.status_code
        if status == 429:
            raise RateLimited(retry_after=_retry_after(response))
        if status in _NON_RETRYABLE_STATUS:
            raise NonRetryable(f"gateway returned {status}: {response.text[:300]}")
        response.raise_for_status()
        return response.json()

    async def chat(
        self,
        messages: list[Message],
        model: str,
        *,
        max_tokens: int = 1024,
        response_schema: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> LLMResponse:
        body: dict[str, Any] = {
            "model": model,
            "messages": [m.model_dump() for m in messages],
            "max_tokens": max_tokens,
        }
        if response_schema is not None:
            body["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": "output", "schema": response_schema, "strict": True},
            }
        data = await self._post("/v1/chat/completions", body, headers)
        try:
            text = data["choices"][0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError) as exc:
            raise NonRetryable(f"unexpected gateway response shape: {exc}") from exc
        usage = data.get("usage") or {}
        parsed = None
        if response_schema is not None:
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                raise NonRetryable(f"model reply is not valid JSON: {exc}") from exc
            if not isinstance(parsed, dict):
                raise NonRetryable("model reply is JSON but not an object")
        return LLMResponse(
            text=text,
            parsed=parsed,
            usage=Usage(
                prompt_tokens=usage.get("prompt_tokens", 0),
                completion_tokens=usage.get("completion_tokens", 0),
            ),
            model=data.get("model", model),
        )

    async def chat_stream(
        self,
        messages: list[Message],
        model: str,
        *,
        max_tokens: int = 1024,
        headers: dict[str, str] | None = None,
    ) -> AsyncIterator[str | Usage]:
        """Text deltas as the gateway sends them (OpenAI SSE), then one `Usage` as the last item.
        Not on the LLMClient port (a fixed contract): callers check for it. The usage comes from the
        gateway's usage chunk, or is estimated from the text when the gateway sends none.
        Errors before the first byte map as in `chat`; after it, a broken stream is NonRetryable
        because the caller has already shown part of the answer. No error text carries the body."""
        body = {
            "model": model,
            "messages": [m.model_dump() for m in messages],
            "max_tokens": max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        usage: dict[str, Any] = {}
        text_len, started, done = 0, False, False
        try:
            async with self._client.stream(
                "POST", f"{self._base_url}/v1/chat/completions", json=body, headers=headers or {}
            ) as response:
                status = response.status_code
                if status == 429:
                    raise RateLimited(retry_after=_retry_after(response))
                if status in _NON_RETRYABLE_STATUS:
                    raise NonRetryable(f"gateway returned {status}")
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    data = line[5:].strip()
                    if data == "[DONE]":
                        done = True
                        break
                    try:
                        event = json.loads(data)
                    except json.JSONDecodeError:
                        raise NonRetryable("malformed event in the gateway stream") from None
                    if event.get("error"):
                        raise NonRetryable("the gateway reported an error in the stream")
                    usage = event.get("usage") or usage
                    for choice in event.get("choices") or []:
                        delta = (choice.get("delta") or {}).get("content")
                        if delta:
                            started = True
                            text_len += len(delta)
                            yield delta
        except httpx.TransportError as exc:
            if not started:
                raise
            raise NonRetryable(f"the gateway stream broke ({type(exc).__name__})") from None
        if not done:
            raise NonRetryable("the gateway stream ended before [DONE]")
        yield Usage(
            prompt_tokens=usage.get("prompt_tokens", 0),
            completion_tokens=usage.get("completion_tokens") or text_len // 4,
        )

    async def embed(
        self, texts: list[str], model: str, *, headers: dict[str, str] | None = None
    ) -> list[list[float]]:
        data = await self._post("/v1/embeddings", {"model": model, "input": texts}, headers)
        rows = sorted(data["data"], key=lambda r: r.get("index", 0))
        return [r["embedding"] for r in rows]


# ---------------------------------------------------------------- fake

_PLACEHOLDERS: dict[str, Any] = {
    "string": "text",
    "integer": 1,
    "number": 1.0,
    "boolean": True,
}


def _placeholder(schema: dict[str, Any]) -> Any:
    kind = schema.get("type")
    if isinstance(kind, list):
        kind = next((k for k in kind if k != "null"), None)
    if kind == "object":
        return _object_from_schema(schema)
    if kind == "array":
        return []
    return _PLACEHOLDERS.get(kind)


def _object_from_schema(schema: dict[str, Any]) -> dict[str, Any]:
    props = schema.get("properties", {})
    return {name: _placeholder(props.get(name, {})) for name in schema.get("required", [])}


_WORD = re.compile(r"\w+")


def _estimate(text: str) -> int:
    return len(text) // 4


class FakeLLM:
    """Deterministic LLMClient for tests. Records every call in `calls`."""

    def __init__(
        self,
        responder: Callable[[list[Message], str, dict | None], str | dict] | None = None,
        embed_dim: int = 64,
    ):
        self.responder = responder
        self.embed_dim = embed_dim
        self.calls: list[dict[str, Any]] = []

    async def chat(
        self,
        messages: list[Message],
        model: str,
        *,
        max_tokens: int = 1024,
        response_schema: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> LLMResponse:
        self.calls.append(
            {
                "messages": messages,
                "model": model,
                "max_tokens": max_tokens,
                "response_schema": response_schema,
                "headers": headers,
            }
        )
        if self.responder is not None:
            reply: str | dict = self.responder(messages, model, response_schema)
        elif response_schema is not None:
            reply = _object_from_schema(response_schema)
        else:
            reply = "ok"
        parsed: dict[str, Any] | None = None
        if isinstance(reply, dict):
            parsed, text = reply, json.dumps(reply)
        else:
            text = reply
        prompt_tokens = sum(_estimate(m.content) for m in messages)
        return LLMResponse(
            text=text,
            parsed=parsed,
            usage=Usage(prompt_tokens=prompt_tokens, completion_tokens=_estimate(text)),
            model=model,
        )

    async def chat_stream(
        self,
        messages: list[Message],
        model: str,
        *,
        max_tokens: int = 1024,
        headers: dict[str, str] | None = None,
    ) -> AsyncIterator[str | Usage]:
        """The `chat` reply cut into word deltas, then its `Usage`."""
        resp = await self.chat(messages, model, max_tokens=max_tokens, headers=headers)
        for word in re.findall(r"\S+\s*", resp.text):
            yield word
        yield resp.usage

    async def embed(
        self, texts: list[str], model: str, *, headers: dict[str, str] | None = None
    ) -> list[list[float]]:
        return [self._vector(t) for t in texts]

    def _vector(self, text: str) -> list[float]:
        vec = [0.0] * self.embed_dim
        for word in _WORD.findall(text.lower()):
            bucket = int.from_bytes(hashlib.sha256(word.encode()).digest()[:8], "big")
            vec[bucket % self.embed_dim] += 1.0
        norm = math.sqrt(sum(v * v for v in vec))
        if norm == 0.0:
            vec[0] = 1.0
            return vec
        return [v / norm for v in vec]
