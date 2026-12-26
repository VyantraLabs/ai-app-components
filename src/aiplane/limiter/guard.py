"""guarded_chat: wait for rate budget instead of failing with 429, then settle the bill."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import aclosing
from typing import Any

from ..core.llm import call_headers
from ..core.models import LLMResponse, ModelSpec, Usage
from ..core.ports import LLMClient
from ..ctxbuild.builder import BuiltPrompt
from .protocol import TokenLimiter


async def guarded_chat(
    llm: LLMClient,
    limiter: TokenLimiter,
    *,
    tenant_id: str,
    model: ModelSpec,
    built: BuiltPrompt,
    feature: str,
    session_id: str | None = None,
    response_schema: dict[str, Any] | None = None,
) -> LLMResponse:
    reserved = built.prompt_tokens + built.max_output_tokens
    await limiter.acquire(tenant_id, model.name, reserved)
    try:
        response = await llm.chat(
            built.messages,
            model.name,
            max_tokens=built.max_output_tokens,
            response_schema=response_schema,
            headers=call_headers(tenant_id, feature, session_id),
        )
    except BaseException:
        await limiter.refund(tenant_id, model.name, built.max_output_tokens)
        raise
    actual = response.usage.total
    if 0 < actual < reserved:
        await limiter.refund(tenant_id, model.name, reserved - actual)
    return response


async def guarded_chat_stream(
    llm: LLMClient,
    limiter: TokenLimiter,
    *,
    tenant_id: str,
    model: ModelSpec,
    built: BuiltPrompt,
    feature: str,
    on_delta: Callable[[str], Awaitable[None]],
    session_id: str | None = None,
) -> LLMResponse:
    """`guarded_chat` for a streaming client: the same reservation, refund and settlement, with
    each text delta handed to `on_delta` as it arrives. A failure anywhere (the stream or
    `on_delta`) refunds the output reservation and raises; the text so far is not returned."""
    reserved = built.prompt_tokens + built.max_output_tokens
    await limiter.acquire(tenant_id, model.name, reserved)
    parts: list[str] = []
    usage = Usage()
    sent_chars = 0
    try:
        async with aclosing(
            llm.chat_stream(  # type: ignore[attr-defined]  # not on the port: callers check for it
                built.messages,
                model.name,
                max_tokens=built.max_output_tokens,
                headers=call_headers(tenant_id, feature, session_id),
            )
        ) as stream:
            async for item in stream:
                if isinstance(item, Usage):
                    usage = item
                    continue
                parts.append(item)
                sent_chars += len(item)
                await on_delta(item)
    except BaseException:
        # text already handed on was produced and paid for (1 token per 4 characters): only the rest comes back
        await limiter.refund(tenant_id, model.name, max(0, built.max_output_tokens - sent_chars // 4))
        raise
    if not usage.prompt_tokens:  # no usage chunk from the gateway: the prompt was still sent
        usage = usage.model_copy(update={"prompt_tokens": built.prompt_tokens})
    actual = usage.total
    if 0 < actual < reserved:
        await limiter.refund(tenant_id, model.name, reserved - actual)
    return LLMResponse(text="".join(parts), usage=usage, model=model.name)
