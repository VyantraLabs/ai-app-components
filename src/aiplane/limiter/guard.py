"""guarded_chat: wait for rate budget instead of failing with 429, then settle the bill."""
from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from contextlib import aclosing
from typing import Any

from ..core.llm import call_headers
from ..core.models import LLMResponse, ModelSpec, Usage
from ..core.ports import LLMClient
from ..core.telemetry import audit, counter, histogram
from ..ctxbuild.builder import BuiltPrompt
from .protocol import TokenLimiter


def _measured(
    model: ModelSpec, started: float, outcome: str, usage: Usage | None = None, *,
    tenant_id: str, user_id: str | None, session_id: str | None, feature: str,
) -> None:
    """The one place a model call is measured and its usage audited (callers do not repeat it).
    The attributes are the model name from config and fixed words, never an id."""
    elapsed = time.monotonic() - started
    histogram("aiplane.model.call.duration", "s").record(elapsed, {"model": model.name, "outcome": outcome})
    if usage is None:
        return
    for direction, n in (("in", usage.prompt_tokens), ("out", usage.completion_tokens)):
        counter("aiplane.model.tokens").add(n, {"model": model.name, "direction": direction})
    audit(
        "usage.model", tenant_id=tenant_id, user_id=user_id, target={"session_id": session_id} if session_id else {},
        attributes={"model": model.name, "tokens_in": usage.prompt_tokens, "tokens_out": usage.completion_tokens, "feature": feature},
        duration_ms=int(elapsed * 1000),
    )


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
    user_id: str | None = None,
) -> LLMResponse:
    reserved = built.prompt_tokens + built.max_output_tokens
    await limiter.acquire(tenant_id, model.name, reserved)
    who = {"tenant_id": tenant_id, "user_id": user_id, "session_id": session_id, "feature": feature}
    started = time.monotonic()
    try:
        response = await llm.chat(
            built.messages,
            model.name,
            max_tokens=built.max_output_tokens,
            response_schema=response_schema,
            headers=call_headers(tenant_id, feature, session_id),
        )
    except BaseException:
        _measured(model, started, "error", **who)
        await limiter.refund(tenant_id, model.name, built.max_output_tokens)
        raise
    _measured(model, started, "success", response.usage, **who)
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
    user_id: str | None = None,
) -> LLMResponse:
    """`guarded_chat` for a streaming client: the same reservation, refund and settlement, with
    each text delta handed to `on_delta` as it arrives. A failure anywhere (the stream or
    `on_delta`) refunds the output reservation and raises; the text so far is not returned."""
    reserved = built.prompt_tokens + built.max_output_tokens
    await limiter.acquire(tenant_id, model.name, reserved)
    who = {"tenant_id": tenant_id, "user_id": user_id, "session_id": session_id, "feature": feature}
    started = time.monotonic()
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
        _measured(model, started, "error", **who)
        # text already handed on was produced and paid for (1 token per 4 characters): only the rest comes back
        await limiter.refund(tenant_id, model.name, max(0, built.max_output_tokens - sent_chars // 4))
        raise
    if not usage.prompt_tokens:  # no usage chunk from the gateway: the prompt was still sent
        usage = usage.model_copy(update={"prompt_tokens": built.prompt_tokens})
    _measured(model, started, "success", usage, **who)
    actual = usage.total
    if 0 < actual < reserved:
        await limiter.refund(tenant_id, model.name, reserved - actual)
    return LLMResponse(text="".join(parts), usage=usage, model=model.name)
