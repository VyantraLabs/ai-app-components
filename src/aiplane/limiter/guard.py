"""guarded_chat: wait for rate budget instead of failing with 429, then settle the bill."""
from __future__ import annotations

from typing import Any

from ..core.llm import call_headers
from ..core.models import LLMResponse, ModelSpec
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
