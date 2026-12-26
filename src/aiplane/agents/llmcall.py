"""One place where agents call a model: ContextBuilder, then guarded_chat, then budget accounting."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from ..core.config import PlatformConfig
from ..core.models import LLMResponse, ModelTier
from ..core.ports import LLMClient
from ..ctxbuild import BuiltPrompt, ContextBuilder, Slot
from ..limiter import TokenLimiter, guarded_chat, guarded_chat_stream
from .budget import SessionBudget


class ModelCaller:
    def __init__(
        self,
        llm: LLMClient,
        limiter: TokenLimiter,
        config: PlatformConfig,
        budget: SessionBudget | None = None,
    ):
        self.llm = llm
        self.limiter = limiter
        self.config = config
        self.budget = budget

    async def call(
        self,
        *,
        tenant_id: str,
        session_id: str | None,
        tier: ModelTier,
        feature: str,
        system: str,
        task: str,
        slots: list[Slot] | None = None,
        response_schema: dict[str, Any] | None = None,
        max_output_tokens: int = 1024,
        on_delta: Callable[[str], Awaitable[None]] | None = None,
        user_id: str | None = None,
    ) -> tuple[LLMResponse, BuiltPrompt]:
        model = self.config.model_for(tier)
        built = ContextBuilder(model).build(
            system, task, slots or [], max_output_tokens=min(max_output_tokens, model.max_output_tokens)
        )
        common = {"tenant_id": tenant_id, "model": model, "built": built, "feature": feature, "session_id": session_id, "user_id": user_id}
        if on_delta is not None and response_schema is None and hasattr(self.llm, "chat_stream"):
            resp = await guarded_chat_stream(self.llm, self.limiter, on_delta=on_delta, **common)
        else:  # no streaming client, or JSON output that is only useful whole
            resp = await guarded_chat(self.llm, self.limiter, response_schema=response_schema, **common)
            if on_delta is not None:
                await on_delta(resp.text)
        if self.budget and session_id:
            self.budget.record(tenant_id, session_id, resp.usage)
        return resp, built
