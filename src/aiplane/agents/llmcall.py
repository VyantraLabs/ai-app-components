"""One place where agents call a model: ContextBuilder, then guarded_chat, then budget accounting."""
from __future__ import annotations

from typing import Any

from ..core.config import PlatformConfig
from ..core.models import LLMResponse, ModelTier
from ..core.ports import LLMClient
from ..ctxbuild import BuiltPrompt, ContextBuilder, Slot
from ..limiter import TokenLimiter, guarded_chat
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
    ) -> tuple[LLMResponse, BuiltPrompt]:
        model = self.config.model_for(tier)
        built = ContextBuilder(model).build(
            system, task, slots or [], max_output_tokens=min(max_output_tokens, model.max_output_tokens)
        )
        resp = await guarded_chat(
            self.llm,
            self.limiter,
            tenant_id=tenant_id,
            model=model,
            built=built,
            feature=feature,
            session_id=session_id,
            response_schema=response_schema,
        )
        if self.budget and session_id:
            self.budget.record(tenant_id, session_id, resp.usage)
        return resp, built
