"""Caption translation for the languages people are actually watching.

Why: translating into every configured language wastes tokens. Only languages with a current
subscriber are translated, each segment text once per language (cached), by the small tier.
Under budget pressure interim translations stop first; finals still translate.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, Protocol

from ..core.config import PlatformConfig
from ..core.models import Segment, content_hash
from ..core.ports import LLMClient
from ..ctxbuild import ContextBuilder
from ..limiter import TokenLimiter, guarded_chat


class BudgetView(Protocol):
    def degradation(self, tenant_id: str, session_id: str) -> str: ...
    def record(self, tenant_id: str, session_id: str, usage: Any) -> None: ...


class CaptionTranslator:
    def __init__(
        self,
        llm: LLMClient,
        limiter: TokenLimiter,
        config: PlatformConfig,
        subscriber_languages: Callable[[str], set[str]],
        budget: BudgetView | None = None,
    ):
        self.llm = llm
        self.limiter = limiter
        self.config = config
        self.subscriber_languages = subscriber_languages
        self.budget = budget
        self._cache: dict[str, str] = {}

    async def translate_final(self, segment: Segment) -> dict[str, str]:
        langs = self.subscriber_languages(segment.session_id) - {segment.language}
        return await self._translate(segment.tenant_id, segment.session_id, segment.text, langs)

    async def translate_interim(self, tenant_id: str, session_id: str, text: str) -> dict[str, str]:
        if self.budget and self.budget.degradation(tenant_id, session_id) == "pause_interim_translation":
            return {}
        return await self._translate(tenant_id, session_id, text, self.subscriber_languages(session_id))

    async def _translate(
        self, tenant_id: str, session_id: str, text: str, langs: set[str]
    ) -> dict[str, str]:
        ordered = sorted(langs)
        results = await asyncio.gather(*(self._one(tenant_id, session_id, text, lang) for lang in ordered))
        return dict(zip(ordered, results, strict=True))

    async def _one(self, tenant_id: str, session_id: str, text: str, lang: str) -> str:
        key = content_hash(tenant_id, text, lang)
        if key in self._cache:
            return self._cache[key]
        art = self.config.artifact_type("translation")
        model = self.config.model_for(art.model_tier)
        built = ContextBuilder(model).build(
            self.config.prompt(art.prompt_ref),
            f"Target language: {lang}\n\nText:\n{text}",
            [],
            max_output_tokens=min(model.max_output_tokens, 512),
        )
        resp = await guarded_chat(
            self.llm,
            self.limiter,
            tenant_id=tenant_id,
            model=model,
            built=built,
            feature="caption_translation",
            session_id=session_id,
            response_schema=art.output_schema or None,
        )
        if self.budget:
            self.budget.record(tenant_id, session_id, resp.usage)
        out = str((resp.parsed or {}).get("text", resp.text)) if resp.parsed else resp.text
        self._cache[key] = out
        return out
