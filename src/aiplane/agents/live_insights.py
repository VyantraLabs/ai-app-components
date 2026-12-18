"""Live insights: decide WHEN to generate (cheap), then generate once (retrieval + one small model call).

Why: generating on every utterance burns budget and floods the room. The trigger fires on a
slide or agenda-item change, or when the conversation moves to a new topic, and is gated by
debounce, one-in-flight and the session budget. Assistant speech never counts.
"""
from __future__ import annotations

import asyncio
import math
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from ..core.config import PlatformConfig
from ..core.llm import call_headers
from ..core.models import (
    Artifact,
    Identity,
    SearchRequest,
    SearchScope,
    Segment,
    content_hash,
)
from ..core.ports import LLMClient, Retriever, ToolProvider
from ..ctxbuild import evidence_slot, verify_citations
from .budget import SessionBudget
from .llmcall import ModelCaller
from .runtime import Publish

Reason = Literal["slide_change", "agenda_item_change", "topic_shift"]


def _cosine(a: list[float], b: list[float]) -> float:
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(x * x for x in b))
    return 0.0 if na == 0 or nb == 0 else sum(x * y for x, y in zip(a, b, strict=False)) / (na * nb)


@dataclass
class InsightTrigger:
    tenant_id: str
    session_id: str
    reason: Reason
    agenda_item_id: str | None
    topic_hash: str
    window_text: str = ""


@dataclass
class _SessionState:
    buffer: list[str] = field(default_factory=list)
    prev_embedding: list[float] | None = None
    slide: int | None = None
    agenda_item_id: str | None = None
    last_fired: float | None = None
    in_flight: bool = False
    pending: InsightTrigger | None = None


class LiveInsightTrigger:
    def __init__(
        self,
        llm: LLMClient,
        config: PlatformConfig,
        budget: SessionBudget | None = None,
        *,
        window: int = 6,
        similarity_threshold: float = 0.35,
        min_interval_s: float = 45.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.llm = llm
        self.config = config
        self.budget = budget
        self.window = window
        self.similarity_threshold = similarity_threshold
        self.min_interval_s = min_interval_s
        self._clock = clock
        self._state: dict[tuple[str, str], _SessionState] = defaultdict(_SessionState)

    def _st(self, tenant_id: str, session_id: str) -> _SessionState:
        return self._state[(tenant_id, session_id)]

    def finished(self, tenant_id: str, session_id: str) -> None:
        self._st(tenant_id, session_id).in_flight = False

    def _paused(self, tenant_id: str, session_id: str) -> bool:
        return bool(self.budget and self.budget.insights_paused(tenant_id, session_id))

    def _try_fire(self, st: _SessionState, trig: InsightTrigger) -> InsightTrigger | None:
        """Apply the gates. Item changes blocked only by debounce are kept as pending."""
        if st.in_flight or self._paused(trig.tenant_id, trig.session_id):
            return None
        now = self._clock()
        if st.last_fired is not None and now - st.last_fired < self.min_interval_s:
            if trig.reason != "topic_shift":
                st.pending = trig
            return None
        st.in_flight, st.last_fired, st.pending = True, now, None
        return trig

    async def on_item_change(
        self,
        tenant_id: str,
        session_id: str,
        *,
        slide: int | None = None,
        agenda_item_id: str | None = None,
    ) -> InsightTrigger | None:
        st = self._st(tenant_id, session_id)
        reason: Reason | None = None
        if agenda_item_id is not None and agenda_item_id != st.agenda_item_id:
            reason = "agenda_item_change"
        elif slide is not None and slide != st.slide:
            reason = "slide_change"
        if agenda_item_id is not None:
            st.agenda_item_id = agenda_item_id
        if slide is not None:
            st.slide = slide
        if reason is None:
            return None
        item_key = agenda_item_id or st.agenda_item_id
        trig = InsightTrigger(
            tenant_id, session_id, reason, item_key, content_hash("item", item_key, st.slide)
        )
        return self._try_fire(st, trig)

    async def on_segments(
        self, tenant_id: str, session_id: str, segments: list[Segment]
    ) -> InsightTrigger | None:
        """Feed a batch of final segments. Embeds at most once per call."""
        st = self._st(tenant_id, session_id)
        fresh = [
            s.text for s in segments if s.is_final and s.source != "assistant" and s.text.strip()
        ]
        if fresh:
            st.buffer = (st.buffer + fresh)[-self.window :]
        if st.pending is not None:
            fired = self._try_fire(st, st.pending)
            if fired:
                return fired
        if not fresh or len(st.buffer) < self.window or self._paused(tenant_id, session_id):
            return None
        text = " ".join(st.buffer)
        st.buffer = []
        (embedding,) = await self.llm.embed(
            [text],
            self.config.embed_model,
            headers=call_headers(tenant_id, "live_insight_embed", session_id),
        )
        previous, st.prev_embedding = st.prev_embedding, embedding
        if previous is None or _cosine(embedding, previous) >= self.similarity_threshold:
            return None
        trig = InsightTrigger(
            tenant_id, session_id, "topic_shift", st.agenda_item_id, content_hash("topic", text), text
        )
        return self._try_fire(st, trig)


@dataclass
class LiveContext:
    agenda_item_title: str
    doc_ids: list[str] | None = None
    recent_text: str = ""
    web_search: bool = False  # only true when the user explicitly asked for it


class LiveInsightGenerator:
    SYSTEM = (
        "You assist a board meeting live. From the evidence, give at most two short insights relevant to "
        "the current agenda item. Return JSON that matches the schema. Cite evidence ids like E1 in "
        "citation_ids. Use only the evidence."
    )

    def __init__(
        self,
        caller: ModelCaller,
        retriever: Retriever,
        trigger: LiveInsightTrigger,
        publish: Publish | None = None,
        tools: ToolProvider | None = None,
    ):
        self.caller = caller
        self.retriever = retriever
        self.trigger = trigger
        self.publish = publish
        self.tools = tools
        self._cache: dict[tuple[str, str, str | None, str], Artifact] = {}

    async def run(self, event: InsightTrigger, identity: Identity, ctx: LiveContext) -> Artifact | None:
        try:
            return await self._generate(event, identity, ctx)
        finally:
            self.trigger.finished(event.tenant_id, event.session_id)

    async def _generate(
        self, event: InsightTrigger, identity: Identity, ctx: LiveContext
    ) -> Artifact | None:
        key = (event.tenant_id, event.session_id, event.agenda_item_id, event.topic_hash)
        artifact = self._cache.get(key)
        if artifact is None:
            artifact = await self._build(event, identity, ctx)
            if artifact is None:
                return None
            self._cache[key] = artifact
        if self.publish is not None:
            await self.publish(
                "insights",
                "insight.live",
                {
                    "tenant_id": event.tenant_id,
                    "session_id": event.session_id,
                    "reason": event.reason,
                    "artifact": artifact.model_dump(mode="json"),
                },
            )
        return artifact

    async def _build(
        self, event: InsightTrigger, identity: Identity, ctx: LiveContext
    ) -> Artifact | None:
        query = f"{ctx.agenda_item_title}\n{ctx.recent_text or event.window_text}".strip()
        passages = await self.retriever.search(
            SearchRequest(
                tenant_id=event.tenant_id,
                user_id=identity.user_id,
                query=query,
                scope=SearchScope(doc_ids=ctx.doc_ids, session_id=event.session_id),
                k=6,
            )
        )
        if ctx.web_search and self.tools is not None:
            for tool in await self.tools.tools(identity):
                if tool.name == "web_search":
                    try:
                        found = await asyncio.wait_for(tool.run({"query": query}), tool.timeout_s)
                    except Exception:  # noqa: BLE001  web search is optional extra evidence
                        found = []
                    passages += [
                        p.model_copy(
                            update={"citation": p.citation.model_copy(update={"external_source": "web_search"})}
                        )
                        for p in found
                    ]
        if not passages:
            return None
        art_type = self.caller.config.artifact_type("insights")
        slot, id_map = evidence_slot(passages)
        resp, built = await self.caller.call(
            tenant_id=event.tenant_id,
            session_id=event.session_id,
            tier="small",
            feature="live_insight",
            system=self.SYSTEM,
            task=f"Current agenda item: {ctx.agenda_item_title}",
            slots=[slot],
            response_schema=art_type.output_schema or None,
            max_output_tokens=600,
        )
        content: dict[str, Any] = resp.parsed or {"insights": []}
        kept = built.kept_items.get("evidence", [])
        citations = []
        for insight in content.get("insights", []):
            valid, _ = verify_citations(insight.get("citation_ids", []), id_map, kept=kept)
            insight["citation_ids"] = [c for c in insight.get("citation_ids", []) if c in id_map]
            citations.extend(valid)
        return Artifact(
            artifact_id="live-" + content_hash(*(event.tenant_id, event.session_id, event.topic_hash))[:16],
            tenant_id=event.tenant_id,
            session_id=event.session_id,
            type="insights",
            content=content,
            citations=citations,
            status="draft",
            input_hash=event.topic_hash,
            model=resp.model,
        )
