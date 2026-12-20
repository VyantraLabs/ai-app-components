"""Live insights: decide WHEN to generate (cheap), then generate once (retrieval + one small model call).

Why: generating on every utterance burns budget and floods the room. The trigger fires on a
change of a configured session fact, or when the conversation moves to a new topic, and is gated by
debounce, one-in-flight and the session budget. Excluded speech never counts.

An insight is shown to the whole session, so it is built only from what the session's whole
audience may read. No audience: nothing is searched, generated or published.
"""
from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from ..core.access import AudienceUnsupported, audience_key
from ..core.config import LiveInsightConfig, PlatformConfig
from ..core.llm import call_headers
from ..core.models import (
    Artifact,
    Identity,
    SearchRequest,
    SearchScope,
    Segment,
    content_hash,
)
from ..core.ports import LLMClient, Retriever, SessionAudience, ToolProvider
from ..ctxbuild import evidence_slot, verify_citations
from .budget import SessionBudget
from .llmcall import ModelCaller
from .runtime import Publish

log = logging.getLogger(__name__)

Reason = Literal["context_change", "topic_shift"]


def _cosine(a: list[float], b: list[float]) -> float:
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(x * x for x in b))
    return 0.0 if na == 0 or nb == 0 else sum(x * y for x, y in zip(a, b, strict=False)) / (na * nb)


@dataclass
class InsightTrigger:
    tenant_id: str
    session_id: str
    reason: Reason
    context: dict[str, str]  # the session facts seen when it fired
    topic_hash: str
    window_text: str = ""
    retractions: int = 0  # how many the session had seen when the window was read


@dataclass
class _SessionState:
    buffer: list[str] = field(default_factory=list)
    prev_embedding: list[float] | None = None
    facts: dict[str, str] = field(default_factory=dict)
    last_fired: float | None = None
    in_flight: bool = False
    pending: InsightTrigger | None = None
    retractions: int = 0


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

    def retracted_since(self, event: InsightTrigger) -> bool:
        """True when speech was taken back after the event's window was read."""
        st = self._st(event.tenant_id, event.session_id)
        return bool(event.window_text) and event.retractions != st.retractions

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

    async def on_context_change(
        self, tenant_id: str, session_id: str, facts: dict[str, str]
    ) -> InsightTrigger | None:
        """Feed the facts that are now known; a fact not named keeps its earlier value."""
        st = self._st(tenant_id, session_id)
        live = self.config.agents.live_insight
        watched = live.trigger_facts if live else []
        changed = any(name in facts and facts[name] != st.facts.get(name) for name in watched)
        st.facts.update(facts)
        if not changed:
            return None
        topic = content_hash("context", [st.facts.get(name) for name in watched])
        return self._try_fire(st, InsightTrigger(tenant_id, session_id, "context_change", dict(st.facts), topic))

    async def on_segments(
        self, tenant_id: str, session_id: str, segments: list[Segment]
    ) -> InsightTrigger | None:
        """Feed a batch of final segments. Embeds at most once per call."""
        st = self._st(tenant_id, session_id)
        if any(s.source == "excluded" for s in segments):
            st.buffer = []  # it may hold the text being taken back
            st.prev_embedding = None
            st.retractions += 1
        fresh = [
            s.text for s in segments if s.is_final and s.source != "excluded" and s.text.strip()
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
        seen = st.retractions
        (embedding,) = await self.llm.embed(
            [text],
            self.config.embed_model,
            headers=call_headers(tenant_id, "live_insight_embed", session_id),
        )
        if seen != st.retractions:
            return None
        previous, st.prev_embedding = st.prev_embedding, embedding
        if previous is None or _cosine(embedding, previous) >= self.similarity_threshold:
            return None
        trig = InsightTrigger(
            tenant_id, session_id, "topic_shift", dict(st.facts), content_hash("topic", text), text, seen
        )
        return self._try_fire(st, trig)


@dataclass
class LiveContext:
    title: str = ""  # empty: the configured title fact of the triggering context
    doc_ids: list[str] | None = None
    recent_text: str = ""
    web_search: bool = False  # only true when the user explicitly asked for it


class LiveInsightGenerator:
    SYSTEM = (
        "You assist a live session. From the evidence, give at most two short insights relevant to "
        "the current topic. Return JSON that matches the schema. Cite evidence ids like E1 in "
        "citation_ids. Use only the evidence."
    )

    def __init__(
        self,
        caller: ModelCaller,
        retriever: Retriever,
        trigger: LiveInsightTrigger,
        publish: Publish | None = None,
        tools: ToolProvider | None = None,
        sessions: SessionAudience | None = None,
    ):
        if caller.config.agents.live_insight is None:
            raise ValueError("live insights need agents.live_insight in the configuration")
        self.config: LiveInsightConfig = caller.config.agents.live_insight
        self.caller = caller
        self.retriever = retriever
        self.trigger = trigger
        self.publish = publish
        self.tools = tools
        self.sessions = sessions
        self._cache: dict[tuple[str, str, str, str], Artifact] = {}

    async def run(self, event: InsightTrigger, identity: Identity, ctx: LiveContext) -> Artifact | None:
        try:
            return await self._generate(event, identity, ctx)
        finally:
            self.trigger.finished(event.tenant_id, event.session_id)

    async def _generate(
        self, event: InsightTrigger, identity: Identity, ctx: LiveContext
    ) -> Artifact | None:
        if self.trigger.retracted_since(event):
            return await self._skip(event, "speech_retracted")
        audience = await self._audience(event)
        if not audience:
            return await self._skip(event, "no_audience")
        facts = [event.context.get(name) for name in (*self.config.trigger_facts, self.config.title_fact)]
        akey = audience_key(audience)
        key = (event.tenant_id, event.session_id, akey, content_hash(facts, event.topic_hash))
        artifact = self._cache.get(key)
        if artifact is None:
            try:
                artifact = await self._build(event, identity, ctx, audience)
            except AudienceUnsupported:
                return await self._skip(event, "retriever_refuses_audience")
            if artifact is None:
                return None
        if self.trigger.retracted_since(event):  # taken back during the search or model call
            return await self._skip(event, "speech_retracted")
        self._cache[key] = artifact
        current = await self._audience(event)  # someone may have joined during the model call
        if not current or set(current) - set(audience):
            return await self._skip(event, "audience_changed")
        await self._send(event, "insight.live", reason=event.reason, artifact=artifact.model_dump(mode="json"))
        return artifact

    async def _audience(self, event: InsightTrigger) -> list[str]:
        if self.sessions is None:
            return []
        return sorted(set(await self.sessions.audience(event.tenant_id, event.session_id)))

    async def _send(self, event: InsightTrigger, type: str, **payload: Any) -> None:
        if self.publish is not None:
            await self.publish(
                self.config.job_type,
                type,
                {"tenant_id": event.tenant_id, "session_id": event.session_id, **payload},
            )

    async def _skip(self, event: InsightTrigger, reason: str) -> None:
        log.info("live insight skipped tenant=%s session=%s", event.tenant_id, event.session_id)
        await self._send(event, "insight.skipped", reason=reason)

    async def _build(
        self, event: InsightTrigger, identity: Identity, ctx: LiveContext, audience: list[str]
    ) -> Artifact | None:
        title = ctx.title or event.context.get(self.config.title_fact, "")
        query = f"{title}\n{ctx.recent_text or event.window_text}".strip()
        passages = await self.retriever.search(
            SearchRequest(
                tenant_id=event.tenant_id,
                user_id=identity.user_id,
                query=query,
                scope=SearchScope(doc_ids=ctx.doc_ids, session_id=event.session_id),
                k=6,
                audience=audience,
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
        art_type = self.caller.config.artifact_type(self.config.job_type)
        slot, id_map = evidence_slot(passages)
        resp, built = await self.caller.call(
            tenant_id=event.tenant_id,
            session_id=event.session_id,
            tier="small",
            feature="live_insight",
            system=self.SYSTEM,
            task=f"Current topic: {title}",
            slots=[slot],
            response_schema=art_type.output_schema or None,
            max_output_tokens=600,
        )
        content: dict[str, Any] = resp.parsed or {self.config.items_key: []}
        kept = built.kept_items.get("evidence", [])
        citations = []
        for insight in content.get(self.config.items_key, []):
            valid, _ = verify_citations(insight.get("citation_ids", []), id_map, kept=kept)
            insight["citation_ids"] = [c for c in insight.get("citation_ids", []) if c in id_map]
            citations.extend(valid)
        return Artifact(
            artifact_id="live-" + content_hash(
                event.tenant_id, event.session_id, event.topic_hash, audience_key(audience)
            )[:16],
            tenant_id=event.tenant_id,
            session_id=event.session_id,
            type=self.config.job_type,
            content=content,
            citations=citations,
            status="draft",
            input_hash=event.topic_hash,
            model=resp.model,
        )
