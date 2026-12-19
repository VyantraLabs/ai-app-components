"""AgentRuntime: one chat turn, at most two model calls in the common case.

A turn is routed (rules, else one small-model call), then answered by the route's pipeline.
The documents and external routes make one answer call over cited evidence; meeting-state and
long-task routes make none. Older conversation turns are summarised only when the verbatim
window grows past a token threshold.
"""
from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from ..core import correlation
from ..core.config import PlatformConfig
from ..core.models import (
    Identity,
    JobRequest,
    Passage,
    Persona,
    SearchRequest,
    SearchScope,
    content_hash,
)
from ..core.ports import LLMClient, PrincipalResolver, Retriever, Tool, ToolProvider
from ..ctxbuild import (
    Slot,
    TokenCounter,
    evidence_slot,
    extract_citation_ids,
    verify_citations,
)
from ..limiter import TokenLimiter
from .budget import SessionBudget
from .cache import AnswerCache, cache_key
from .llmcall import ModelCaller
from .models import ChatAnswer, ChatTurn, Route
from .ports import (
    ConversationState,
    ConversationStore,
    ConversationTurn,
    InMemoryConversationStore,
    MeetingState,
    MeetingStateSource,
)
from .router import Router, long_task_artifact

NOT_COVERED = "The documents do not cover this."
NO_EXTERNAL = "No external source returned anything for this question."
GENERIC_SYSTEM = (
    "You are a meeting assistant for a board. Use only the provided evidence and cite it as [E1], [E2]. "
    "If the evidence does not answer the question, say so plainly."
)
SUMMARY_SYSTEM = (
    "Condense the conversation so far into a short summary that keeps decisions, open questions "
    "and names. Return only the summary."
)

OnToken = Callable[[str], Awaitable[None]]
Publish = Callable[[str, str, dict[str, Any]], Awaitable[None]]


@dataclass
class AgentDeps:
    llm: LLMClient
    limiter: TokenLimiter
    config: PlatformConfig
    retriever: Retriever
    principals: PrincipalResolver
    tools: ToolProvider | None = None
    meeting_state: MeetingStateSource | None = None
    conversations: ConversationStore = field(default_factory=InMemoryConversationStore)
    cache: AnswerCache = field(default_factory=AnswerCache)
    budget: SessionBudget | None = None
    publish: Publish | None = None
    min_evidence_score: float = 0.2
    recent_token_threshold: int = 1500
    keep_recent_turns: int = 4
    answer_max_tokens: int = 1024


def realtime_publish(publisher: Any, suffix_class: str = "durable") -> Publish:
    """Adapt a RealtimePublisher: tenant and session ids are read from the payload."""

    async def publish(suffix: str, type: str, payload: dict[str, Any]) -> None:
        send = publisher.publish_ephemeral if suffix_class == "ephemeral" else publisher.publish_durable
        await send(payload["tenant_id"], payload["session_id"], suffix, type, payload)

    return publish


class AgentRuntime:
    def __init__(self, deps: AgentDeps, router: Router | None = None):
        self.deps = deps
        self.caller = ModelCaller(deps.llm, deps.limiter, deps.config, deps.budget)
        self.router = router or Router(self.caller)
        self.counter = TokenCounter(deps.config.model_for("small"))

    # ------------------------------------------------------------------ entry point

    async def handle_turn(
        self, turn: ChatTurn, identity: Identity, on_token: OnToken | None = None
    ) -> ChatAnswer:
        d = self.deps
        persona = self._persona(turn, identity)
        principals = await d.principals.principals(identity.tenant_id, identity.user_id)
        key = cache_key(identity.tenant_id, turn.persona_id, turn.message, turn.scope, principals)
        hit = d.cache.get(key)
        if hit is not None:
            return await self._finish(turn, identity, hit, on_token)

        decision = await self.router.route(turn, identity)
        state = await d.conversations.load(identity.tenant_id, identity.user_id, turn.conversation_id)
        calls = decision.model_calls
        if decision.route == "meeting_state":
            answer = await self._meeting_state(turn, identity)
        elif decision.route == "long_task":
            answer = self._long_task(turn, identity, state)
        elif decision.route == "external":
            answer = await self._external(turn, identity, persona, state)
        else:
            answer = await self._documents(turn, identity, persona, state, principals)
            if answer.grounded:
                d.cache.put(key, answer)
        answer = answer.model_copy(update={"model_calls": answer.model_calls + calls})
        answer = await self._finish(turn, identity, answer, on_token)
        extra = await self._maybe_summarise(turn, identity)
        return answer.model_copy(update={"model_calls": answer.model_calls + extra})

    # ------------------------------------------------------------------ routes

    async def _meeting_state(self, turn: ChatTurn, identity: Identity) -> ChatAnswer:
        ms = None
        if turn.session_id and self.deps.meeting_state:
            ms = await self.deps.meeting_state.current(identity.tenant_id, turn.session_id)
        return ChatAnswer(text=_state_text(turn.message, ms), route="meeting_state", grounded=ms is not None)

    def _long_task(self, turn: ChatTurn, identity: Identity, state: ConversationState) -> ChatAnswer:
        artifact = long_task_artifact(turn.message)
        if artifact is None:
            return ChatAnswer(
                text="Which would you like me to regenerate: insights, minutes or agenda?",
                route="long_task",
            )
        request = JobRequest(
            type=artifact,
            tenant_id=identity.tenant_id,
            session_id=turn.session_id,
            correlation_id=correlation.current.get(),
            inputs={"requested_by": identity.user_id, "conversation_id": turn.conversation_id},
            idempotency_key=content_hash(
                identity.tenant_id, turn.session_id, artifact, turn.conversation_id, len(state.turns)
            ),
        )
        return ChatAnswer(
            text=f"Regenerating {artifact.replace('_', ' ')}. You will be notified when it is ready.",
            route="long_task",
            job_request=request,
        )

    async def _documents(
        self,
        turn: ChatTurn,
        identity: Identity,
        persona: Persona | None,
        state: ConversationState,
        principals: set[str],
    ) -> ChatAnswer:
        profile = persona.retrieval_profile if persona else {}
        passages = await self.deps.retriever.search(
            SearchRequest(
                tenant_id=identity.tenant_id,
                user_id=identity.user_id,
                query=turn.message,
                scope=turn.scope or SearchScope(),
                k=int(profile.get("k", 8)),
            )
        )
        if not passages or max(p.score for p in passages) < self.deps.min_evidence_score:
            return ChatAnswer(text=NOT_COVERED, route="documents", grounded=False)
        return await self._answer(turn, identity, persona, state, passages, "documents", profile)

    async def _external(
        self, turn: ChatTurn, identity: Identity, persona: Persona | None, state: ConversationState
    ) -> ChatAnswer:
        tools = await self.deps.tools.tools(identity) if self.deps.tools else []
        if persona is not None:
            tools = [t for t in tools if t.name in persona.allowed_tools]
        passages: list[Passage] = []
        errors: list[str] = []
        outcomes = await asyncio.gather(*(self._run_tool(t, turn.message) for t in tools))
        for tool, (found, error) in zip(tools, outcomes, strict=True):
            if error:
                errors.append(f"{tool.name}: {error}")
            for p in found:
                cite = p.citation.model_copy(
                    update={"external_source": p.citation.external_source or tool.name}
                )
                passages.append(p.model_copy(update={"citation": cite}))
        passages.sort(key=lambda p: p.score, reverse=True)
        if not passages:
            return ChatAnswer(text=NO_EXTERNAL, route="external", tool_errors=errors)
        profile = persona.retrieval_profile if persona else {}
        answer = await self._answer(turn, identity, persona, state, passages, "external", profile)
        return answer.model_copy(update={"tool_errors": errors})

    @staticmethod
    async def _run_tool(tool: Tool, query: str) -> tuple[list[Passage], str | None]:
        try:
            return await asyncio.wait_for(tool.run({"query": query}), tool.timeout_s), None
        except TimeoutError:
            return [], f"timed out after {tool.timeout_s}s"
        except Exception as exc:  # noqa: BLE001  a failing tool must not fail the turn
            return [], f"failed: {type(exc).__name__}: {exc}"

    # ------------------------------------------------------------------ answering

    async def _answer(
        self,
        turn: ChatTurn,
        identity: Identity,
        persona: Persona | None,
        state: ConversationState,
        passages: list[Passage],
        route: Route,
        profile: dict[str, Any],
    ) -> ChatAnswer:
        ev_slot, id_map = evidence_slot(passages, priority=2, use_parent=bool(profile.get("use_parent")))
        slots = [ev_slot]
        ms = None
        if turn.session_id and self.deps.meeting_state:
            ms = await self.deps.meeting_state.current(identity.tenant_id, turn.session_id)
        if ms is not None:
            slots.append(
                Slot("meeting_state", 3, _state_block(ms), trim="truncate_head", header="Meeting state:")
            )
        history = _conversation_block(state)
        if history:
            slots.append(Slot("conversation", 4, history, trim="truncate_head", header="Conversation so far:"))
        resp, built = await self.caller.call(
            tenant_id=identity.tenant_id,
            session_id=turn.session_id,
            tier=persona.model_tier if persona else "large",
            feature=f"chat_{route}",
            system=persona.system_prompt if persona else GENERIC_SYSTEM,
            task=turn.message,
            slots=slots,
            max_output_tokens=self.deps.answer_max_tokens,
        )
        ids = extract_citation_ids(resp.text)
        valid, invalid = verify_citations(ids, id_map, kept=built.kept_items.get("evidence", []))
        text = resp.text
        for bad in invalid:
            text = re.sub(rf"\s*\[{bad}\]", "", text)
        return ChatAnswer(
            text=text, citations=valid, route=route, grounded=bool(valid), model_calls=1
        )

    async def _finish(
        self, turn: ChatTurn, identity: Identity, answer: ChatAnswer, on_token: OnToken | None
    ) -> ChatAnswer:
        # The LLMClient port has no streaming method, so the full text goes out as one chunk.
        if on_token is not None:
            await on_token(answer.text)
        if self.deps.publish is not None and turn.session_id:
            await self.deps.publish(
                "chat",
                "chat.message",
                {
                    "tenant_id": identity.tenant_id,
                    "session_id": turn.session_id,
                    "conversation_id": turn.conversation_id,
                    "user_id": identity.user_id,
                    "answer": answer.model_dump(mode="json"),
                },
            )
        await self.deps.conversations.append(
            identity.tenant_id,
            identity.user_id,
            turn.conversation_id,
            [
                ConversationTurn(role="user", content=turn.message),
                ConversationTurn(role="assistant", content=answer.text),
            ],
        )
        return answer

    async def _maybe_summarise(self, turn: ChatTurn, identity: Identity) -> int:
        d = self.deps
        full = await d.conversations.load(identity.tenant_id, identity.user_id, turn.conversation_id)
        pending = full.turns[full.summarised_turns :]
        if sum(self.counter.count(t.content) for t in pending) <= d.recent_token_threshold:
            return 0
        older = pending[: max(0, len(pending) - d.keep_recent_turns)]
        if not older:
            return 0
        transcript = "\n".join(f"{t.role}: {t.content}" for t in older)
        task = (f"Previous summary:\n{full.summary}\n\n" if full.summary else "") + f"New turns:\n{transcript}"
        resp, _ = await self.caller.call(
            tenant_id=identity.tenant_id,
            session_id=turn.session_id,
            tier="small",
            feature="chat_summary",
            system=SUMMARY_SYSTEM,
            task=task,
            max_output_tokens=400,
        )
        await d.conversations.set_summary(
            identity.tenant_id,
            identity.user_id,
            turn.conversation_id,
            resp.text,
            full.summarised_turns + len(older),
        )
        return 1

    def _persona(self, turn: ChatTurn, identity: Identity) -> Persona | None:
        if turn.persona_id is None:
            return None
        return self.deps.config.persona(turn.persona_id, identity.tenant_id)


# ---------------------------------------------------------------------- text helpers

def _conversation_block(state: ConversationState) -> str:
    recent = state.turns[state.summarised_turns :]
    parts = [f"Summary of earlier turns: {state.summary}"] if state.summary else []
    parts += [f"{t.role}: {t.content}" for t in recent]
    return "\n".join(parts)


def _state_block(ms: MeetingState) -> str:
    lines = []
    if ms.slide is not None:
        lines.append(f"Current slide: {ms.slide}" + (f" ({ms.slide_title})" if ms.slide_title else ""))
    if ms.agenda_item_title:
        lines.append(f"Current agenda item: {ms.agenda_item_title}")
    if ms.presenter:
        lines.append(f"Presenter: {ms.presenter}")
    if ms.recent_transcript:
        lines.append(f"Recent transcript:\n{ms.recent_transcript}")
    return "\n".join(lines)


def _state_text(message: str, ms: MeetingState | None) -> str:
    if ms is None:
        return "No meeting is in progress for this conversation."
    lowered = message.lower()
    out: list[str] = []
    if "slide" in lowered or "page" in lowered:
        out.append(
            "No slide is being shown."
            if ms.slide is None
            else f"We are on slide {ms.slide}" + (f", {ms.slide_title}." if ms.slide_title else ".")
        )
    if "agenda" in lowered or "item" in lowered:
        out.append(
            f"The current agenda item is {ms.agenda_item_title}."
            if ms.agenda_item_title
            else "No agenda item is active."
        )
    if "present" in lowered or "speak" in lowered:
        out.append(f"{ms.presenter} is presenting." if ms.presenter else "No presenter is set.")
    return " ".join(out) or _state_block(ms).split("\nRecent transcript:")[0] or "No meeting state is available."
