"""AgentRuntime: one chat turn, at most two model calls in the common case.

A turn is routed (rules, else one small-model call), then answered by the route's pipeline.
The documents and external routes make one answer call over cited evidence; session-context and
long-task routes make none. Older conversation turns are summarised only when the verbatim
window grows past a token threshold.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from ..core import correlation, telemetry
from ..core.access import NotSessionMember, require_member
from ..core.config import FactAnswer, PlatformConfig
from ..core.events import DURABLE_NS, EPHEMERAL_NS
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
from ..core.telemetry import audit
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
from .partials import PartialSender
from .ports import (
    ConversationState,
    ConversationStore,
    ConversationTurn,
    InMemoryConversationStore,
    SessionContext,
    SessionContextSource,
)
from .router import Router, long_task_artifact

log = logging.getLogger(__name__)

NOT_COVERED = "The documents do not cover this."
NO_EXTERNAL = "No external source returned anything for this question."
GENERIC_SYSTEM = (
    "You are an assistant. Use only the provided evidence and cite it as [E1], [E2]. "
    "If the evidence does not answer the question, say so plainly."
)
SUMMARY_SYSTEM = (
    "Condense the conversation so far into a short summary that keeps decisions, open questions "
    "and names. Return only the summary."
)

_TURN_ID: ContextVar[str] = ContextVar("chat_turn_id", default="")  # one per handle_turn; ties partials to the final answer
_STATS: ContextVar[dict[str, Any]] = ContextVar("chat_turn_stats")  # partials sent and cache hit, read by the turn's audit event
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
    session_context: SessionContextSource | None = None
    conversations: ConversationStore = field(default_factory=InMemoryConversationStore)
    cache: AnswerCache = field(default_factory=AnswerCache)
    budget: SessionBudget | None = None
    publish: Publish | None = None
    recent_token_threshold: int = 1500
    keep_recent_turns: int = 4
    answer_max_tokens: int = 1024
    partial_interval_s: float = 0.05  # deltas are batched to at most one publish per interval; 0 sends every delta


def realtime_publish(publisher: Any, suffix_class: str = DURABLE_NS) -> Publish:
    """Adapt a RealtimePublisher: tenant and session ids are read from the payload. The `user`
    suffix goes to the channel of `payload["user_id"]` alone."""

    async def publish(suffix: str, type: str, payload: dict[str, Any]) -> None:
        if suffix == "user":
            await publisher.notify_user(payload["tenant_id"], payload["user_id"], type, payload)
            return
        if suffix == "user_ephemeral":  # interim text: an ephemeral channel of the asker alone
            suffix = f"chat.{payload['user_id']}"  # per user within the session; RealtimeTokenIssuer offers it to that member only
            await publisher.publish_ephemeral(payload["tenant_id"], payload["session_id"], suffix, type, payload)
            return
        send = publisher.publish_ephemeral if suffix_class == EPHEMERAL_NS else publisher.publish_durable
        await send(payload["tenant_id"], payload["session_id"], suffix, type, payload)

    return publish


class MembershipUnavailable(RuntimeError):
    """The session audience port failed, so the turn was not admitted."""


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
        """One audit event per turn, whatever its outcome: ids, counts and codes, never text."""
        stats = {"partials": 0, "cache_hit": False, "model_calls": 0}
        _STATS.set(stats)
        started = time.monotonic()
        outcome, reason = "success", ""
        try:
            answer = await self._turn(turn, identity, on_token)
            stats["model_calls"] = answer.model_calls
            return answer
        except NotSessionMember:
            outcome, reason = "denied", "not_a_session_member"
            raise
        except BaseException as exc:
            outcome, reason = "error", type(exc).__name__
            raise
        finally:
            audit(
                "chat.turn", tenant_id=identity.tenant_id, user_id=identity.user_id or None,
                target={"session_id": turn.session_id, "conversation_id": turn.conversation_id} if turn.session_id
                else {"conversation_id": turn.conversation_id},
                outcome=outcome, reason=reason,  # type: ignore[arg-type]
                attributes={
                    "persona": turn.persona_id or "", "model_calls": stats["model_calls"],
                    "partial_count": stats["partials"], "cache_hit": stats["cache_hit"],
                },
                duration_ms=int((time.monotonic() - started) * 1000),
            )

    async def _turn(self, turn: ChatTurn, identity: Identity, on_token: OnToken | None) -> ChatAnswer:
        d = self.deps
        _TURN_ID.set(uuid.uuid4().hex)
        await self._admit(turn, identity)  # before anything, the answer cache included
        persona = self._persona(turn, identity)
        principals = await d.principals.principals(identity.tenant_id, identity.user_id)
        key = cache_key(
            identity.tenant_id, turn.persona_id, turn.message, turn.scope, principals,
            user_id=identity.user_id, session_id=turn.session_id, conversation_id=turn.conversation_id,
        )
        cacheable = bool(identity.user_id)  # callers without an id cannot be told apart
        hit = d.cache.get(key) if cacheable else None
        if hit is not None:
            _STATS.get()["cache_hit"] = True
            return await self._finish(turn, identity, hit, on_token)

        # When only the model can tell the route, the query is searched meanwhile: the route
        # is usually "documents", and the search would otherwise add its own delay before the answer.
        decision = self.router.by_rules(turn, identity.tenant_id)
        search = asyncio.create_task(self._search(turn, identity, persona)) if decision is None else None
        try:
            decision = decision or await self.router.route(turn, identity)
            # callers without an id would share one history, so none is read or kept for them
            state = (
                await d.conversations.load(identity.tenant_id, identity.user_id, turn.conversation_id)
                if identity.user_id else ConversationState()
            )
            calls = decision.model_calls
            route_documents = False
            if decision.route == "session_context":
                answer = await self._session_context(turn, identity)
            elif decision.route == "long_task":
                answer = self._long_task(turn, identity, state)
            elif decision.route == "external":
                answer = await self._external(turn, identity, persona, state)
            else:
                route_documents = True
                answer = await self._documents(turn, identity, persona, state, search)
        finally:
            if search is not None:
                search.cancel()
                await asyncio.gather(search, return_exceptions=True)  # an unused search may fail unnoticed
        answer = answer.model_copy(update={"model_calls": answer.model_calls + calls})
        await self._admit(turn, identity)  # removed during the model call: nothing goes out
        if route_documents and answer.grounded and cacheable and not answer.degraded:
            d.cache.put(key, answer)
        answer = await self._finish(turn, identity, answer, on_token)
        extra = await self._maybe_summarise(turn, identity)
        return answer.model_copy(update={"model_calls": answer.model_calls + extra})

    async def _admit(self, turn: ChatTurn, identity: Identity) -> None:
        if not turn.session_id:
            return
        try:
            await require_member(self.deps.session_context, identity.tenant_id, turn.session_id, identity.user_id)
        except NotSessionMember:
            raise
        except Exception as exc:
            raise MembershipUnavailable("session membership could not be checked") from exc

    # ------------------------------------------------------------------ routes

    async def _current_context(self, turn: ChatTurn, identity: Identity) -> SessionContext | None:
        if turn.session_id and self.deps.session_context:
            return await self.deps.session_context.current(identity.tenant_id, turn.session_id)
        return None

    async def _session_context(self, turn: ChatTurn, identity: Identity) -> ChatAnswer:
        context = await self._current_context(turn, identity)
        text = _context_answer(turn.message, context, self.deps.config.agents.fact_answers)
        return ChatAnswer(text=text, route="session_context", grounded=context is not None)

    def _long_task(self, turn: ChatTurn, identity: Identity, state: ConversationState) -> ChatAnswer:
        regenerate = self.deps.config.agents.regenerate
        artifact = long_task_artifact(turn.message, regenerate)
        if artifact is None:
            names = ", ".join(dict.fromkeys(t.replace("_", " ") for t in regenerate.values()))
            return ChatAnswer(
                text=f"Which would you like me to regenerate: {names}?" if names
                else "There is nothing I can regenerate.",
                route="long_task",
            )
        request = JobRequest(
            type=artifact,
            tenant_id=identity.tenant_id,
            session_id=turn.session_id,
            correlation_id=correlation.current.get(),
            inputs={"requested_by": identity.user_id, "conversation_id": turn.conversation_id},
            idempotency_key=content_hash(
                identity.tenant_id, turn.session_id, artifact, turn.conversation_id, len(state.turns),
                # without a session the job is this user's alone, and so is its key
                *([] if turn.session_id else [identity.user_id]),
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
        search: asyncio.Task[list[Passage]] | None,
    ) -> ChatAnswer:
        profile = persona.retrieval_profile if persona else {}
        passages = await (search or self._search(turn, identity, persona))
        if not passages:
            return ChatAnswer(text=NOT_COVERED, route="documents", grounded=False)
        answer = await self._answer(turn, identity, persona, state, passages, "documents", profile)
        if getattr(passages, "degraded", False):
            telemetry.counter("aiplane.agents.degraded_answers").add(1)
            answer = answer.model_copy(update={"degraded": True})
        return answer

    async def _search(self, turn: ChatTurn, identity: Identity, persona: Persona | None) -> list[Passage]:
        profile = persona.retrieval_profile if persona else {}
        return await self.deps.retriever.search(
            SearchRequest(
                tenant_id=identity.tenant_id,
                user_id=identity.user_id,
                query=turn.message,
                scope=turn.scope or SearchScope(),
                k=int(profile.get("k", 8)),
            )
        )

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
        context = await self._current_context(turn, identity)
        if context is not None:
            slots.append(
                Slot("session_context", 3, _context_block(context), trim="truncate_head", header="Session context:")
            )
        history = _conversation_block(state)
        if history:
            slots.append(Slot("conversation", 4, history, trim="truncate_head", header="Conversation so far:"))
        sender = self._partial_sender(turn, identity)
        try:
            resp, built = await self.caller.call(
                tenant_id=identity.tenant_id,
                session_id=turn.session_id,
                user_id=identity.user_id,
                tier=persona.model_tier if persona else "large",
                feature=f"chat_{route}",
                system=persona.system_prompt if persona else GENERIC_SYSTEM,
                task=turn.message,
                slots=slots,
                max_output_tokens=self.deps.answer_max_tokens,
                on_delta=sender.add if sender else None,
            )
        except BaseException:
            if sender:
                await sender.finish(failed=True)
                _STATS.get()["partials"] += sender.published
            raise
        if sender:
            await sender.finish()
            _STATS.get()["partials"] += sender.published
        ids = extract_citation_ids(resp.text)
        valid, invalid = verify_citations(ids, id_map, kept=built.kept_items.get("evidence", []))
        text = resp.text
        for bad in invalid:
            text = re.sub(rf"\s*\[{bad}\]", "", text)
        return ChatAnswer(
            text=text, citations=valid, route=route, grounded=bool(valid), model_calls=1
        )

    def _partial_sender(self, turn: ChatTurn, identity: Identity) -> PartialSender | None:
        """Interim text goes only to the asker, as `_finish` does with the answer. The text is
        built from the asker's own evidence, because the model call already is."""
        if self.deps.publish is None or not turn.session_id or not identity.user_id:
            return None
        base = {
            "tenant_id": identity.tenant_id, "session_id": turn.session_id, "conversation_id": turn.conversation_id,
            "user_id": identity.user_id, "turn_id": _TURN_ID.get(),
        }
        return PartialSender(self.deps.publish, base, self.deps.partial_interval_s, lambda: self._admit(turn, identity))

    async def _finish(
        self, turn: ChatTurn, identity: Identity, answer: ChatAnswer, on_token: OnToken | None
    ) -> ChatAnswer:
        # The LLMClient port has no streaming method, so the full text goes out as one chunk.
        if on_token is not None:
            await on_token(answer.text)
        if self.deps.publish is not None and turn.session_id:
            # built with the asker's access, so it goes to the asker and not to the session
            try:
                await self.deps.publish(
                    "user",
                    "chat.message",
                    {
                        "tenant_id": identity.tenant_id,
                        "session_id": turn.session_id,
                        "conversation_id": turn.conversation_id,
                        "user_id": identity.user_id,
                        "turn_id": _TURN_ID.get(),
                        "answer": answer.model_dump(mode="json"),
                    },
                )
            except Exception:  # noqa: BLE001  the answer is still returned and kept
                # no traceback: its text can quote the user id or the answer
                log.warning("chat answer not published tenant=%s session=%s", identity.tenant_id, turn.session_id)
        if not identity.user_id:
            return answer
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
        if not identity.user_id:
            return 0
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
            user_id=identity.user_id,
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


def _fact_lines(context: SessionContext) -> list[str]:
    return [f"{name.replace('_', ' ').capitalize()}: {value}" for name, value in context.facts.items()]


def _context_block(context: SessionContext) -> str:
    lines = _fact_lines(context)
    if context.recent_text:
        lines.append(f"Recent text:\n{context.recent_text}")
    return "\n".join(lines)


def _context_answer(message: str, context: SessionContext | None, answers: list[FactAnswer]) -> str:
    if context is None:
        return "No session is in progress for this conversation."
    out = [
        a.answer.format(value=context.facts[a.fact]) if a.fact in context.facts else a.missing
        for a in answers
        if re.search(a.match, message, re.IGNORECASE)
    ]
    return " ".join(filter(None, out)) or "\n".join(_fact_lines(context)) or "No session information is available."
