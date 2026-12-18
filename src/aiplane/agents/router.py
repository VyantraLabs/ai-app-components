"""Decide which pipeline a chat turn takes. Rules first; one small model call only when rules cannot tell."""
from __future__ import annotations

import json
import re

from ..core.models import Identity
from .llmcall import ModelCaller
from .models import ChatTurn, Route, RouteDecision

_LONG_TASK = re.compile(
    r"\b(regenerate|re-generate|rebuild|refresh|redo|recreate)\b.*\b(insights?|minutes|agenda|summar(y|ies))\b",
    re.IGNORECASE,
)
_MEETING_STATE = re.compile(
    r"\bwhat(?:'s| is)? (?:the )?(?:current )?(?:slide|page)\b|\bwhich (?:slide|agenda item|item)\b"
    r"|\bwhat slide\b|\bwhich agenda\b|\bwho(?:'s| is) (?:presenting|speaking|the presenter)\b"
    r"|\bcurrent (?:slide|agenda item|presenter)\b|\bwhere are we (?:on|in) the agenda\b",
    re.IGNORECASE,
)

ROUTES = ("meeting_state", "documents", "external", "long_task")

ROUTE_SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["route", "reason"],
    "properties": {
        "route": {"type": "string", "enum": list(ROUTES)},
        "reason": {"type": "string"},
    },
}

ROUTER_PROMPT = (
    "Classify the user's message for a board meeting assistant. Answer with JSON {route, reason}. "
    "meeting_state: asks which slide, agenda item or presenter is current. "
    "documents: asks about the content of the meeting papers, past decisions or the discussion. "
    "external: needs outside information (web, news, connected systems). "
    "long_task: asks to regenerate or rebuild insights, minutes, agenda or summaries."
)


def long_task_artifact(message: str) -> str | None:
    """Artifact type named in the message, if any."""
    lowered = message.lower()
    for word, artifact in (
        ("insight", "insights"),
        ("minutes", "minutes"),
        ("agenda", "agenda"),
        ("summar", "section_summary"),
    ):
        if word in lowered:
            return artifact
    return None


class Router:
    def __init__(self, caller: ModelCaller):
        self.caller = caller

    def by_rules(self, turn: ChatTurn, tenant_id: str | None = None) -> RouteDecision | None:
        if _LONG_TASK.search(turn.message):
            return RouteDecision(route="long_task", reason="rule: regenerate verb")
        if _MEETING_STATE.search(turn.message):
            return RouteDecision(route="meeting_state", reason="rule: meeting-state question")
        if turn.scope is not None:
            return RouteDecision(route="documents", reason="rule: scope chosen in the UI")
        if turn.persona_id is not None and not self._persona_has_tools(turn.persona_id, tenant_id):
            return RouteDecision(route="documents", reason="rule: persona chosen in the UI")
        return None

    def _persona_has_tools(self, persona_id: str, tenant_id: str | None) -> bool:
        """A persona that may use tools leaves the choice between documents and external to the model."""
        return bool(self.caller.config.persona(persona_id, tenant_id).allowed_tools)

    async def route(self, turn: ChatTurn, identity: Identity) -> RouteDecision:
        decided = self.by_rules(turn, identity.tenant_id)
        if decided:
            return decided
        resp, _ = await self.caller.call(
            tenant_id=identity.tenant_id,
            session_id=turn.session_id,
            tier="small",
            feature="chat_route",
            system=ROUTER_PROMPT,
            task=turn.message,
            response_schema=ROUTE_SCHEMA,
            max_output_tokens=100,
        )
        try:
            data = resp.parsed if resp.parsed is not None else json.loads(resp.text)
            route: Route = data["route"]
            if route not in ROUTES:
                raise ValueError(route)
            return RouteDecision(route=route, reason=str(data.get("reason", "")), model_calls=1)
        except (ValueError, KeyError, TypeError):
            # An unusable routing answer falls back to the safest route: grounded in documents.
            return RouteDecision(route="documents", reason="router answer unusable", model_calls=1)
