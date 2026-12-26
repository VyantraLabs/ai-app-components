"""Decide which pipeline a chat turn takes. Rules first; one small model call only when rules cannot tell."""
from __future__ import annotations

import json
import re

from ..core.models import Identity
from .llmcall import ModelCaller
from .models import ChatTurn, Route, RouteDecision

_REGENERATE = r"regenerate|re-generate|rebuild|refresh|redo|recreate"

ROUTES = ("session_context", "documents", "external", "long_task")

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
    "Classify the user's message for an assistant. Answer with JSON {route, reason}. "
    "session_context: asks what is current in the running session (what is shown, active or who is speaking). "
    "documents: asks about the content of the documents, past decisions or the discussion. "
    "external: needs outside information (web, news, connected systems). "
    "long_task: asks to regenerate or rebuild a generated output."
)


def long_task_artifact(message: str, regenerate: dict[str, str]) -> str | None:
    """Job type named in the message, if any."""
    return next((t for word, t in regenerate.items() if re.search(word, message, re.IGNORECASE)), None)


class Router:
    def __init__(self, caller: ModelCaller):
        self.caller = caller

    def by_rules(self, turn: ChatTurn, tenant_id: str | None = None) -> RouteDecision | None:
        rules = self.caller.config.agents
        if rules.regenerate and re.search(
            rf"\b(?:{_REGENERATE})\b.*\b(?:{'|'.join(rules.regenerate)})\b", turn.message, re.IGNORECASE
        ):
            return RouteDecision(route="long_task", reason="rule: regenerate verb")
        if any(re.search(p, turn.message, re.IGNORECASE) for p in rules.context_patterns):
            return RouteDecision(route="session_context", reason="rule: session-context question")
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
            user_id=identity.user_id,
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
