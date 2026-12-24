"""Agents: chat turns with personas, routing, citations and live insights over aiplane.core ports."""
# Lazy exports (PEP 562): a host port such as `aiplane.agents:StaticSessionContext` is loaded by every service that reads the
# shared host ports, including the realtime bridge, whose image has neither fastapi nor the runtime's dependencies.
from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # for type checkers only; nothing is imported at run time
    from .api import create_app
    from .budget import SessionBudget
    from .cache import AnswerCache, cache_key
    from .live_insights import (
        InsightTrigger,
        LiveContext,
        LiveInsightGenerator,
        LiveInsightTrigger,
    )
    from .models import ChatAnswer, ChatTurn, Route, RouteDecision
    from .ports import (
        ConversationStore,
        InMemoryConversationStore,
        SessionContext,
        SessionContextSource,
        StaticSessionContext,
    )
    from .router import Router
    from .runtime import AgentDeps, AgentRuntime, realtime_publish

_MODULE = {
    "create_app": "api",
    "SessionBudget": "budget",
    "AnswerCache": "cache",
    "cache_key": "cache",
    "InsightTrigger": "live_insights",
    "LiveContext": "live_insights",
    "LiveInsightGenerator": "live_insights",
    "LiveInsightTrigger": "live_insights",
    "ChatAnswer": "models",
    "ChatTurn": "models",
    "Route": "models",
    "RouteDecision": "models",
    "ConversationStore": "ports",
    "InMemoryConversationStore": "ports",
    "SessionContext": "ports",
    "SessionContextSource": "ports",
    "StaticSessionContext": "ports",
    "Router": "router",
    "AgentDeps": "runtime",
    "AgentRuntime": "runtime",
    "realtime_publish": "runtime",
}

__all__ = [
    "AgentDeps",
    "AgentRuntime",
    "AnswerCache",
    "ChatAnswer",
    "ChatTurn",
    "ConversationStore",
    "InMemoryConversationStore",
    "InsightTrigger",
    "LiveContext",
    "LiveInsightGenerator",
    "LiveInsightTrigger",
    "Route",
    "RouteDecision",
    "Router",
    "SessionBudget",
    "SessionContext",
    "SessionContextSource",
    "StaticSessionContext",
    "cache_key",
    "create_app",
    "realtime_publish",
]


def __getattr__(name: str) -> Any:
    module = _MODULE.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(importlib.import_module(f".{module}", __name__), name)


def __dir__() -> list[str]:
    return sorted(__all__)
