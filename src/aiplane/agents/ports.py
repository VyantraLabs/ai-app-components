"""Ports the agents need from the host beyond aiplane.core: conversation memory and session context."""
from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, Field

from ..core.ports import SessionAudience


class ConversationTurn(BaseModel):
    role: str  # "user" or "assistant"
    content: str


class ConversationState(BaseModel):
    summary: str = ""
    summarised_turns: int = 0  # how many leading turns the summary already covers
    turns: list[ConversationTurn] = Field(default_factory=list)


class ConversationStore(Protocol):
    async def load(self, tenant_id: str, user_id: str, conversation_id: str) -> ConversationState: ...
    async def append(
        self, tenant_id: str, user_id: str, conversation_id: str, turns: list[ConversationTurn]
    ) -> None: ...
    async def set_summary(
        self, tenant_id: str, user_id: str, conversation_id: str, summary: str, summarised_turns: int
    ) -> None: ...


class InMemoryConversationStore:
    """Keyed by tenant, user and conversation: a guessed conversation id never reaches another user."""

    def __init__(self) -> None:
        self._data: dict[tuple[str, str, str], ConversationState] = {}

    async def load(self, tenant_id: str, user_id: str, conversation_id: str) -> ConversationState:
        return self._data.get((tenant_id, user_id, conversation_id), ConversationState()).model_copy(deep=True)

    async def append(
        self, tenant_id: str, user_id: str, conversation_id: str, turns: list[ConversationTurn]
    ) -> None:
        key = (tenant_id, user_id, conversation_id)
        self._data.setdefault(key, ConversationState()).turns.extend(turns)

    async def set_summary(
        self, tenant_id: str, user_id: str, conversation_id: str, summary: str, summarised_turns: int
    ) -> None:
        state = self._data.setdefault((tenant_id, user_id, conversation_id), ConversationState())
        state.summary, state.summarised_turns = summary, summarised_turns


class SessionContext(BaseModel):
    """What is going on in a session right now: named facts and an optional rolling text window."""

    facts: dict[str, str] = Field(default_factory=dict)
    recent_text: str = ""


class SessionContextSource(SessionAudience, Protocol):
    async def current(self, tenant_id: str, session_id: str) -> SessionContext | None: ...


class StaticSessionContext:
    """Returns the same context for every session; for tests and demos."""

    def __init__(self, context: SessionContext | None, audience: list[str] | None = None):
        self.context = context
        self.members = list(audience or [])

    async def current(self, tenant_id: str, session_id: str) -> SessionContext | None:
        return self.context

    async def audience(self, tenant_id: str, session_id: str) -> list[str]:
        return list(self.members)
