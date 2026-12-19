"""Ports: the only ways aiplane components reach the host application or infrastructure.

Host ports (implemented by adapters in aiplane.core.adapters, or by the host):
    TokenVerifier, PrincipalResolver, DocumentSource, ResultSink, NotificationSink, ToolProvider,
    SessionAudience

Infrastructure ports (implemented inside aiplane, swappable in tests):
    LLMClient, EventBus, Reranker, Retriever
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Protocol, runtime_checkable

from .models import (
    Artifact,
    DocumentBlob,
    Identity,
    JobEvent,
    LLMResponse,
    Message,
    Passage,
    SearchRequest,
)


class RateLimited(Exception):
    """Raised by an LLMClient when the gateway answers 429."""

    def __init__(self, retry_after: float | None = None):
        super().__init__("rate limited")
        self.retry_after = retry_after


class NonRetryable(Exception):
    """Schema, content-filter or validation failure. Do not retry."""


# ------------------------------------------------------------- host ports

@runtime_checkable
class TokenVerifier(Protocol):
    async def verify(self, token: str) -> Identity: ...


@runtime_checkable
class PrincipalResolver(Protocol):
    async def principals(self, tenant_id: str, user_id: str) -> set[str]: ...


@runtime_checkable
class SessionAudience(Protocol):
    async def audience(self, tenant_id: str, session_id: str) -> list[str]:
        """User ids of everyone who can see the session's shared artifacts, now and later.
        Empty means no audience: nothing shared is generated."""
        ...


@runtime_checkable
class DocumentSource(Protocol):
    async def fetch(self, tenant_id: str, doc_id: str) -> DocumentBlob: ...


@runtime_checkable
class ResultSink(Protocol):
    async def store(self, artifact: Artifact) -> None: ...


@runtime_checkable
class NotificationSink(Protocol):
    async def notify(self, event: JobEvent) -> None: ...


class Tool:
    """An external capability (connector search, web search) the agent may call."""

    def __init__(
        self,
        name: str,
        description: str,
        run: Callable[[dict[str, Any]], Awaitable[list[Passage]]],
        timeout_s: float = 2.0,
    ):
        self.name = name
        self.description = description
        self.run = run
        self.timeout_s = timeout_s


@runtime_checkable
class ToolProvider(Protocol):
    async def tools(self, identity: Identity) -> list[Tool]: ...


# ------------------------------------------------------------- infrastructure ports

@runtime_checkable
class LLMClient(Protocol):
    async def chat(
        self,
        messages: list[Message],
        model: str,
        *,
        max_tokens: int = 1024,
        response_schema: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> LLMResponse: ...

    async def embed(
        self, texts: list[str], model: str, *, headers: dict[str, str] | None = None
    ) -> list[list[float]]: ...


@runtime_checkable
class EventBus(Protocol):
    async def publish(self, subject: str, payload: dict[str, Any]) -> None: ...


@runtime_checkable
class Reranker(Protocol):
    async def rerank(self, query: str, passages: list[Passage], top_k: int) -> list[Passage]: ...


@runtime_checkable
class Retriever(Protocol):
    async def search(self, request: SearchRequest) -> list[Passage]: ...
