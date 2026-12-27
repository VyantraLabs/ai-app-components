"""Request and response types of the chat pipeline."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

from ..core.models import Citation, JobRequest, SearchScope

Route = Literal["session_context", "documents", "external", "long_task"]
Phase = Literal["pre", "live", "post"]


class ChatTurn(BaseModel):
    conversation_id: str
    session_id: str | None = None
    persona_id: str | None = None
    message: str
    scope: SearchScope | None = None
    phase: Phase = "live"


class ChatAnswer(BaseModel):
    text: str
    citations: list[Citation] = Field(default_factory=list)
    route: Route
    grounded: bool = False
    model_calls: int = 0
    tool_errors: list[str] = Field(default_factory=list)
    degraded: bool = False  # evidence came from a reranker fallback (fused order)
    job_request: JobRequest | None = None
    cached: bool = False


class RouteDecision(BaseModel):
    route: Route
    reason: str
    model_calls: int = 0
