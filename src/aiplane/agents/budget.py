"""Per-session token budget and the order in which optional work is switched off.

Why: a long session must not exhaust the tenant's model budget on background work. Insights
pause first, interim caption translation next. Chat and transcription are never paused here.
"""
from __future__ import annotations

from typing import Literal

from ..core.models import Usage

Degradation = Literal["normal", "pause_insights", "pause_interim_translation"]


class SessionBudget:
    def __init__(
        self,
        session_token_limit: int,
        pause_insights_at: float = 0.8,
        pause_interim_translation_at: float = 0.9,
    ):
        if session_token_limit <= 0:
            raise ValueError("session_token_limit must be positive")
        self.limit = session_token_limit
        self.pause_insights_at = pause_insights_at
        self.pause_interim_translation_at = pause_interim_translation_at
        self._used: dict[tuple[str, str], int] = {}

    def record(self, tenant_id: str, session_id: str, usage: Usage) -> None:
        key = (tenant_id, session_id)
        self._used[key] = self._used.get(key, 0) + usage.total

    def used(self, tenant_id: str, session_id: str) -> int:
        return self._used.get((tenant_id, session_id), 0)

    def degradation(self, tenant_id: str, session_id: str) -> Degradation:
        fraction = self.used(tenant_id, session_id) / self.limit
        if fraction >= self.pause_interim_translation_at:
            return "pause_interim_translation"
        if fraction >= self.pause_insights_at:
            return "pause_insights"
        return "normal"

    def insights_paused(self, tenant_id: str, session_id: str) -> bool:
        return self.degradation(tenant_id, session_id) != "normal"
