"""Answer cache for one user's repeats within one conversation and session.

Why so narrow: the prompt holds that conversation's history and that session's facts, and two users
with equal principals can still differ in access (per-user checks at query time).
"""
from __future__ import annotations

import re
import time
from collections.abc import Callable

from ..core.models import SearchScope, content_hash
from .models import ChatAnswer


def normalise_question(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", text.lower())).strip()


def cache_key(
    tenant_id: str,
    persona_id: str | None,
    question: str,
    scope: SearchScope | None,
    principals: set[str],
    *,
    user_id: str,
    session_id: str | None,
    conversation_id: str,
) -> str:
    return content_hash(
        tenant_id,
        user_id,
        session_id,
        conversation_id,
        persona_id,
        normalise_question(question),
        scope.model_dump() if scope else None,
        sorted(principals),
    )


class AnswerCache:
    def __init__(self, ttl_s: float = 120.0, clock: Callable[[], float] = time.monotonic):
        self.ttl_s = ttl_s
        self._clock = clock
        self._items: dict[str, tuple[float, ChatAnswer]] = {}

    def get(self, key: str) -> ChatAnswer | None:
        entry = self._items.get(key)
        if entry is None:
            return None
        stored_at, answer = entry
        if self._clock() - stored_at > self.ttl_s:
            del self._items[key]
            return None
        return answer.model_copy(update={"cached": True, "model_calls": 0})

    def put(self, key: str, answer: ChatAnswer) -> None:
        self._items[key] = (self._clock(), answer)
