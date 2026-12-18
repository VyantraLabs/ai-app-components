"""Enrolled speaker voices and conservative matching.

Voice embeddings are BIOMETRIC data. This module stores them through a VoiceStore port;
the production adapter must encrypt them at rest, apply a retention policy and honour
`forget`. Enrolment needs explicit consent. A wrong name is worse than no name, so a match
needs both a minimum score and a minimum margin over the runner-up.
"""
from __future__ import annotations

import math
from typing import Protocol


class ConsentRequired(Exception):
    """Enrolment refused: the speaker did not consent."""


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    return 0.0 if na == 0 or nb == 0 else dot / (na * nb)


class VoiceStore(Protocol):
    async def put(self, tenant_id: str, speaker_id: str, embedding: list[float]) -> None: ...
    async def delete(self, tenant_id: str, speaker_id: str) -> None: ...
    async def all(self, tenant_id: str) -> dict[str, list[float]]: ...


class InMemoryVoiceStore:
    def __init__(self) -> None:
        self._data: dict[tuple[str, str], list[float]] = {}

    async def put(self, tenant_id: str, speaker_id: str, embedding: list[float]) -> None:
        self._data[(tenant_id, speaker_id)] = list(embedding)

    async def delete(self, tenant_id: str, speaker_id: str) -> None:
        self._data.pop((tenant_id, speaker_id), None)

    async def all(self, tenant_id: str) -> dict[str, list[float]]:
        return {s: e for (t, s), e in self._data.items() if t == tenant_id}


class VoiceRegistry:
    def __init__(self, store: VoiceStore | None = None, threshold: float = 0.75, min_margin: float = 0.1):
        self.store = store or InMemoryVoiceStore()
        self.threshold = threshold
        self.min_margin = min_margin

    async def enroll(self, tenant_id: str, speaker_id: str, embedding: list[float], consent: bool) -> None:
        if not consent:
            raise ConsentRequired("voice enrolment requires the speaker's explicit consent")
        await self.store.put(tenant_id, speaker_id, embedding)

    async def forget(self, tenant_id: str, speaker_id: str) -> None:
        await self.store.delete(tenant_id, speaker_id)

    async def match(self, tenant_id: str, embedding: list[float]) -> tuple[str | None, float]:
        """(speaker_id or None, best score). Tenants never see each other's voices."""
        scored = sorted(
            ((cosine(embedding, e), s) for s, e in (await self.store.all(tenant_id)).items()),
            reverse=True,
        )
        if not scored:
            return None, 0.0
        best, speaker = scored[0]
        runner_up = scored[1][0] if len(scored) > 1 else None
        if best < self.threshold or (runner_up is not None and best - runner_up < self.min_margin):
            return None, best
        return speaker, best
