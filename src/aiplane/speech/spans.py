"""Time spans whose speech is excluded, each with the caller's reason (a wake word, a spoken reply).

Why: excluded speech must never become generated output or model input. Spans are recorded as they
happen and consulted for every transcript segment. The reason is not stored.
"""
from __future__ import annotations


class ExcludedSpans:
    def __init__(self, min_overlap: float = 0.5, max_open_ms: int = 30_000):
        self.min_overlap = min_overlap
        self.max_open_ms = max_open_ms
        self._closed: list[tuple[int, int, str]] = []
        self._open: tuple[int, str] | None = None

    def add(self, start_ms: int, end_ms: int, reason: str) -> None:
        """A span whose end is known."""
        if end_ms > start_ms:
            self._closed.append((start_ms, end_ms, reason))

    def open(self, start_ms: int, reason: str) -> None:
        """A span whose end is not known yet."""
        self.close(start_ms)
        self._open = (start_ms, reason)

    def close(self, end_ms: int) -> None:
        if self._open is not None:
            start, reason = self._open
            self._open = None
            self.add(start, end_ms, reason)

    def excluded(self, start_ms: int, end_ms: int) -> str | None:
        """A reason when more than `min_overlap` of the segment lies inside spans, else None.

        Overlapping spans are not counted twice. The reason is the one covering most of the segment.
        """
        spans = list(self._closed)
        if self._open is not None:
            start, reason = self._open
            spans.append((start, start + self.max_open_ms, reason))
        if end_ms <= start_ms:
            return next((r for s, e, r in spans if s <= start_ms < e), None)
        covered, reached = 0, start_ms
        by_reason: dict[str, int] = {}
        for s, e, reason in sorted(spans):
            overlap = min(e, end_ms) - max(s, start_ms)
            if overlap <= 0:
                continue
            by_reason[reason] = by_reason.get(reason, 0) + overlap
            covered += max(0, min(e, end_ms) - max(s, reached))
            reached = max(reached, min(e, end_ms))
        if covered / (end_ms - start_ms) <= self.min_overlap:
            return None
        return max(by_reason, key=by_reason.__getitem__)
