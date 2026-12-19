"""Time spans in which the assistant (not a session participant) is speaking or being addressed.

Why: the wake word and the assistant's spoken reply must never become generated output or insight
input. Spans are recorded as they happen and consulted for every transcript segment.
"""
from __future__ import annotations


class AssistantSpans:
    def __init__(self, min_overlap: float = 0.5, max_open_ms: int = 30_000):
        self.min_overlap = min_overlap
        self.max_open_ms = max_open_ms
        self._closed: list[tuple[int, int]] = []
        self._open_start: int | None = None

    def add(self, start_ms: int, end_ms: int) -> None:
        """A span whose end is known (for instance the reply playback)."""
        if end_ms > start_ms:
            self._closed.append((start_ms, end_ms))

    def open(self, start_ms: int) -> None:
        """The wake word fired; the end is not known yet."""
        if self._open_start is not None:
            self.close(start_ms)
        self._open_start = start_ms

    def close(self, end_ms: int) -> None:
        if self._open_start is not None:
            self.add(self._open_start, end_ms)
            self._open_start = None

    def _intervals(self) -> list[tuple[int, int]]:
        spans = list(self._closed)
        if self._open_start is not None:
            spans.append((self._open_start, self._open_start + self.max_open_ms))
        spans.sort()
        merged: list[tuple[int, int]] = []
        for start, end in spans:
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            else:
                merged.append((start, end))
        return merged

    def is_assistant(self, start_ms: int, end_ms: int) -> bool:
        """True when more than `min_overlap` of the segment lies inside assistant spans."""
        intervals = self._intervals()
        if end_ms <= start_ms:
            return any(s <= start_ms < e for s, e in intervals)
        overlap = sum(max(0, min(e, end_ms) - max(s, start_ms)) for s, e in intervals)
        return overlap / (end_ms - start_ms) > self.min_overlap
