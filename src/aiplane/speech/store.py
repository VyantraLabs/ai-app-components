"""Segment storage port and in-memory implementation.

Segment ids are derived from tenant, session, pass, start offset and audio track, so reprocessing the
same audio offsets after a worker restart overwrites instead of duplicating. The store also
keeps the resume offset and the names the secretary gave to voice groups.
"""
from __future__ import annotations

from typing import Protocol

from ..core.models import Segment, content_hash
from .spans import ExcludedSpans


def segment_id(
    tenant_id: str, session_id: str, pass_: str, start_ms: int, track: str | None = None
) -> str:
    key = () if track is None else (track,)
    return "seg_" + content_hash(tenant_id, session_id, pass_, start_ms, *key)[:24]


class SegmentStore(Protocol):
    async def upsert(self, segment: Segment) -> bool:
        """Insert or replace by segment_id. An excluded row stays excluded.
        True when the row is new or changed and is primary."""
        ...

    async def list(self, tenant_id: str, session_id: str, pass_: str | None = None) -> list[Segment]: ...
    async def get(self, tenant_id: str, session_id: str, segment_id: str) -> Segment | None: ...
    async def delete_pass(self, tenant_id: str, session_id: str, pass_: str) -> None: ...
    async def last_acked_offset_ms(self, tenant_id: str, session_id: str) -> int: ...
    async def ack_offset(self, tenant_id: str, session_id: str, offset_ms: int) -> None: ...
    async def set_group_name(self, tenant_id: str, session_id: str, group: str, speaker_id: str) -> None: ...
    async def group_names(self, tenant_id: str, session_id: str) -> dict[str, str]: ...
    async def add_span(self, tenant_id: str, session_id: str, start_ms: int, end_ms: int | None) -> None: ...

    async def close_span(self, tenant_id: str, session_id: str, end_ms: int) -> int | None:
        """End the open span. Returns its start, or None when no span was open."""
        ...

    async def excluded_spans(self, tenant_id: str, session_id: str) -> list[tuple[int, int | None]]: ...

    async def exclude_overlapping(
        self, tenant_id: str, session_id: str, start_ms: int, end_ms: int
    ) -> list[Segment]:
        """Mark every segment of both passes that `ExcludedSpans` would exclude for this span.
        Returns all of them, also those already excluded, so a retry can publish them again."""
        ...


class InMemorySegmentStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], Segment] = {}
        self._acked: dict[tuple[str, str], int] = {}
        self._names: dict[tuple[str, str], dict[str, str]] = {}
        self._spans: dict[tuple[str, str], list[tuple[int, int | None]]] = {}

    async def upsert(self, segment: Segment) -> bool:
        key = (segment.tenant_id, segment.session_id, segment.segment_id)
        old = self._rows.get(key)
        if old is not None and old.source == "excluded":
            segment = segment.model_copy(update={"source": "excluded"})
        self._rows[key] = segment
        return old != segment and segment.source == "primary"

    async def list(self, tenant_id: str, session_id: str, pass_: str | None = None) -> list[Segment]:
        rows = [
            s
            for (t, sess, _), s in self._rows.items()
            if t == tenant_id and sess == session_id and (pass_ is None or s.pass_ == pass_)
        ]
        return sorted(rows, key=lambda s: (s.start_ms, s.segment_id))

    async def get(self, tenant_id: str, session_id: str, segment_id: str) -> Segment | None:
        return self._rows.get((tenant_id, session_id, segment_id))

    async def delete_pass(self, tenant_id: str, session_id: str, pass_: str) -> None:
        for key in [
            k for k, s in self._rows.items() if k[:2] == (tenant_id, session_id) and s.pass_ == pass_
        ]:
            del self._rows[key]

    async def last_acked_offset_ms(self, tenant_id: str, session_id: str) -> int:
        return self._acked.get((tenant_id, session_id), 0)

    async def ack_offset(self, tenant_id: str, session_id: str, offset_ms: int) -> None:
        key = (tenant_id, session_id)
        self._acked[key] = max(self._acked.get(key, 0), offset_ms)

    async def set_group_name(self, tenant_id: str, session_id: str, group: str, speaker_id: str) -> None:
        self._names.setdefault((tenant_id, session_id), {})[group] = speaker_id

    async def group_names(self, tenant_id: str, session_id: str) -> dict[str, str]:
        return dict(self._names.get((tenant_id, session_id), {}))

    async def add_span(self, tenant_id: str, session_id: str, start_ms: int, end_ms: int | None) -> None:
        self._spans.setdefault((tenant_id, session_id), []).append((start_ms, end_ms))

    async def close_span(self, tenant_id: str, session_id: str, end_ms: int) -> int | None:
        rows = self._spans.get((tenant_id, session_id), [])
        open_starts = [start for start, end in rows if end is None]
        rows[:] = [(start, end_ms if end is None else end) for start, end in rows]
        return min(open_starts, default=None)

    async def excluded_spans(self, tenant_id: str, session_id: str) -> list[tuple[int, int | None]]:
        return list(self._spans.get((tenant_id, session_id), []))

    async def exclude_overlapping(
        self, tenant_id: str, session_id: str, start_ms: int, end_ms: int
    ) -> list[Segment]:
        if end_ms <= start_ms:
            return []
        taken = []
        for s in await self.list(tenant_id, session_id):
            if s.start_ms < end_ms and (
                s.end_ms > start_ms or (s.end_ms <= s.start_ms and s.start_ms >= start_ms)
            ):
                row = s.model_copy(update={"source": "excluded"})
                self._rows[(tenant_id, session_id, s.segment_id)] = row
                taken.append(row)
        return taken


async def visible_segments(store: SegmentStore, tenant_id: str, session_id: str) -> list[Segment]:
    """Live primary rows that no saved span covers: what a client may be shown now."""
    spans = ExcludedSpans()
    spans.restore(await store.excluded_spans(tenant_id, session_id))
    return [
        s
        for s in await store.list(tenant_id, session_id, "live")
        if s.source == "primary" and spans.excluded(s.start_ms, s.end_ms) is None
    ]
