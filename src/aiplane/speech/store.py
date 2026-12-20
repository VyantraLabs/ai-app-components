"""Segment storage port and in-memory implementation.

Segment ids are derived from tenant, session, pass, start offset and audio track, so reprocessing the
same audio offsets after a worker restart overwrites instead of duplicating. The store also
keeps the resume offset and the names the secretary gave to voice groups.
"""
from __future__ import annotations

from typing import Protocol

from ..core.models import Segment, content_hash


def segment_id(
    tenant_id: str, session_id: str, pass_: str, start_ms: int, track: str | None = None
) -> str:
    key = () if track is None else (track,)
    return "seg_" + content_hash(tenant_id, session_id, pass_, start_ms, *key)[:24]


class SegmentStore(Protocol):
    async def upsert(self, segment: Segment) -> bool:
        """Insert or replace by segment_id. True when the stored row is new or changed."""
        ...

    async def list(self, tenant_id: str, session_id: str, pass_: str | None = None) -> list[Segment]: ...
    async def delete_pass(self, tenant_id: str, session_id: str, pass_: str) -> None: ...
    async def last_acked_offset_ms(self, tenant_id: str, session_id: str) -> int: ...
    async def ack_offset(self, tenant_id: str, session_id: str, offset_ms: int) -> None: ...
    async def set_group_name(self, tenant_id: str, session_id: str, group: str, speaker_id: str) -> None: ...
    async def group_names(self, tenant_id: str, session_id: str) -> dict[str, str]: ...


class InMemorySegmentStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str, str], Segment] = {}
        self._acked: dict[tuple[str, str], int] = {}
        self._names: dict[tuple[str, str], dict[str, str]] = {}

    async def upsert(self, segment: Segment) -> bool:
        key = (segment.tenant_id, segment.session_id, segment.segment_id)
        changed = self._rows.get(key) != segment
        self._rows[key] = segment
        return changed

    async def list(self, tenant_id: str, session_id: str, pass_: str | None = None) -> list[Segment]:
        rows = [
            s
            for (t, sess, _), s in self._rows.items()
            if t == tenant_id and sess == session_id and (pass_ is None or s.pass_ == pass_)
        ]
        return sorted(rows, key=lambda s: (s.start_ms, s.segment_id))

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
