"""Persistence port for sources and per-item sync state.

Every key includes the tenant. Item state is what makes sync incremental: the last etag, the
document id and the access list that was indexed, so changes in any of them are detected.
"""
from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, Field

from .models import RegisteredSource, SourceItem


class ItemState(BaseModel):
    item_key: str
    doc_id: str
    etag: str | None = None
    principals: list[str] = Field(default_factory=list)  # the ACL that was indexed
    item: SourceItem


class SourceStore(Protocol):
    async def put_source(self, source: RegisteredSource) -> None:
        """Insert or update. Freezing is permanent: a frozen source stays frozen and keeps its
        `frozen_at`, `cursor` and `last_sync_at`, whatever the given object says. "removing" is
        permanent too and wins over "frozen"."""
        ...
    async def update_source(self, source: RegisteredSource, owner: str | None = None) -> bool:
        """Like `put_source`, but never inserts. False when the source does not exist, or when
        `owner` (a sync run) no longer owns it."""
        ...
    async def mark_removing(self, tenant_id: str, source_id: str) -> None: ...
    async def get_source(self, tenant_id: str, source_id: str) -> RegisteredSource | None: ...
    async def list_sources(self, tenant_id: str) -> list[RegisteredSource]: ...
    async def delete_source(self, tenant_id: str, source_id: str) -> None: ...
    async def put_item(self, tenant_id: str, source_id: str, state: ItemState, owner: str | None = None) -> bool:
        """Write only if the source exists and is not being removed, and, with `owner` (a sync run),
        only while that run owns it; returns whether written."""
        ...
    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None: ...
    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]: ...
    async def delete_item(self, tenant_id: str, source_id: str, item_key: str) -> None: ...
    async def find_by_doc(
        self, tenant_id: str, doc_id: str
    ) -> tuple[RegisteredSource, ItemState] | None: ...


class InMemorySourceStore:
    def __init__(self) -> None:
        self._sources: dict[tuple[str, str], RegisteredSource] = {}
        self._items: dict[tuple[str, str], dict[str, ItemState]] = {}

    async def put_source(self, source: RegisteredSource) -> None:
        key = (source.tenant_id, source.source_id)
        new = source.model_copy(deep=True)
        old = self._sources.get(key)
        if old is not None and old.frozen_at is not None:
            new.frozen_at, new.cursor, new.last_sync_at = old.frozen_at, old.cursor, old.last_sync_at
        if new.frozen_at is not None:
            new.status = "frozen"
        if old is not None and old.status == "removing":
            new.status = "removing"
        self._sources[key] = new

    async def update_source(self, source: RegisteredSource, owner: str | None = None) -> bool:
        # shortcut: this store does not know run owners; the service checks the staging store's owner first
        if (source.tenant_id, source.source_id) not in self._sources:
            return False
        await self.put_source(source)
        return True

    async def mark_removing(self, tenant_id: str, source_id: str) -> None:
        source = self._sources.get((tenant_id, source_id))
        if source is not None:
            source.status = "removing"

    async def get_source(self, tenant_id: str, source_id: str) -> RegisteredSource | None:
        s = self._sources.get((tenant_id, source_id))
        return s.model_copy(deep=True) if s else None

    async def list_sources(self, tenant_id: str) -> list[RegisteredSource]:
        return [s.model_copy(deep=True) for (t, _), s in self._sources.items() if t == tenant_id]

    async def delete_source(self, tenant_id: str, source_id: str) -> None:
        self._sources.pop((tenant_id, source_id), None)
        self._items.pop((tenant_id, source_id), None)

    async def put_item(self, tenant_id: str, source_id: str, state: ItemState, owner: str | None = None) -> bool:
        source = self._sources.get((tenant_id, source_id))
        if source is None or source.status == "removing":
            return False
        self._items.setdefault((tenant_id, source_id), {})[state.item_key] = state.model_copy(deep=True)
        return True

    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None:
        s = self._items.get((tenant_id, source_id), {}).get(item_key)
        return s.model_copy(deep=True) if s else None

    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]:
        return [s.model_copy(deep=True) for s in self._items.get((tenant_id, source_id), {}).values()]

    async def delete_item(self, tenant_id: str, source_id: str, item_key: str) -> None:
        self._items.get((tenant_id, source_id), {}).pop(item_key, None)

    async def find_by_doc(
        self, tenant_id: str, doc_id: str
    ) -> tuple[RegisteredSource, ItemState] | None:
        for (t, sid), items in self._items.items():
            if t != tenant_id:
                continue
            for state in items.values():
                if state.doc_id == doc_id and (t, sid) in self._sources:
                    return self._sources[(t, sid)].model_copy(deep=True), state.model_copy(deep=True)
        return None
