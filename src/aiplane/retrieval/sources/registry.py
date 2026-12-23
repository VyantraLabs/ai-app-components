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
    # Set from the moment a document is about to be indexed until its item is committed: the row
    # then only says "a document with this id may exist". Lists and lookups skip such rows.
    pending_at: float | None = None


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
    async def list_tenants(self) -> list[str]:
        """Tenants that ever registered a source, for work that has no caller (the orphan sweep)."""
        ...
    async def delete_source(self, tenant_id: str, source_id: str) -> None: ...
    async def put_item(self, tenant_id: str, source_id: str, state: ItemState, owner: str | None = None) -> bool:
        """Write only if the source exists and is not being removed, and, with `owner` (a sync run),
        only while that run owns it; returns whether written."""
        ...
    async def put_item_if_absent(self, tenant_id: str, source_id: str, state: ItemState) -> bool:
        """Insert only when no row (pending or committed) has this key; never overwrites. False when a row
        exists, or as for `put_item`."""
        ...
    async def commit_item(
        self, tenant_id: str, source_id: str, state: ItemState, owner: str | None, pending_at: float
    ) -> bool:
        """Turn the item's pending row, the one stamped `pending_at`, into the committed `state`.
        False when that row is gone or was claimed since, or as for `put_item`."""
        ...
    async def claim_pending(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float, now: float
    ) -> bool:
        """Restamp a pending row (`pending_at` to `now`) so that the run that wrote it can no longer
        commit it. False when the row changed since."""
        ...
    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None:
        """Committed items only, here and in `list_items` (`find_by_doc` also returns a pending row: the
        live access check must see that a source still governs the document)."""
        ...
    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]: ...
    async def list_pending(self, tenant_id: str, source_id: str | None = None) -> list[tuple[str, ItemState]]:
        """(source_id, state) of the pending rows, of one source or of the tenant."""
        ...
    async def delete_item(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float | None = None
    ) -> bool:
        """With `pending_at`: only a row still pending with that stamp. Returns whether a row was deleted."""
        ...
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

    async def list_tenants(self) -> list[str]:
        return sorted({t for t, _ in self._sources})

    async def delete_source(self, tenant_id: str, source_id: str) -> None:
        self._sources.pop((tenant_id, source_id), None)
        self._items.pop((tenant_id, source_id), None)

    async def put_item(self, tenant_id: str, source_id: str, state: ItemState, owner: str | None = None) -> bool:
        source = self._sources.get((tenant_id, source_id))
        if source is None or source.status == "removing":
            return False
        self._items.setdefault((tenant_id, source_id), {})[state.item_key] = state.model_copy(deep=True)
        return True

    async def put_item_if_absent(self, tenant_id: str, source_id: str, state: ItemState) -> bool:
        if state.item_key in self._items.get((tenant_id, source_id), {}):
            return False
        return await self.put_item(tenant_id, source_id, state)

    async def commit_item(
        self, tenant_id: str, source_id: str, state: ItemState, owner: str | None, pending_at: float
    ) -> bool:
        current = self._items.get((tenant_id, source_id), {}).get(state.item_key)
        if current is None or current.pending_at != pending_at:
            return False
        return await self.put_item(tenant_id, source_id, state, owner)

    async def claim_pending(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float, now: float
    ) -> bool:
        current = self._items.get((tenant_id, source_id), {}).get(item_key)
        if current is None or current.pending_at != pending_at:
            return False
        current.pending_at = now
        return True

    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None:
        s = self._items.get((tenant_id, source_id), {}).get(item_key)
        return s.model_copy(deep=True) if s and s.pending_at is None else None

    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]:
        return [
            s.model_copy(deep=True) for s in self._items.get((tenant_id, source_id), {}).values()
            if s.pending_at is None
        ]

    async def list_pending(self, tenant_id: str, source_id: str | None = None) -> list[tuple[str, ItemState]]:
        return [
            (sid, s.model_copy(deep=True)) for (t, sid), items in self._items.items()
            if t == tenant_id and source_id in (None, sid) for s in items.values() if s.pending_at is not None
        ]

    async def delete_item(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float | None = None
    ) -> bool:
        items = self._items.get((tenant_id, source_id), {})
        current = items.get(item_key)
        if current is None or (pending_at is not None and current.pending_at != pending_at):
            return False
        del items[item_key]
        return True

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
