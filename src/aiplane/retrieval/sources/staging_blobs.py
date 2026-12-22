"""Staged document bytes in object storage instead of PostgreSQL (T62).

`BlobStagingStore` wraps any `SyncStagingStore`: bytes go to a `StagingBlobStore` under a
tenant-prefixed key and the row keeps only that key, so up to 50 MB per item stays out of the WAL
and backups. The object is deleted when the row stops needing it: the row is written without
`data_key` (committed, rejected, held), the run is replaced (`begin`), ended (`clear`) or dropped.
The key includes the run's owner, so a run that lost the source can only delete its own object.
Not covered here: objects of a crashed run that nothing revisits; the bucket's lifecycle rule
expires them (docs/SOURCES.md).
"""
from __future__ import annotations

import hashlib
from typing import Any
from urllib.parse import quote

from .models import PlannedItem
from .staging import (
    StagedDoc,
    StagingBlobStore,
    StagingRow,
    StagingSummary,
    SyncStagingStore,
)

PREFIX = "staging/"


class StagingKeyRefused(ValueError):
    """A key outside the staging prefix or outside its source's. Retrying cannot change that."""


def _segment(value: str) -> str:
    return quote(value, safe="").replace(".", "%2E")  # so "." and ".." stay names, not path steps


def source_prefix(tenant_id: str, source_id: str) -> str:
    return f"{PREFIX}{_segment(tenant_id)}/{_segment(source_id)}/"


def owner_prefix(tenant_id: str, source_id: str, owner: str) -> str:
    return f"{source_prefix(tenant_id, source_id)}{_segment(owner)}/"


def staging_key(tenant_id: str, source_id: str, owner: str, item_key: str) -> str:
    return f"{owner_prefix(tenant_id, source_id, owner)}{hashlib.sha256(item_key.encode()).hexdigest()}"


class InMemoryStagingBlobs:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes) -> None:
        self.objects[key] = data

    async def get(self, key: str) -> bytes:
        return self.objects[key]

    async def delete(self, key: str) -> None:
        self.objects.pop(key, None)

    async def delete_prefix(self, prefix: str) -> None:
        for key in [k for k in self.objects if k.startswith(prefix)]:
            del self.objects[key]


class BlobStagingStore:
    def __init__(self, inner: SyncStagingStore, blobs: StagingBlobStore):
        self._inner, self._blobs = inner, blobs

    def __getattr__(self, name: str) -> Any:
        # the PostgreSQL staging store is also the source store: the services pass one object for both
        return getattr(self._inner, name)

    async def begin(
        self, tenant_id: str, source_id: str, owner: str, cursor: str | None, rows: list[StagingRow], now: float
    ) -> list[StagedDoc] | None:
        out = await self._inner.begin(tenant_id, source_id, owner, cursor, rows, now)
        if out is not None:
            # shortcut: stale runs of the tenant's other sources swept by begin keep their objects
            # until the bucket lifecycle expires them; listing them here would need a prefix scan.
            await self._blobs.delete_prefix(source_prefix(tenant_id, source_id))
        return out

    async def page(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedItem]:
        return await self._inner.page(tenant_id, source_id, owner, after, limit)

    async def get(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> StagingRow | None:
        row = await self._inner.get(tenant_id, source_id, owner, item_key)
        # only the parse step reads bytes; later steps get the row without a 50 MB download
        if row is not None and row.data_key and row.status == "staged":
            if not row.data_key.startswith(source_prefix(tenant_id, source_id)):
                raise StagingKeyRefused("staged object key is outside the source's prefix")
            row.data = await self._blobs.get(row.data_key)
        return row

    async def put(self, tenant_id: str, source_id: str, owner: str, row: StagingRow) -> bool:
        if row.data is not None and not row.data_key:
            key = staging_key(tenant_id, source_id, owner, row.item_key)
            await self._blobs.put(key, row.data)
            if await self._inner.put(tenant_id, source_id, owner, row.model_copy(update={"data": None, "data_key": key})):
                return True
            await self._blobs.delete(key)  # not the owner: nothing refers to the object
            return False
        old = None if row.data_key else await self._inner.get(tenant_id, source_id, owner, row.item_key)
        stored = row.model_copy(update={"data": None}) if row.data_key else row  # keep the key, never re-store bytes
        if not await self._inner.put(tenant_id, source_id, owner, stored):
            return False
        if old is not None and old.data_key and old.data_key.startswith(source_prefix(tenant_id, source_id)):
            await self._blobs.delete(old.data_key)
        return True

    async def set_tree(self, tenant_id: str, source_id: str, owner: str, item_key: str, *args: Any, **kwargs: Any) -> bool:
        return await self._inner.set_tree(tenant_id, source_id, owner, item_key, *args, **kwargs)

    async def summary(self, tenant_id: str, source_id: str, owner: str) -> StagingSummary | None:
        return await self._inner.summary(tenant_id, source_id, owner)

    async def owns(self, tenant_id: str, source_id: str, owner: str) -> bool:
        return await self._inner.owns(tenant_id, source_id, owner)

    async def clear(self, tenant_id: str, source_id: str, owner: str) -> None:
        await self._inner.clear(tenant_id, source_id, owner)
        await self._blobs.delete_prefix(owner_prefix(tenant_id, source_id, owner))  # a takeover's objects are not ours

    async def doc_ids(self, tenant_id: str, source_id: str) -> list[str]:
        return await self._inner.doc_ids(tenant_id, source_id)

    async def drop(self, tenant_id: str, source_id: str) -> None:
        await self._inner.drop(tenant_id, source_id)
        await self._blobs.delete_prefix(source_prefix(tenant_id, source_id))
