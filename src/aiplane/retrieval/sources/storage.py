"""Adapter for object storage (S3, GCS, Azure Blob or a file share) behind a tiny port.

The uri looks like `s3://bucket/some/prefix`. Scheme and bucket are opaque configuration: the
ObjectStore decides what they mean. `allowed_locations` can pin the adapter to specific
`scheme://bucket` values so a registered source cannot name a bucket the host did not intend.
The store must itself be scoped to the calling tenant (the adapter cannot know how the host
lays out tenants). Access is always assigned by the host: object stores have no principals the
platform could map.
"""
from __future__ import annotations

import fnmatch
from dataclasses import dataclass
from typing import Protocol
from urllib.parse import urlsplit

from aiplane.core.models import DocumentBlob, Identity

from .models import (
    DEFAULT_MAX_ITEMS,
    AccessInfo,
    ChangeSet,
    SourceItem,
    SourceRef,
    doc_id_for,
)


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    size: int
    etag: str | None = None
    content_type: str | None = None


class ObjectStore(Protocol):
    async def list(self, prefix: str) -> list[ObjectInfo]: ...
    async def get(self, key: str) -> bytes: ...
    async def head(self, key: str) -> ObjectInfo: ...


class InMemoryObjectStore:
    def __init__(self, objects: dict[str, bytes] | None = None):
        self.objects: dict[str, bytes] = dict(objects or {})
        self.versions: dict[str, int] = {}

    def put(self, key: str, data: bytes) -> None:
        self.objects[key] = data
        self.versions[key] = self.versions.get(key, 0) + 1

    def _info(self, key: str) -> ObjectInfo:
        return ObjectInfo(key=key, size=len(self.objects[key]), etag=f"v{self.versions.get(key, 0)}-{len(self.objects[key])}")

    async def list(self, prefix: str) -> list[ObjectInfo]:
        return [self._info(k) for k in sorted(self.objects) if k.startswith(prefix)]

    async def get(self, key: str) -> bytes:
        return self.objects[key]

    async def head(self, key: str) -> ObjectInfo:
        return self._info(key)


def parse_storage_uri(uri: str) -> tuple[str, str]:
    """(`scheme://bucket`, prefix). Rejects path traversal."""
    parts = urlsplit(uri)
    if not parts.scheme or not parts.netloc:
        raise ValueError("storage uri must look like scheme://bucket/prefix")
    prefix = parts.path.lstrip("/")
    if ".." in prefix.split("/"):
        raise ValueError("storage uri must not contain '..'")
    return f"{parts.scheme}://{parts.netloc}", prefix


class ObjectStorageAdapter:
    def __init__(self, store: ObjectStore, allowed_locations: set[str] | None = None):
        self._store = store
        self._allowed = allowed_locations

    def _prefix(self, ref: SourceRef) -> str:
        location, prefix = parse_storage_uri(ref.uri)
        if self._allowed is not None and location not in self._allowed:
            raise ValueError("storage location is not allowed")
        return prefix

    async def resolve(self, ref: SourceRef, identity: Identity, user_token: str | None = None) -> list[SourceItem]:
        prefix = self._prefix(ref)
        recursive = bool(ref.options.get("recursive", True))
        globs = [g.lower() for g in ref.options.get("include_globs", [])]
        limit = int(ref.options.get("max_items", DEFAULT_MAX_ITEMS))
        items: list[SourceItem] = []
        for obj in await self._store.list(prefix):
            name = obj.key.rsplit("/", 1)[-1]
            if not name or obj.key.endswith("/"):
                continue
            if not recursive and "/" in obj.key[len(prefix):].lstrip("/"):
                continue
            if globs and not any(fnmatch.fnmatchcase(name.lower(), g) for g in globs):
                continue
            items.append(SourceItem(
                source_id="", item_key=obj.key, name=name, media_type=obj.content_type,
                size=obj.size, etag=obj.etag,
            ))
            if len(items) >= limit:
                break
        return items

    async def fetch(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> DocumentBlob:
        self._prefix(ref)
        data = await self._store.get(item.item_key)
        return DocumentBlob(
            tenant_id=identity.tenant_id,
            doc_id=doc_id_for(identity.tenant_id, item.source_id, item.item_key),
            filename=item.name,
            media_type=item.media_type or "application/octet-stream",
            data=data,
            metadata={"source_id": item.source_id, "item_key": item.item_key, "etag": item.etag},
        )

    async def access(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> AccessInfo:
        return AccessInfo(principals=list(ref.assigned_principals))

    async def changes(
        self, ref: SourceRef, cursor: str | None, identity: Identity, user_token: str | None = None
    ) -> ChangeSet:
        raise NotImplementedError("object storage has no change feed in this adapter")
