"""Adapter for files the host application already holds (an upload).

The uri is the host's document id. The host assigned the access list when the file was stored,
so `access` returns it as final platform principals.
"""
from __future__ import annotations

import hashlib

from aiplane.core.models import DocumentBlob, Identity
from aiplane.core.ports import DocumentSource

from .models import AccessInfo, ChangeSet, SourceItem, SourceRef, doc_id_for


class UploadSourceAdapter:
    def __init__(self, documents: DocumentSource):
        self._docs = documents

    async def resolve(self, ref: SourceRef, identity: Identity, user_token: str | None = None) -> list[SourceItem]:
        blob = await self._docs.fetch(identity.tenant_id, ref.uri)
        return [SourceItem(
            source_id="",  # filled in by the SourceService
            item_key=ref.uri,
            name=blob.filename,
            media_type=blob.media_type,
            size=len(blob.data),
            etag=hashlib.sha256(blob.data).hexdigest(),
        )]

    async def fetch(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> DocumentBlob:
        blob = await self._docs.fetch(identity.tenant_id, item.item_key)
        return blob.model_copy(update={
            "tenant_id": identity.tenant_id,
            "doc_id": doc_id_for(identity.tenant_id, item.source_id, item.item_key),
            "metadata": {**blob.metadata, "source_id": item.source_id, "item_key": item.item_key},
        })

    async def access(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> AccessInfo:
        blob = await self._docs.fetch(identity.tenant_id, item.item_key)
        return AccessInfo(principals=list(blob.acl_principals))

    async def changes(
        self, ref: SourceRef, cursor: str | None, identity: Identity, user_token: str | None = None
    ) -> ChangeSet:
        raise NotImplementedError("uploads have no change feed")
