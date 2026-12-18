"""Adapter for a single item returned by a connector fetch operation.

The uri is `connector://{connection_id}/{operation}?{args}`; the query string becomes the
operation arguments. The operation must return bytes in `content`. The harness refuses
`action` operations without a confirmation (none is ever passed here), so only read
operations can run. Access is assigned by the host, since a connector operation carries no
access list.
"""
from __future__ import annotations

import hashlib
from urllib.parse import parse_qsl, urlsplit

from aiplane.connectors.contracts import ConnectorError, ConnectorHarness
from aiplane.core.models import DocumentBlob, Identity

from .models import AccessInfo, ChangeSet, SourceItem, SourceRef, doc_id_for


def parse_connector_uri(uri: str) -> tuple[str, str, dict[str, str]]:
    parts = urlsplit(uri)
    operation = parts.path.strip("/")
    if parts.scheme != "connector" or not parts.netloc or not operation or "/" in operation:
        raise ValueError("uri must look like connector://{connection_id}/{operation}?{args}")
    return parts.netloc, operation, dict(parse_qsl(parts.query, keep_blank_values=True))


class ConnectorItemAdapter:
    def __init__(self, harness: ConnectorHarness):
        self._harness = harness

    async def _call(self, ref: SourceRef, identity: Identity, user_token: str | None):
        connection_id, operation, args = parse_connector_uri(ref.uri)
        result = await self._harness.invoke(identity, connection_id, operation, args, user_token=user_token)
        if result.content is None:
            raise ConnectorError(f"operation {operation!r} returned no file content")
        return result

    async def resolve(self, ref: SourceRef, identity: Identity, user_token: str | None = None) -> list[SourceItem]:
        result = await self._call(ref, identity, user_token)
        f = result.files[0] if result.files else None
        return [SourceItem(
            source_id="", item_key=ref.uri, name=(f.name if f else parse_connector_uri(ref.uri)[1]),
            media_type=result.content_type, size=len(result.content or b""),
            etag=(f.etag if f and f.etag else hashlib.sha256(result.content or b"").hexdigest()),
            web_url=f.web_url if f else None, file=f,
        )]

    async def fetch(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> DocumentBlob:
        result = await self._call(ref, identity, user_token)
        return DocumentBlob(
            tenant_id=identity.tenant_id,
            doc_id=doc_id_for(identity.tenant_id, item.source_id, item.item_key),
            filename=item.name,
            media_type=result.content_type or item.media_type or "application/octet-stream",
            data=result.content or b"",
            metadata={"source_id": item.source_id, "item_key": item.item_key, "web_url": item.web_url},
        )

    async def access(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> AccessInfo:
        return AccessInfo(principals=list(ref.assigned_principals))

    async def changes(
        self, ref: SourceRef, cursor: str | None, identity: Identity, user_token: str | None = None
    ) -> ChangeSet:
        raise NotImplementedError("connector items have no change feed")
