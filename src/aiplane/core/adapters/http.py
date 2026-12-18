"""HTTP host adapters: reach the host application over REST, no shared database.

Contracts (all JSON; ids are URL-quoted; `auth_header` is an optional static
`(name, value)` pair sent on every request):

    TokenVerifier        POST {base}/verify            body {"token": str}
                         -> 200 Identity JSON; 401/403 means invalid token.
    PrincipalResolver    GET  {base}/principals/{tenant_id}/{user_id}
                         -> {"principals": [str, ...]}
    DocumentSource       GET  {base}/documents/{tenant_id}/{doc_id}
                         -> {"filename", "media_type", "collection_id", "acl_principals",
                             "metadata", "download_url"}; bytes then come from
                             GET download_url (absolute, or relative to base).
                         404 means the document does not exist.
    ResultSink           POST {base}/artifacts         body Artifact JSON
    NotificationSink     POST {base}/notifications     body JobEvent JSON

Any other non-2xx status raises httpx.HTTPStatusError.
"""
from __future__ import annotations

from typing import Any
from urllib.parse import quote, urljoin

import httpx

from ..models import Artifact, DocumentBlob, Identity, JobEvent


class _HttpBase:
    def __init__(
        self,
        base_url: str,
        auth_header: tuple[str, str] | None = None,
        timeout_s: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self._base = base_url.rstrip("/")
        headers = {auth_header[0]: auth_header[1]} if auth_header else {}
        self._client = httpx.AsyncClient(timeout=timeout_s, headers=headers, transport=transport)

    async def aclose(self) -> None:
        await self._client.aclose()


def _q(part: str) -> str:
    return quote(part, safe="")


class HttpTokenVerifier(_HttpBase):
    async def verify(self, token: str) -> Identity:
        r = await self._client.post(f"{self._base}/verify", json={"token": token})
        if r.status_code in (401, 403):
            raise PermissionError("token rejected by host")
        r.raise_for_status()
        return Identity.model_validate(r.json())


class HttpPrincipalResolver(_HttpBase):
    async def principals(self, tenant_id: str, user_id: str) -> set[str]:
        r = await self._client.get(f"{self._base}/principals/{_q(tenant_id)}/{_q(user_id)}")
        r.raise_for_status()
        return set(r.json().get("principals", []))


class HttpDocumentSource(_HttpBase):
    async def fetch(self, tenant_id: str, doc_id: str) -> DocumentBlob:
        r = await self._client.get(f"{self._base}/documents/{_q(tenant_id)}/{_q(doc_id)}")
        if r.status_code == 404:
            raise KeyError(f"document {doc_id!r} not found for tenant {tenant_id!r}")
        r.raise_for_status()
        meta: dict[str, Any] = r.json()
        data = await self._client.get(urljoin(self._base + "/", meta["download_url"]))
        data.raise_for_status()
        return DocumentBlob(
            tenant_id=tenant_id,
            doc_id=doc_id,
            filename=meta["filename"],
            media_type=meta["media_type"],
            data=data.content,
            collection_id=meta.get("collection_id"),
            acl_principals=meta.get("acl_principals") or [],
            metadata=meta.get("metadata") or {},
        )


class HttpResultSink(_HttpBase):
    async def store(self, artifact: Artifact) -> None:
        r = await self._client.post(f"{self._base}/artifacts", json=artifact.model_dump(mode="json"))
        r.raise_for_status()


class HttpNotificationSink(_HttpBase):
    async def notify(self, event: JobEvent) -> None:
        r = await self._client.post(f"{self._base}/notifications", json=event.model_dump(mode="json"))
        r.raise_for_status()
