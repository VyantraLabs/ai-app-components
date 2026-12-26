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
    SessionAudience      GET  {base}/sessions/{tenant_id}/{session_id}/audience
                         -> 200 {"tenant_id", "session_id", "audience": [user_id, ...]};
                         404 means the session is unknown (no audience).

Any other non-2xx status raises httpx.HTTPStatusError.
"""
from __future__ import annotations

from typing import Any
from urllib.parse import quote, urljoin

import httpx

from .. import telemetry
from ..models import Artifact, DocumentBlob, Identity, JobEvent


class _HttpBase:
    def __init__(
        self,
        base_url: str,
        auth_header: tuple[str, str] | None = None,
        timeout_s: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        if httpx.URL(base_url).userinfo:  # a credential in the URL would surface in httpx error text
            raise ValueError("base_url must not carry credentials; use auth_header")
        self._base = base_url.rstrip("/")
        headers = {auth_header[0]: auth_header[1]} if auth_header else {}
        self._client = httpx.AsyncClient(
            timeout=timeout_s, headers=headers, transport=transport, event_hooks={"request": [telemetry.inject_request]}
        )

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
        identity = Identity.model_validate(r.json())
        if not identity.tenant_id or not identity.user_id:  # a rejected token must be a 401/403, not an empty identity
            raise ValueError("verify returned no tenant or user")
        return identity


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


class HttpSessionContext(_HttpBase):
    """Session audience over REST. Fails closed: every doubt is an empty audience or an error, never a member.

    No caching: membership is read from the host on every check, so a removed member is out at once.
    """

    async def current(self, tenant_id: str, session_id: str) -> None:
        return None  # the wire has no live state; chat answers "session_context" questions as ungrounded

    async def audience(self, tenant_id: str, session_id: str) -> list[str]:
        if not tenant_id or not session_id or {tenant_id, session_id} & {".", ".."}:  # dot segments get collapsed by the URL layer
            return []
        # shortcut: unbounded response body, cap it when a host is not trusted
        r = await self._client.get(f"{self._base}/sessions/{_q(tenant_id)}/{_q(session_id)}/audience")
        if r.status_code == 404:
            return []
        r.raise_for_status()
        if r.status_code != 200:
            raise ValueError("session audience: unexpected status")
        body = r.json()
        members = body.get("audience") if isinstance(body, dict) else None
        if not (
            isinstance(members, list)
            and all(isinstance(m, str) and m for m in members)
            and body.get("tenant_id") == tenant_id  # members of another tenant's session are never ours
            and body.get("session_id") == session_id
        ):
            raise ValueError("session audience: malformed or foreign response")
        return members
