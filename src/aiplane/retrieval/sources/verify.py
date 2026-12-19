"""Query-time access verification for `verify_at_query` sources.

Mirrored access lists are only as fresh as the last sync. For sources that opt in, passages
are re-checked against the source system when a query returns them: the item's live grants
are read with the caller's identity and token, mapped, and compared with the caller's
principals. Results are cached per (tenant, user, document) for a short TTL. Any error drops
the passage (fail closed). Filtering happens after retrieval, so a page of results can come
back shorter than `k`; the retriever over-fetches to compensate.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from aiplane.core.models import Identity, Passage, SearchRequest
from aiplane.core.ports import PrincipalResolver, Retriever

from .adapter import SourceAdapter
from .identity_map import IdentityMap, resolve_access
from .registry import SourceStore

log = logging.getLogger(__name__)

# live principals of the item, or None when it is readable by everyone in the tenant
_Live = frozenset[str] | None


class LiveAccessVerifier:
    def __init__(
        self,
        store: SourceStore,
        adapters: dict[str, SourceAdapter],
        identity_map: IdentityMap,
        *,
        ttl_s: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._store = store
        self._adapters = adapters
        self._map = identity_map
        self._ttl = ttl_s
        self._clock = clock
        self._cache: dict[tuple[str, str, str], tuple[float, _Live]] = {}

    async def _live_principals(self, identity: Identity, user_token: str | None, doc_id: str) -> _Live | str:
        """Live principals, or the string 'skip' for documents not governed by verification."""
        key = (identity.tenant_id, identity.user_id, doc_id)
        hit = self._cache.get(key)
        if hit and hit[0] > self._clock():
            return hit[1] if hit[1] is not None else None
        found = await self._store.find_by_doc(identity.tenant_id, doc_id)
        if found is None or found[0].ref.access_mode != "verify_at_query":
            return "skip"
        source, state = found
        info = await self._adapters[source.ref.kind].access(state.item, source.ref, identity, user_token)
        info = await resolve_access(
            self._map, source.tenant_id, info,
            allow_anyone_links=bool(source.ref.options.get("allow_anyone_links")),
        )
        live: _Live = None if info.public_in_tenant else frozenset(info.principals)
        self._cache[key] = (self._clock() + self._ttl, live)
        return live

    async def _allowed(
        self, identity: Identity, user_token: str | None, principals: set[str], doc_id: str
    ) -> bool:
        try:
            live = await self._live_principals(identity, user_token, doc_id)
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            log.warning("live access check failed for a document: %s", type(e).__name__)
            return False
        if live == "skip":
            return True
        return live is None or bool(live & principals)

    async def _unverified(self, tenant_id: str, doc_id: str) -> bool:
        try:
            found = await self._store.find_by_doc(tenant_id, doc_id)
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            log.warning("source lookup failed for a document: %s", type(e).__name__)
            return False
        return found is None or found[0].ref.access_mode != "verify_at_query"

    async def without_verified(self, passages: list[Passage], tenant_id: str) -> list[Passage]:
        """Passages of documents that need no live check. A check is one user's, so it
        cannot vouch for an audience."""
        docs = list(dict.fromkeys(p.citation.doc_id for p in passages))
        ok = dict(zip(docs, await asyncio.gather(*(self._unverified(tenant_id, d) for d in docs))))
        return [p for p in passages if ok[p.citation.doc_id]]

    async def filter(
        self, passages: list[Passage], identity: Identity, user_token: str | None, *, principals: set[str]
    ) -> list[Passage]:
        docs = list(dict.fromkeys(p.citation.doc_id for p in passages))
        verdicts = await asyncio.gather(
            *(self._allowed(identity, user_token, principals, d) for d in docs)
        )
        ok = dict(zip(docs, verdicts))
        return [p for p in passages if ok[p.citation.doc_id]]


class VerifyingRetriever:
    """A `Retriever` that wraps another one and drops passages the user can no longer open."""

    def __init__(
        self,
        inner: Retriever,
        verifier: LiveAccessVerifier,
        principal_resolver: PrincipalResolver,
        user_token_lookup: Callable[[str, str], Awaitable[str | None]],
        *,
        overfetch: int = 2,
    ):
        self._inner = inner
        self._verifier = verifier
        self._resolver = principal_resolver
        self._token = user_token_lookup
        self._overfetch = max(1, overfetch)

    async def search(self, request: SearchRequest) -> list[Passage]:
        wide = request.model_copy(update={"k": request.k * self._overfetch})
        passages = await self._inner.search(wide)
        if request.audience is not None:
            return (await self._verifier.without_verified(passages, request.tenant_id))[: request.k]
        identity = Identity(tenant_id=request.tenant_id, user_id=request.user_id)
        principals = set(await self._resolver.principals(request.tenant_id, request.user_id))
        token = await self._token(request.tenant_id, request.user_id)
        kept = await self._verifier.filter(passages, identity, token, principals=principals)
        return kept[: request.k]
