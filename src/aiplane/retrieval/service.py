"""RetrievalService: the `Retriever` port plus ingestion.

Search path: resolve principals (TTL cache), embed the query (cached), ONE store round trip
(hybrid, access-filtered), optional rerank, then expand each hit with its section text. The only
model call is the query embedding. A failing reranker degrades to fused order instead of
failing the request.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel

from aiplane.core import telemetry
from aiplane.core.access import common_principals
from aiplane.core.models import DocumentBlob, DocumentTree, Passage, SearchRequest
from aiplane.core.ports import PrincipalResolver, Reranker

from .chunking import chunk_tree
from .embedder import CachedEmbedder
from .isolated import DEFAULT_LIMITS, ParseLimits, parse_isolated
from .outline import outline
from .parsing import Parser, parser_for
from .store import ChunkStore

log = logging.getLogger(__name__)


class IndexStats(BaseModel):
    n_chunks: int
    n_embedded: int
    n_reused: int


class IngestResult(BaseModel):
    tree: DocumentTree
    outline: list[dict]
    n_chunks: int
    n_embedded: int
    n_reused: int


class Passages(list):
    """The search result. A plain list for every caller; `degraded` is True when the reranker failed and
    the order is the fused one. Consumers read it with getattr, so no component imports another."""

    degraded = False

    def __init__(self, items=(), degraded: bool = False):
        super().__init__(items)
        self.degraded = degraded


class RetrievalService:
    """A custom `Parser` passed to ingestion must be picklable and importable in the parse child."""

    def __init__(
        self,
        store: ChunkStore,
        embedder: CachedEmbedder,
        principal_resolver: PrincipalResolver,
        reranker: Reranker | None = None,
        candidate_limit: int = 50,
        principal_ttl_s: float = 60,
        clock: Callable[[], float] = time.monotonic,
        max_chars: int = 1200,
        overlap_blocks: int = 0,
        parse_limits: ParseLimits = DEFAULT_LIMITS,
        min_rerank_score: float = 0.0,
    ):
        self._store = store
        self._embedder = embedder
        self._resolver = principal_resolver
        self._reranker = reranker
        self._min_rerank_score = min_rerank_score
        self._candidates = candidate_limit
        self._ttl = principal_ttl_s
        self._clock = clock
        self._max_chars = max_chars
        self._overlap = overlap_blocks
        self._parse_limits = parse_limits
        self._principals: dict[tuple[str, str], tuple[float, set[str]]] = {}

    # ------------------------------------------------------------ principals

    async def _principals_for(self, tenant_id: str, user_id: str) -> set[str]:
        key = (tenant_id, user_id)
        hit = self._principals.get(key)
        if hit and hit[0] > self._clock():
            return hit[1]
        principals = set(await self._resolver.principals(tenant_id, user_id))
        self._principals[key] = (self._clock() + self._ttl, principals)
        return principals

    async def _search_principals(self, request: SearchRequest) -> set[str]:
        if request.audience is None:
            return await self._principals_for(request.tenant_id, request.user_id)
        return common_principals(
            await asyncio.gather(*(self._principals_for(request.tenant_id, u) for u in request.audience))
        )

    async def invalidate_principals(self, tenant_id: str, user_id: str) -> None:
        self._principals.pop((tenant_id, user_id), None)

    # ------------------------------------------------------------ search

    async def search(self, request: SearchRequest) -> list[Passage]:
        # metrics only: this runs inside chat turns, whose own event is the audit record
        start, outcome, found = time.perf_counter(), "ok", []
        try:
            found = await self._search(request)
            return found
        except PermissionError:
            outcome = "denied"
            raise
        except Exception:
            outcome = "error"
            raise
        finally:
            telemetry.histogram("aiplane.retrieval.search.duration", "s").record(
                time.perf_counter() - start, {"outcome": outcome})
            if outcome == "ok":
                telemetry.histogram("aiplane.retrieval.results").record(len(found))
                if not found:
                    telemetry.counter("aiplane.retrieval.empty").add(1)

    async def _search(self, request: SearchRequest) -> list[Passage]:
        if not request.query.strip():
            return Passages()
        principals, vector = await asyncio.gather(
            self._search_principals(request),
            self._embedder.embed_query(request.query, request.tenant_id),
        )
        hits = await self._store.hybrid_search(
            request.tenant_id, principals, request.query, vector, request.scope,
            max(self._candidates, request.k),
        )
        hits = await self._rank(request.query, hits, request.k)
        sections: dict[tuple[str, str], Any] = {}
        for p in hits:
            if p.citation.section_id:
                key = (p.citation.doc_id, p.citation.section_id)
                sections.setdefault(
                    key,
                    asyncio.ensure_future(
                        self._store.get_section_text(request.tenant_id, key[0], key[1], principals)
                    ),
                )
        texts = {k: await t for k, t in sections.items()}
        return Passages(
            (p.model_copy(update={"parent_text": texts.get((p.citation.doc_id, p.citation.section_id or ""))})
             for p in hits),
            degraded=getattr(hits, "degraded", False),
        )

    async def _rank(self, query: str, hits: list[Passage], k: int) -> list[Passage]:
        if self._reranker is None:
            return hits[:k]
        try:
            ranked = await self._reranker.rerank(query, hits, k)
        except Exception:
            # fail open: fused scores are rank-based, so the threshold applies to reranker scores only
            log.warning("reranker failed, using fused order", exc_info=True)
            telemetry.counter("aiplane.retrieval.rerank_fallback").add(1)
            return Passages(hits[:k], degraded=True)
        return ranked if ranked and ranked[0].score >= self._min_rerank_score else []

    async def get_outline(self, tenant_id: str, user_id: str, doc_id: str) -> list[dict] | None:
        principals = await self._principals_for(tenant_id, user_id)
        return await self._store.get_outline(tenant_id, doc_id, principals)

    # ------------------------------------------------------------ ingestion

    async def parse_and_outline(
        self, blob: DocumentBlob, parser: Parser | None = None
    ) -> tuple[DocumentTree, list[dict]]:
        """First half of ingestion: cheap and model-free, so the workflow can publish the
        outline before embedding finishes. The parser runs in a child process (see isolated.py)."""
        parser = parser or parser_for(blob.media_type or blob.filename)
        tree = await parse_isolated(parser, blob, self._parse_limits)
        return tree, outline(tree)

    async def index_tree(
        self,
        tree: DocumentTree,
        *,
        collection_id: str | None = None,
        acl_principals: list[str] | None = None,
        force: bool = False,
    ) -> IndexStats:
        """Second half: chunk, reuse embeddings by content hash, embed the rest, upsert.
        `force=True` re-embeds everything (use after changing the embedding model: the content
        hash does not include the model)."""
        chunks = chunk_tree(
            tree, collection_id=collection_id, acl_principals=acl_principals,
            max_chars=self._max_chars, overlap_blocks=self._overlap,
        )
        known = {} if force else await self._store.existing_hashes(tree.tenant_id, tree.doc_id)
        reused = sum(1 for c in chunks if c.content_hash in known)
        embedded = await self._embedder.embed_chunks(chunks, tree.tenant_id, known)
        await self._store.upsert_document(
            tree, embedded, collection_id=collection_id, acl_principals=acl_principals
        )
        return IndexStats(n_chunks=len(chunks), n_embedded=len(chunks) - reused, n_reused=reused)

    async def ingest(
        self, blob: DocumentBlob, parser: Parser | None = None, force: bool = False
    ) -> IngestResult:
        tree, ol = await self.parse_and_outline(blob, parser)
        stats = await self.index_tree(
            tree, collection_id=blob.collection_id, acl_principals=blob.acl_principals, force=force
        )
        return IngestResult(tree=tree, outline=ol, **stats.model_dump())

    async def delete_document(self, tenant_id: str, doc_id: str) -> None:
        await self._store.delete_document(tenant_id, doc_id)

    async def set_document_acl(self, tenant_id: str, doc_id: str, acl_principals: list[str]) -> None:
        await self._store.set_document_acl(tenant_id, doc_id, acl_principals)
