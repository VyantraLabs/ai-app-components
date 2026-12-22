"""Chunk storage and hybrid search: the `ChunkStore` port and the in-memory implementation.

ACCESS RULE (applies to every implementation, enforced inside the search before ranking):
a chunk is visible only when `tenant_id` matches AND (`acl_principals` is empty, meaning
tenant-wide, OR it intersects the caller's principals). Scope filters (`doc_ids`,
`collection_ids`) narrow the visible set further. `SearchScope.session_id` is not used by the
store; session-scoped narrowing is the caller's job.
"""
from __future__ import annotations

import math
import re
from typing import Protocol

from aiplane.core.models import Chunk, Citation, DocumentTree, Passage, SearchScope

from .outline import outline

RRF_K = 60


class ChunkStore(Protocol):
    async def upsert_document(
        self,
        tree: DocumentTree,
        chunks: list[Chunk],
        *,
        collection_id: str | None = None,
        acl_principals: list[str] | None = None,
    ) -> None:
        """Replace everything stored for tenant+doc. The optional ACL and collection are the
        document's own; they default to those of the first chunk."""

    async def delete_document(self, tenant_id: str, doc_id: str) -> None: ...

    async def set_document_acl(self, tenant_id: str, doc_id: str, acl_principals: list[str]) -> None:
        """Replace the ACL of a stored document and its chunks, without touching its content."""

    async def hybrid_search(
        self,
        tenant_id: str,
        principals: set[str],
        query_text: str,
        query_embedding: list[float],
        scope: SearchScope,
        limit: int,
    ) -> list[Passage]: ...

    async def get_section_text(
        self, tenant_id: str, doc_id: str, section_id: str, principals: set[str] | None = None
    ) -> str | None:
        """Section text, or None when missing or (if `principals` is given) not visible."""

    async def get_outline(
        self, tenant_id: str, doc_id: str, principals: set[str] | None = None
    ) -> list[dict] | None: ...

    async def existing_hashes(self, tenant_id: str, doc_id: str) -> dict[str, list[float]]:
        """content_hash -> embedding for the chunks currently stored for the document."""


def acl_allows(acl: list[str], principals: set[str]) -> bool:
    return not acl or bool(set(acl) & principals)


def chunk_visible(chunk: Chunk, tenant_id: str, principals: set[str], scope: SearchScope) -> bool:
    if chunk.tenant_id != tenant_id or not acl_allows(chunk.acl_principals, principals):
        return False
    if scope.doc_ids is not None and chunk.doc_id not in scope.doc_ids:
        return False
    return scope.collection_ids is None or chunk.collection_id in scope.collection_ids


def citation_for(chunk: Chunk) -> Citation:
    return Citation(
        doc_id=chunk.doc_id,
        page=chunk.page,
        block_id=chunk.block_ids[0] if chunk.block_ids else None,
        section_id=chunk.section_id,
        heading_path=list(chunk.heading_path),
    )


_WORD = re.compile(r"\w+", re.UNICODE)


def tokenize(text: str) -> list[str]:
    return [w.lower() for w in _WORD.findall(text)]


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


def bm25_scores(query: list[str], docs: list[list[str]], k1: float = 1.5, b: float = 0.75) -> list[float]:
    n = len(docs)
    avg = (sum(len(d) for d in docs) / n) if n else 0.0
    df = {t: sum(1 for d in docs if t in d) for t in set(query)}
    scores = []
    for d in docs:
        score = 0.0
        for t in set(query):
            tf = d.count(t)
            if not tf:
                continue
            idf = math.log(1 + (n - df[t] + 0.5) / (df[t] + 0.5))
            score += idf * tf * (k1 + 1) / (tf + k1 * (1 - b + b * len(d) / (avg or 1)))
        scores.append(score)
    return scores


def rrf(rankings: list[list[str]], k: int = RRF_K) -> dict[str, float]:
    fused: dict[str, float] = {}
    for ranking in rankings:
        for rank, key in enumerate(ranking, start=1):
            fused[key] = fused.get(key, 0.0) + 1.0 / (k + rank)
    return fused


class InMemoryChunkStore:
    """Complete reference implementation (cosine + BM25 + RRF). Used by tests and local runs."""

    def __init__(self) -> None:
        self._chunks: dict[tuple[str, str], list[Chunk]] = {}
        self._trees: dict[tuple[str, str], DocumentTree] = {}
        self._doc_acl: dict[tuple[str, str], list[str]] = {}

    async def upsert_document(
        self,
        tree: DocumentTree,
        chunks: list[Chunk],
        *,
        collection_id: str | None = None,
        acl_principals: list[str] | None = None,
    ) -> None:
        key = (tree.tenant_id, tree.doc_id)
        for c in chunks:
            if c.tenant_id != tree.tenant_id or c.doc_id != tree.doc_id:
                raise ValueError("chunk does not belong to the document being upserted")
        self._chunks[key] = [c.model_copy(deep=True) for c in chunks]
        self._trees[key] = tree.model_copy(deep=True)
        if acl_principals is None:
            acl_principals = chunks[0].acl_principals if chunks else []
        self._doc_acl[key] = list(acl_principals)

    async def delete_document(self, tenant_id: str, doc_id: str) -> None:
        for table in (self._chunks, self._trees, self._doc_acl):
            table.pop((tenant_id, doc_id), None)

    async def set_document_acl(self, tenant_id: str, doc_id: str, acl_principals: list[str]) -> None:
        key = (tenant_id, doc_id)
        if key in self._doc_acl:
            self._doc_acl[key] = list(acl_principals)
            self._chunks[key] = [c.model_copy(update={"acl_principals": list(acl_principals)}) for c in self._chunks[key]]

    async def hybrid_search(
        self,
        tenant_id: str,
        principals: set[str],
        query_text: str,
        query_embedding: list[float],
        scope: SearchScope,
        limit: int,
    ) -> list[Passage]:
        visible = [
            c
            for (tenant, _), chunks in self._chunks.items()
            if tenant == tenant_id
            for c in chunks
            if chunk_visible(c, tenant_id, principals, scope)
        ]
        if not visible:
            return []
        q = tokenize(query_text)
        kw = bm25_scores(q, [tokenize(c.text) for c in visible]) if q else [0.0] * len(visible)
        kw_rank = [c.chunk_id for _, c in sorted(
            ((s, c) for s, c in zip(kw, visible) if s > 0), key=lambda p: (-p[0], p[1].chunk_id))]
        vec = [(cosine(query_embedding, c.embedding), c) for c in visible if c.embedding]
        vec_rank = [c.chunk_id for _, c in sorted(vec, key=lambda p: (-p[0], p[1].chunk_id))]
        fused = rrf([kw_rank[:limit * 2], vec_rank[:limit * 2]])
        by_chunk = {c.chunk_id: c for c in visible}
        ranked = sorted(fused.items(), key=lambda p: (-p[1], p[0]))[:limit]
        return [
            Passage(chunk_id=cid, text=by_chunk[cid].text, score=score, citation=citation_for(by_chunk[cid]))
            for cid, score in ranked
        ]

    def _doc_visible(self, tenant_id: str, doc_id: str, principals: set[str] | None) -> bool:
        key = (tenant_id, doc_id)
        if key not in self._trees:
            return False
        return principals is None or acl_allows(self._doc_acl.get(key, []), principals)

    async def get_section_text(
        self, tenant_id: str, doc_id: str, section_id: str, principals: set[str] | None = None
    ) -> str | None:
        if not self._doc_visible(tenant_id, doc_id, principals):
            return None
        for s in self._trees[(tenant_id, doc_id)].sections:
            if s.section_id == section_id:
                return s.text
        return None

    async def get_outline(
        self, tenant_id: str, doc_id: str, principals: set[str] | None = None
    ) -> list[dict] | None:
        if not self._doc_visible(tenant_id, doc_id, principals):
            return None
        return outline(self._trees[(tenant_id, doc_id)])

    async def existing_hashes(self, tenant_id: str, doc_id: str) -> dict[str, list[float]]:
        return {
            c.content_hash: list(c.embedding)
            for c in self._chunks.get((tenant_id, doc_id), [])
            if c.embedding
        }
