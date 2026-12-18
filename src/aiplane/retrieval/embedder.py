"""Embedding with caching and reuse.

Why: the query path may make exactly one model call, so query embeddings sit behind an
in-process LRU (single-flight for concurrent identical queries); ingestion skips chunks whose
content hash already has an embedding, so re-ingesting an unchanged pack costs nothing.
Cache keys include the tenant (BUILD-RULES rule 5) as well as the model and text.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict

from aiplane.core.llm import call_headers
from aiplane.core.models import Chunk
from aiplane.core.ports import LLMClient


class CachedEmbedder:
    def __init__(self, llm: LLMClient, model: str, *, cache_size: int = 2048, batch_size: int = 64):
        self._llm = llm
        self.model = model
        self._cache_size = cache_size
        self._batch = batch_size
        self._cache: OrderedDict[tuple[str, str, str], list[float]] = OrderedDict()
        self._inflight: dict[tuple[str, str, str], asyncio.Future[list[float]]] = {}

    async def embed_query(self, text: str, tenant_id: str) -> list[float]:
        key = (tenant_id, self.model, text)
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        if key in self._inflight:
            return await asyncio.shield(self._inflight[key])
        future: asyncio.Future[list[float]] = asyncio.get_running_loop().create_future()
        self._inflight[key] = future
        try:
            vectors = await self._llm.embed(
                [text], self.model, headers=call_headers(tenant_id, "embedding")
            )
            vector = vectors[0]
            self._cache[key] = vector
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)
            future.set_result(vector)
            return vector
        except BaseException as exc:
            future.set_exception(exc)
            future.exception()  # mark retrieved so un-awaited waiters do not warn
            raise
        finally:
            self._inflight.pop(key, None)

    async def embed_chunks(
        self, chunks: list[Chunk], tenant_id: str, known: dict[str, list[float]]
    ) -> list[Chunk]:
        """Return copies of `chunks` with embeddings: reused from `known` by content hash, the
        rest embedded in batches (identical texts are embedded once)."""
        todo: dict[str, str] = {}
        for c in chunks:
            if c.content_hash not in known and c.content_hash not in todo:
                todo[c.content_hash] = c.text
        vectors: dict[str, list[float]] = dict(known)
        hashes = list(todo)
        for i in range(0, len(hashes), self._batch):
            part = hashes[i : i + self._batch]
            result = await self._llm.embed(
                [todo[h] for h in part], self.model, headers=call_headers(tenant_id, "embedding")
            )
            if len(result) != len(part):
                raise ValueError("embedding backend returned a different number of vectors")
            vectors.update(zip(part, result))
        return [
            c.model_copy(update={"embedding": vectors[c.content_hash], "embed_model": self.model})
            for c in chunks
        ]
