"""Rerankers (the `Reranker` port).

HttpReranker contract: POST `url` with JSON `{"query": str, "documents": [str, ...]}` and expect
`{"scores": [float, ...]}` with one score per document, in order, higher is better. A
text-embeddings-inference style `/rerank` endpoint takes `{query, texts}` and returns
`[{index, score}]`, so it needs a thin shim that maps to this contract.
"""
from __future__ import annotations

import httpx

from aiplane.core.models import Passage


class NoopReranker:
    async def rerank(self, query: str, passages: list[Passage], top_k: int) -> list[Passage]:
        return passages[:top_k]


class HttpReranker:
    def __init__(
        self,
        url: str,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_s: float = 3.0,
        headers: dict[str, str] | None = None,
    ):
        self._url = url
        self._client = httpx.AsyncClient(timeout=timeout_s, transport=transport, headers=headers or {})

    async def aclose(self) -> None:
        await self._client.aclose()

    async def rerank(self, query: str, passages: list[Passage], top_k: int) -> list[Passage]:
        if not passages:
            return []
        response = await self._client.post(
            self._url, json={"query": query, "documents": [p.text for p in passages]}
        )
        response.raise_for_status()
        scores = response.json()["scores"]
        if len(scores) != len(passages):
            raise ValueError(f"reranker returned {len(scores)} scores for {len(passages)} documents")
        order = sorted(range(len(passages)), key=lambda i: (-float(scores[i]), i))
        return [passages[i].model_copy(update={"score": float(scores[i])}) for i in order[:top_k]]
