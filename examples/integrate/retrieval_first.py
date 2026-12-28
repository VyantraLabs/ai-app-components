"""First integration: ingest, search with access rules, the degraded flag, tenant isolation and __nobody__."""
import asyncio

import httpx

from aiplane.core.access import NOBODY
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, SearchRequest
from aiplane.retrieval import CachedEmbedder, InMemoryChunkStore, RetrievalService
from aiplane.retrieval.api import create_app


class BrokenReranker:  # stands in for a reranker outage
    async def rerank(self, query, passages, top_k):
        raise RuntimeError("down")


def blob(tenant, doc_id, text, acl):
    return DocumentBlob(tenant_id=tenant, doc_id=doc_id, filename=f"{doc_id}.md", media_type="text/markdown",
                        data=text.encode(), acl_principals=acl)


async def main():
    # the host's answer to "what may this user read" (PrincipalResolver port)
    resolver = InMemoryPrincipalResolver({("acme", "alice"): {"user:alice", "group:finance"},
                                          ("acme", "bob"): {"user:bob"},
                                          ("globex", "gil"): {"user:gil"}})
    service = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "embed-demo"), resolver)

    # 1. ingest (parses in a child process, chunks, embeds, indexes). Empty access list = whole tenant.
    await service.ingest(blob("acme", "handbook", "# Handbook\n\nThe office opens at nine.\n", []))
    await service.ingest(blob("acme", "salaries", "# Salaries\n\nOffice salary bands are confidential.\n", ["group:finance"]))
    await service.ingest(blob("acme", "sealed", "# Sealed\n\nThe office vault code is archived.\n", [NOBODY]))
    await service.ingest(blob("globex", "other", "# Other\n\nThe office of another tenant.\n", []))

    async def seen(tenant, user):
        hits = await service.search(SearchRequest(tenant_id=tenant, user_id=user, query="office", k=10))
        return sorted({p.citation.doc_id for p in hits})

    # 2. access rules run inside the store query
    print("alice", await seen("acme", "alice"))    # handbook + salaries (group:finance)
    print("bob  ", await seen("acme", "bob"))      # handbook only
    print("gil  ", await seen("globex", "gil"))    # his own tenant only
    print("sealed doc reaches anyone:", "sealed" in await seen("acme", "alice") + await seen("acme", "bob"))

    # 3. the degraded flag: a failing reranker falls back to fused order and says so
    degraded = RetrievalService(service._store, CachedEmbedder(FakeLLM(), "embed-demo"), resolver, reranker=BrokenReranker())
    hits = await degraded.search(SearchRequest(tenant_id="acme", user_id="bob", query="office"))
    print("degraded (library):", hits.degraded)
    verifier = InMemoryTokenVerifier({"bob-token": Identity(tenant_id="acme", user_id="bob")})
    app = create_app(degraded, verifier)  # POST /v1/search; tenant and user come from the verified token only
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r = await client.post("/v1/search", json={"query": "office", "k": 3}, headers={"authorization": "Bearer bob-token"})
        print("degraded (HTTP):", r.status_code, r.headers.get("x-aiplane-degraded"), [p["citation"]["doc_id"] for p in r.json()])


asyncio.run(main())
