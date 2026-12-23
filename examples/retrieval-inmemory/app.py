"""Index two documents with different access lists and search as two users: the filter runs inside the query."""
import asyncio

from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, SearchRequest
from aiplane.retrieval import (
    CachedEmbedder,
    InMemoryChunkStore,
    MarkdownParser,
    RetrievalService,
)

TENANT = "acme"
DOCS = {  # doc id -> (text, access list; empty means tenant-wide)
    "handbook": ("# Handbook\n\nThe office opens at nine and closes at five.\n", []),
    "salaries": ("# Salaries\n\nThe salary bands for the office staff are confidential.\n", ["group:finance"]),
}


async def build_service() -> RetrievalService:
    llm = FakeLLM()
    resolver = InMemoryPrincipalResolver({(TENANT, "alice"): {"user:alice", "group:finance"}, (TENANT, "bob"): {"user:bob"}})
    service = RetrievalService(InMemoryChunkStore(), CachedEmbedder(llm, "embed-demo"), resolver)
    for doc_id, (text, acl) in DOCS.items():
        blob = DocumentBlob(tenant_id=TENANT, doc_id=doc_id, filename=f"{doc_id}.md", media_type="text/markdown", data=text.encode())
        tree = MarkdownParser().parse(blob)  # in process; services parse in a sandboxed child (ingest)
        await service.index_tree(tree, acl_principals=acl)
    return service


async def docs_seen_by(service: RetrievalService, user_id: str) -> set[str]:
    hits = await service.search(SearchRequest(tenant_id=TENANT, user_id=user_id, query="office", k=5))
    return {p.citation.doc_id for p in hits}


if __name__ == "__main__":
    async def main():
        service = await build_service()
        for user in ("alice", "bob"):
            print(user, sorted(await docs_seen_by(service, user)))

    asyncio.run(main())
