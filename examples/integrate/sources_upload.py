"""Ingest a host-held upload through a source: the host document's access list is mirrored into the index."""
import asyncio

from aiplane.core.adapters.memory import (
    InMemoryDocumentSource,
    InMemoryPrincipalResolver,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, SearchRequest
from aiplane.retrieval import CachedEmbedder, InMemoryChunkStore, RetrievalService
from aiplane.retrieval.sources import (
    InMemorySourceStore,
    IntakePolicy,
    NamespacedIdentityMap,
    SourceRef,
    SourceService,
    UploadSourceAdapter,
)


async def main():
    host_documents = InMemoryDocumentSource()  # the DocumentSource port
    host_documents.add(DocumentBlob(tenant_id="acme", doc_id="upload-1", filename="plan.md", media_type="text/markdown",
                                    data=b"# Plan\n\nThe office move is planned for March.\n", acl_principals=["group:finance"]))
    resolver = InMemoryPrincipalResolver({("acme", "alice"): {"group:finance"}, ("acme", "bob"): {"user:bob"}})
    retrieval = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "embed-demo"), resolver)
    sources = SourceService(retrieval, {"upload": UploadSourceAdapter(host_documents)}, InMemorySourceStore(),
                            NamespacedIdentityMap(), IntakePolicy())

    alice = Identity(tenant_id="acme", user_id="alice")
    source = await sources.register(SourceRef(kind="upload", uri="upload-1"), alice)
    report = await sources.ingest(source.source_id, alice)
    print([(i.item_key, i.status) for i in report.items])
    for user in ("alice", "bob"):
        hits = await retrieval.search(SearchRequest(tenant_id="acme", user_id=user, query="office move"))
        print(user, len(hits))


asyncio.run(main())
