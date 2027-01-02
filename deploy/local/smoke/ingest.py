"""Runs INSIDE the cluster (retrieval-api image, as a Job): fetch documents from the stub host's document source and
index them through RetrievalService.index_tree (chunk, embed through the gateway, upsert), as the ingest worker does.
The parse sandbox needs Landlock, which this kernel lacks, so markdown is parsed in-process here, not in the child.
Env: STUB_URL, PG_URL (role aiplane_worker, the only role that may INSERT chunks). No secret is printed."""
import asyncio
import os

from psycopg_pool import AsyncConnectionPool

from aiplane.core.adapters.http import HttpDocumentSource, HttpPrincipalResolver
from aiplane.core.llm import GatewayLLMClient
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.parsing import parser_for
from aiplane.retrieval.pgstore import PostgresChunkStore
from aiplane.retrieval.service import RetrievalService

DOCS = [("acme", "notes"), ("acme", "salaries"), ("acme", "report"), ("acme", "roadmap"), ("globex", "notes")]


async def main() -> None:
    stub = os.environ["STUB_URL"]
    source, llm = HttpDocumentSource(stub), GatewayLLMClient(stub)
    pool = AsyncConnectionPool(os.environ["PG_URL"], min_size=1, max_size=2, open=False)
    await pool.open(wait=True, timeout=30)
    service = RetrievalService(PostgresChunkStore(connection_factory=pool.connection),
                               CachedEmbedder(llm, os.environ.get("EMBED_MODEL", "text-embedding-3-small")), HttpPrincipalResolver(stub))
    for tenant, doc in DOCS:
        blob = await source.fetch(tenant, doc)
        tree = parser_for(blob.media_type).parse(blob)
        stats = await service.index_tree(tree, collection_id=blob.collection_id, acl_principals=blob.acl_principals)
        print(f"INGESTED {tenant}/{doc} acl={blob.acl_principals} chunks={stats.n_chunks} embedded={stats.n_embedded}")
    await pool.close()
    await llm.aclose()
    await source.aclose()


asyncio.run(main())
