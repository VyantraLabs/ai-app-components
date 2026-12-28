# Retrieval component (`aiplane.retrieval`)

Structure-aware ingestion plus a search path whose only model call is one cached query embedding:
one SQL round trip (keyword + vector, filtered, fused by reciprocal rank), an optional reranker, then
section text attached to each hit.

## Run

```bash
uv pip install -p .venv/bin/python -e '.[retrieval,dev]'
.venv/bin/pytest tests/retrieval -q
```

```python
store = InMemoryChunkStore()            # or PostgresChunkStore(conninfo); await store.create_schema(dim)
svc = RetrievalService(store, CachedEmbedder(llm, "embed-model"), principal_resolver)
await svc.ingest(blob)                  # or: tree, outline = await svc.parse_and_outline(blob); await svc.index_tree(tree, ...)
passages = await svc.search(SearchRequest(tenant_id=..., user_id=..., query=..., k=8))
app = create_app(svc, token_verifier)   # POST /v1/search, GET /v1/documents/{id}/outline (health routes come from the service layer; a reranker fallback adds the response header `X-Aiplane-Degraded: true`)
```

Detecting a structure that already exists in a document is application logic: it sits in a domain pack behind genflow's `StructureExtractor` port (the meetings pack's detector is `aiplane_packs/meetings/agenda.py`). `outline(tree)` returns the section outline.

## Parse limits

Every document is parsed in a child process (`isolated.parse_isolated`). `ParseLimits` sets the wall-clock limit (180 s), the memory limit (3 GiB) and how many children one process runs at a time (1); the services read them from `AIPLANE_PARSE_TIMEOUT_S`, `AIPLANE_PARSE_MEMORY_MIB` and `AIPLANE_PARSE_SLOTS`. A breach kills the child and rejects the file with `parse_limit_exceeded`. A parsing pod needs `memory x slots + 1 GiB`. In review, text PDFs over about 60 pages exceeded it at 2 CPUs and 2 threads, and about 13 pages did at 1 CPU and 4 threads; it depends on page content, and multi-page scans were not measured at these settings. The child cannot read the worker's `/proc` entries (`PR_SET_DUMPABLE`, Linux), but it can read any file mounted in the pod.

## Schema (`schema.sql`, `PostgresChunkStore.create_schema(embedding_dim)`)

`ai_documents`, `ai_sections` (outline and section text), `ai_chunks` (`text`, generated `tsvector`
with GIN index, `vector(dim)` with HNSW cosine index, `acl_principals text[]` with GIN index). Every
table has `tenant_id` and a row-level-security policy on
`current_setting('aiplane.tenant_id', true)`, FORCEd for the owner. The store sets that value with
`set_config(..., true)` inside every transaction. Superusers and BYPASSRLS roles skip RLS, so run the
service as an ordinary role. Text search config is `simple` (language-agnostic, no stemming).

## The access rule

A chunk is visible only when `tenant_id` matches AND (`acl_principals` is empty, meaning tenant-wide,
OR it intersects the caller's principals). `doc_ids` / `collection_ids` scopes narrow further. The
predicate sits in the WHERE of both CTEs (and in the in-memory candidate selection), so it runs before
ranking and `LIMIT`; a restricted best match can never crowd out an allowed result. Tenant and user
for the HTTP API come from the verified token only. `get_outline` and `get_section_text` take optional
`principals` and the service always passes them.

## Reranker contract

`HttpReranker` POSTs `{"query": str, "documents": [str]}` and expects `{"scores": [float]}`, one per
document, higher is better. A failing reranker falls back to fused order (logged).

## Not verified / not done

- `DoclingParser` handles PDF and XLSX. PDF sections are flat (Docling gives every heading level 1). OCR needs `onnxruntime`. Models download on first use (Hugging Face, and modelscope.cn for OCR); the `aiplane-worker-parse` image has them baked in (`DOCLING_ARTIFACTS_PATH`, see `deploy/README.md`), other installs must prefetch them for offline or read-only deployments. Office files (DOCX, PPTX and XLSX, in every parser for them) over 1,000,000 XML elements or 50 MB unzipped are rejected, as are workbooks over 200,000 cells. `DoclingParser` also refuses a zip that is not a single office document. Scanned and real-world PDFs are unverified.
- Embedding model change: content hashes do not include the model, so call `ingest(..., force=True)`
  (or re-ingest after deleting) to re-embed.
- Postgres integration test (`test_postgres_store_end_to_end`) needs pgvector and starts a throwaway
  cluster as the `postgres` user when run as root; set `AIPLANE_TEST_PG_URL` (superuser) to use an
  existing server instead, otherwise it skips. It passed in the build environment (PostgreSQL 16 +
  pgvector 0.6.0 installed from apt). Query plans, HNSW recall and latency at scale were not measured.
- `PostgresChunkStore` lives in `pgstore.py` (not `store.py`) to keep psycopg optional.
