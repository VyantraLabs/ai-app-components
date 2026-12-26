"""Bench corpus: chunks for many tenants with realistic access lists, loaded with COPY as the owner role.

Why COPY and not the ingestion path: ingestion parses, chunks and embeds through the gateway one document at a time; the bench needs
hundreds of thousands of rows in minutes. The rows match what `PostgresChunkStore` writes (same tables and columns). PostgreSQL refuses
COPY FROM into a table with row-level security (even for its owner), so each batch is COPYed into a temporary table and inserted with
INSERT ... SELECT inside a transaction that sets `aiplane.tenant_id`, which the table's policy checks. Embeddings are the stub gateway's own function, so they are deterministic and
the retrieval API embeds a query the same way. Ids are `<tenant>-d<number>`, so a result of another tenant is visible by its id.

    python bench/seed_corpus.py --pg-url postgresql://aiplane_owner:...@127.0.0.1:15432/aiplane_bench --per-tenant 2000 \
        --verify http://127.0.0.1:18081

Resumable and incremental: a tenant already holding N chunks gets only the missing documents (corpus-size steps reuse the rows).
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import types
from collections.abc import Iterator
from pathlib import Path

HERE = Path(__file__).resolve().parent
VOCAB: list[str] = json.loads((HERE / "vocab.json").read_text())
TENANTS, USERS, GROUPS = 20, 20, 4   # same user and group shape as the stub's bench tenants (deploy/stubhost)
CHUNKS_PER_DOC, SECTIONS_PER_DOC, WORDS_PER_CHUNK = 20, 4, 50
DOCS_PER_BATCH = 100                 # one transaction per batch, so a failed load leaves whole documents only
EMBED_MODEL = "text-embedding-3-small"
CHUNK_COLUMNS = ("tenant_id, doc_id, chunk_id, section_id, ord, text, page, heading_path, block_ids, collection_id,"
                 " acl_principals, content_hash, embed_model, embedding")


def _stub():
    """The stub's module, compiled from source: importing it would leave a .pyc in deploy/, which tests/deploy scans as text."""
    path = HERE.parent / "deploy" / "stubhost" / "stubhost.py"
    module = types.ModuleType("bench_stubhost")
    exec(compile(path.read_text(), str(path), "exec"), module.__dict__)  # noqa: S102
    return module


STUB = _stub()


def tenant_id(n: int) -> str:
    return f"t{n:02d}"


def doc_id(tenant: str, n: int) -> str:
    return f"{tenant}-d{n:05d}"


def doc_acl(tenant: str, n: int) -> list[str]:
    """60% tenant-wide (empty list), 25% one group, 10% two named users, 5% two groups."""
    rng = random.Random(f"acl/{tenant}/{n}")
    roll, group = rng.random(), rng.randrange(GROUPS)
    if roll < 0.60:
        return []
    if roll < 0.85:
        return [f"group:g{group}"]
    if roll < 0.95:
        return [f"user:u{u}" for u in sorted(rng.sample(range(1, USERS + 1), 2))]
    return [f"group:g{group}", f"group:g{(group + 1) % GROUPS}"]


def chunk_text(tenant: str, n: int, section: int, k: int) -> str:
    rng = random.Random(f"text/{tenant}/{n}/{section}/{k}")
    return " ".join(rng.choice(VOCAB) for _ in range(WORDS_PER_CHUNK))


def vector_literal(vec: list[float]) -> str:
    return "[" + ",".join("0" if v == 0.0 else format(v, ".8g") for v in vec) + "]"


def document_rows(tenant: str, n: int, dim: int) -> tuple[tuple, list[tuple], list[tuple]]:
    """(ai_documents row, ai_sections rows, ai_chunks rows) of one document."""
    doc, acl = doc_id(tenant, n), doc_acl(tenant, n)
    sections, chunks = [], []
    for s in range(SECTIONS_PER_DOC):
        section_id, heading = f"s{s}", [f"Section {s}"]
        texts = [chunk_text(tenant, n, s, k) for k in range(CHUNKS_PER_DOC // SECTIONS_PER_DOC)]
        sections.append((tenant, doc, section_id, s, heading[0], 1, s + 1, heading, "\n".join(texts)))
        for k, text in enumerate(texts):
            chunks.append((tenant, doc, f"{doc}:{section_id}:{k}", section_id, s * len(texts) + k, text, s + 1, heading, [f"b{k}"], None, acl,
                           f"{tenant}:{n}:{s}:{k}", EMBED_MODEL, vector_literal(STUB.embed(text, dim))))
    return (tenant, doc, f"Document {n}", None, acl), sections, chunks


def all_chunk_rows(tenants: int, docs_per_tenant: int, dim: int) -> Iterator[tuple]:
    for t in range(1, tenants + 1):
        for n in range(docs_per_tenant):
            yield from document_rows(tenant_id(t), n, dim)[2]


def load(pg_url: str, tenants: int, per_tenant: int, dim: int) -> int:
    import psycopg

    if per_tenant % CHUNKS_PER_DOC:
        raise SystemExit(f"--per-tenant must be a multiple of {CHUNKS_PER_DOC} (whole documents)")
    wanted, added = per_tenant // CHUNKS_PER_DOC, 0
    with psycopg.connect(pg_url, autocommit=True) as conn:
        # HNSW inserts slow down as the graph grows (minutes per tenant at 12k chunks on 8 GB): load without it, build it once at the end
        conn.execute("DROP INDEX IF EXISTS ai_chunks_vec_idx")
        for table in ("ai_documents", "ai_sections", "ai_chunks"):   # no generated column (tsv), no policy, emptied at every commit
            conn.execute(f"CREATE TEMP TABLE stage_{table} (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DELETE ROWS")
        for t in range(1, tenants + 1):
            tenant = tenant_id(t)
            with conn.transaction():
                conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
                have = conn.execute("SELECT count(*) FROM ai_documents WHERE tenant_id = %s", (tenant,)).fetchone()[0]
            for start in range(have, wanted, DOCS_PER_BATCH):
                with conn.transaction(), conn.cursor() as cur:
                    cur.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
                    docs, sections, chunks = [], [], []
                    for n in range(start, min(start + DOCS_PER_BATCH, wanted)):
                        d, s, c = document_rows(tenant, n, dim)
                        docs.append(d), sections.extend(s), chunks.extend(c)
                    for table, columns, rows in (
                        ("ai_documents", "tenant_id, doc_id, title, collection_id, acl_principals", docs),
                        ("ai_sections", "tenant_id, doc_id, section_id, ord, title, level, page_start, heading_path, body", sections),
                        ("ai_chunks", CHUNK_COLUMNS, chunks),
                    ):
                        with cur.copy(f"COPY stage_{table} ({columns}) FROM STDIN") as copy:
                            for row in rows:
                                copy.write_row(row)
                        cur.execute(f"INSERT INTO {table} ({columns}) SELECT {columns} FROM stage_{table}")
                    added += len(chunks)
            print(f"{tenant}: {wanted * CHUNKS_PER_DOC} chunks ({wanted - have} documents added)", flush=True)
        conn.execute("SET maintenance_work_mem = '400MB'")
        conn.execute("SET max_parallel_maintenance_workers = 0")   # a parallel build needs more /dev/shm than the pod's 64 MB
        conn.execute("CREATE INDEX ai_chunks_vec_idx ON ai_chunks USING hnsw (embedding vector_cosine_ops)")
        conn.execute("ANALYZE ai_chunks")
    return added


def verify(retrieval_url: str, tenants: int) -> None:
    """Search works per tenant through the real API: a chunk's own text finds it for a permitted user, never another tenant's rows,
    and never a chunk whose access list excludes the user."""
    import httpx

    def search(tenant: str, user: int, query: str) -> list[dict]:
        r = httpx.post(f"{retrieval_url}/v1/search", json={"query": query, "k": 10}, timeout=60,
                       headers={"authorization": f"Bearer bench-{tenant}-u{user}"})
        r.raise_for_status()
        return r.json()

    for t in range(1, tenants + 1):
        tenant = tenant_id(t)
        open_doc = next(n for n in range(200) if not doc_acl(tenant, n))
        hits = search(tenant, 1, chunk_text(tenant, open_doc, 0, 0))
        assert hits and hits[0]["citation"]["doc_id"] == doc_id(tenant, open_doc), f"{tenant}: its own chunk was not the top hit"
        assert all(h["citation"]["doc_id"].startswith(f"{tenant}-") for h in hits), f"{tenant}: a result of another tenant"
        group_doc = next(n for n in range(200) if (acl := doc_acl(tenant, n)) and all(a.startswith("group:") for a in acl))
        allowed = {int(a.removeprefix("group:g")) for a in doc_acl(tenant, group_doc)}
        member = next(u for u in range(1, USERS + 1) if u % GROUPS in allowed)
        outsider = next(u for u in range(1, USERS + 1) if u % GROUPS not in allowed)
        query = chunk_text(tenant, group_doc, 0, 0)
        assert any(h["citation"]["doc_id"] == doc_id(tenant, group_doc) for h in search(tenant, member, query)), f"{tenant}: a member cannot find it"
        assert all(h["citation"]["doc_id"] != doc_id(tenant, group_doc) for h in search(tenant, outsider, query)), f"{tenant}: an outsider found it"
        print(f"{tenant}: search ok (own chunk, tenant isolation, group access)", flush=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--pg-url", help="owner role URL (the value is never printed)")
    ap.add_argument("--tenants", type=int, default=TENANTS)
    ap.add_argument("--per-tenant", type=int, help="chunks per tenant after loading, a multiple of 20")
    ap.add_argument("--dim", type=int, default=1536, help="embedding dimension; must match the migrate Job's and the stub's")
    ap.add_argument("--verify", metavar="RETRIEVAL_URL", help="check search per tenant through the retrieval API (needs the stub's bench tenants)")
    args = ap.parse_args(argv)
    if args.pg_url and args.per_tenant:
        print(f"loaded {load(args.pg_url, args.tenants, args.per_tenant, args.dim)} new chunks")
    if args.verify:
        verify(args.verify, args.tenants)
    elif not (args.pg_url and args.per_tenant):
        ap.error("give --pg-url and --per-tenant, and/or --verify")
    return 0


if __name__ == "__main__":
    sys.exit(main())
