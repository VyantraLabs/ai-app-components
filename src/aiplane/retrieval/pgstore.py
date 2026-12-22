"""PostgreSQL + pgvector `ChunkStore`.

Search is one SQL statement: a keyword CTE (`websearch_to_tsquery` + `ts_rank_cd`) and a vector
CTE (`<=>` cosine distance) that carry the SAME WHERE clause (tenant, access principals, scope),
fused by reciprocal rank in SQL. The access predicate is inside both CTEs, so filtering happens
before ranking and the candidate lists contain only rows the caller may see.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from aiplane.core.models import Chunk, Citation, DocumentTree, Passage, SearchScope

from .store import RRF_K

TS_CONFIG = "simple"

_ACCESS = "tenant_id = %(tenant_id)s AND (cardinality(acl_principals) = 0 OR acl_principals && %(principals)s::text[])"


def build_hybrid_sql(scope: SearchScope) -> str:
    """The single hybrid statement. Scope clauses are added only when the scope sets them."""
    where = _ACCESS
    if scope.doc_ids is not None:
        where += " AND doc_id = ANY(%(doc_ids)s::text[])"
    if scope.collection_ids is not None:
        where += " AND collection_id = ANY(%(collection_ids)s::text[])"
    return f"""
WITH q AS (SELECT websearch_to_tsquery('{TS_CONFIG}', %(query)s) AS tsq),
kw AS (
    SELECT c.chunk_id,
           row_number() OVER (ORDER BY ts_rank_cd(c.tsv, q.tsq) DESC, c.chunk_id) AS r
    FROM ai_chunks c, q
    WHERE {where} AND c.tsv @@ q.tsq
    ORDER BY ts_rank_cd(c.tsv, q.tsq) DESC, c.chunk_id
    LIMIT %(candidates)s
),
vec AS (
    SELECT chunk_id,
           row_number() OVER (ORDER BY embedding <=> %(qvec)s::vector, chunk_id) AS r
    FROM ai_chunks
    WHERE {where} AND embedding IS NOT NULL
    ORDER BY embedding <=> %(qvec)s::vector, chunk_id
    LIMIT %(candidates)s
),
fused AS (
    SELECT chunk_id, sum(1.0 / (%(rrf_k)s + r)) AS score
    FROM (SELECT chunk_id, r FROM kw UNION ALL SELECT chunk_id, r FROM vec) ranked
    GROUP BY chunk_id
)
SELECT c.chunk_id, c.doc_id, c.section_id, c.text, c.page, c.heading_path, c.block_ids,
       f.score::float8 AS score
FROM fused f
JOIN ai_chunks c ON c.tenant_id = %(tenant_id)s AND c.chunk_id = f.chunk_id
ORDER BY f.score DESC, c.chunk_id
LIMIT %(limit)s
"""


def build_params(
    tenant_id: str,
    principals: set[str],
    query_text: str,
    query_embedding: list[float],
    scope: SearchScope,
    limit: int,
    candidates: int | None = None,
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "tenant_id": tenant_id,
        "principals": sorted(principals),
        "query": query_text,
        "qvec": vector_literal(query_embedding),
        "candidates": candidates or max(limit * 4, 50),
        "rrf_k": RRF_K,
        "limit": limit,
    }
    if scope.doc_ids is not None:
        params["doc_ids"] = list(scope.doc_ids)
    if scope.collection_ids is not None:
        params["collection_ids"] = list(scope.collection_ids)
    return params


def vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(repr(float(x)) for x in vec) + "]"


def parse_vector(text: str) -> list[float]:
    return [float(x) for x in text.strip("[]").split(",") if x]


class PostgresChunkStore:
    """`connection_factory` returns an async context manager yielding a psycopg
    AsyncConnection (for example `pool.connection`). Without it, one connection is opened per
    operation from `conninfo`."""

    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        if conninfo is None and connection_factory is None:
            raise ValueError("give conninfo or connection_factory")
        self._conninfo = conninfo
        self._factory = connection_factory

    def _connection(self) -> Any:
        if self._factory is not None:
            return self._factory()
        import psycopg

        return _open(psycopg, self._conninfo)

    @asynccontextmanager
    async def _tx(self, tenant_id: str) -> AsyncIterator[Any]:
        """A transaction with the tenant set for row-level security."""
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            yield conn

    async def create_schema(self, embedding_dim: int) -> None:
        """Create tables and indexes. Run once as a role allowed to create extensions."""
        sql = resources.files("aiplane.retrieval").joinpath("schema.sql").read_text("utf-8")
        sql = sql.replace("__DIM__", str(int(embedding_dim)))
        async with self._connection() as conn:
            await conn.execute(sql)  # type: ignore[arg-type]
            await conn.commit()

    async def upsert_document(
        self,
        tree: DocumentTree,
        chunks: list[Chunk],
        *,
        collection_id: str | None = None,
        acl_principals: list[str] | None = None,
    ) -> None:
        if acl_principals is None:
            acl_principals = chunks[0].acl_principals if chunks else []
        if collection_id is None and chunks:
            collection_id = chunks[0].collection_id
        async with self._tx(tree.tenant_id) as conn:
            t, d = tree.tenant_id, tree.doc_id
            for table in ("ai_chunks", "ai_sections", "ai_documents"):
                await conn.execute(f"DELETE FROM {table} WHERE tenant_id = %s AND doc_id = %s", (t, d))
            await conn.execute(
                "INSERT INTO ai_documents (tenant_id, doc_id, title, collection_id, acl_principals)"
                " VALUES (%s, %s, %s, %s, %s)",
                (t, d, tree.title, collection_id, acl_principals),
            )
            async with conn.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO ai_sections (tenant_id, doc_id, section_id, ord, title, level,"
                    " page_start, heading_path, body) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    [
                        (t, d, s.section_id, i, s.title, s.level, s.page_start, s.heading_path, s.text)
                        for i, s in enumerate(tree.sections)
                    ],
                )
                await cur.executemany(
                    "INSERT INTO ai_chunks (tenant_id, doc_id, chunk_id, section_id, ord, text, page,"
                    " heading_path, block_ids, collection_id, acl_principals, content_hash,"
                    " embed_model, embedding) VALUES"
                    " (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)",
                    [
                        (
                            t, d, c.chunk_id, c.section_id, i, c.text, c.page, c.heading_path,
                            c.block_ids, c.collection_id, c.acl_principals, c.content_hash,
                            c.embed_model,
                            vector_literal(c.embedding) if c.embedding else None,
                        )
                        for i, c in enumerate(chunks)
                    ],
                )

    async def delete_document(self, tenant_id: str, doc_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            for table in ("ai_chunks", "ai_sections", "ai_documents"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND doc_id = %s", (tenant_id, doc_id)
                )

    async def set_document_acl(self, tenant_id: str, doc_id: str, acl_principals: list[str]) -> None:
        async with self._tx(tenant_id) as conn:
            for table in ("ai_chunks", "ai_documents"):
                await conn.execute(
                    f"UPDATE {table} SET acl_principals = %s WHERE tenant_id = %s AND doc_id = %s",
                    (acl_principals, tenant_id, doc_id),
                )

    async def hybrid_search(
        self,
        tenant_id: str,
        principals: set[str],
        query_text: str,
        query_embedding: list[float],
        scope: SearchScope,
        limit: int,
    ) -> list[Passage]:
        sql = build_hybrid_sql(scope)
        params = build_params(tenant_id, principals, query_text, query_embedding, scope, limit)
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(sql, params)  # type: ignore[arg-type]
            rows = await cur.fetchall()
        return [
            Passage(
                chunk_id=r[0],
                text=r[3],
                score=float(r[7]),
                citation=Citation(
                    doc_id=r[1], page=r[4], section_id=r[2],
                    block_id=(r[6][0] if r[6] else None), heading_path=list(r[5] or []),
                ),
            )
            for r in rows
        ]

    async def _doc_allowed(self, conn: Any, tenant_id: str, doc_id: str, principals: set[str] | None) -> bool:
        cur = await conn.execute(
            "SELECT acl_principals FROM ai_documents WHERE tenant_id = %s AND doc_id = %s",
            (tenant_id, doc_id),
        )
        row = await cur.fetchone()
        if row is None:
            return False
        return principals is None or not row[0] or bool(set(row[0]) & principals)

    async def get_section_text(
        self, tenant_id: str, doc_id: str, section_id: str, principals: set[str] | None = None
    ) -> str | None:
        async with self._tx(tenant_id) as conn:
            if not await self._doc_allowed(conn, tenant_id, doc_id, principals):
                return None
            cur = await conn.execute(
                "SELECT body FROM ai_sections WHERE tenant_id = %s AND doc_id = %s AND section_id = %s",
                (tenant_id, doc_id, section_id),
            )
            row = await cur.fetchone()
        return row[0] if row else None

    async def get_outline(
        self, tenant_id: str, doc_id: str, principals: set[str] | None = None
    ) -> list[dict] | None:
        async with self._tx(tenant_id) as conn:
            if not await self._doc_allowed(conn, tenant_id, doc_id, principals):
                return None
            cur = await conn.execute(
                "SELECT section_id, title, level, page_start, heading_path FROM ai_sections"
                " WHERE tenant_id = %s AND doc_id = %s ORDER BY ord",
                (tenant_id, doc_id),
            )
            rows = await cur.fetchall()
        return [
            {"section_id": r[0], "title": r[1], "level": r[2], "page_start": r[3], "heading_path": list(r[4])}
            for r in rows
        ]

    async def existing_hashes(self, tenant_id: str, doc_id: str) -> dict[str, list[float]]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT content_hash, embedding::text FROM ai_chunks"
                " WHERE tenant_id = %s AND doc_id = %s AND embedding IS NOT NULL",
                (tenant_id, doc_id),
            )
            rows = await cur.fetchall()
        return {h: parse_vector(v) for h, v in rows}


@asynccontextmanager
async def _open(psycopg: Any, conninfo: str | None) -> AsyncIterator[Any]:
    conn = await psycopg.AsyncConnection.connect(conninfo)
    try:
        yield conn
    finally:
        await conn.close()
