"""PostgreSQL `TreeStore`.

Why: parsed document trees live in the database, not in Temporal payloads, and must be
readable by any worker. Rows carry `tenant_id` and are protected by row-level security.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from ..core.models import DocumentTree

SCHEMA = resources.files("aiplane.genflow").joinpath("schema.sql")

class _Postgres:
    """Connection handling shared by the stores in this module. `connection_factory` returns an
    async context manager yielding a psycopg AsyncConnection (for example `pool.connection`);
    without it one connection is opened per operation from `conninfo`."""

    def __init__(self, conninfo: str | None, connection_factory: Callable[[], Any] | None):
        if conninfo is None and connection_factory is None:
            raise ValueError("give conninfo or connection_factory")
        self._conninfo = conninfo
        self._factory = connection_factory

    @asynccontextmanager
    async def _tx(self, tenant_id: str) -> AsyncIterator[Any]:
        """A transaction with the tenant set for row-level security."""
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            yield conn

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[Any]:
        if self._factory is not None:
            async with self._factory() as conn:
                yield conn
            return
        import psycopg

        conn = await psycopg.AsyncConnection.connect(self._conninfo)
        try:
            yield conn
        finally:
            await conn.close()

    async def create_schema(self) -> None:
        """Create tables and policies (idempotent). Run as the role that should own the tables."""
        async with self._connection() as conn:
            await conn.execute(SCHEMA.read_text("utf-8"))  # type: ignore[arg-type]
            await conn.commit()


class PostgresTreeStore(_Postgres):
    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        super().__init__(conninfo, connection_factory)

    async def put(self, tenant_id: str, doc_id: str, tree: DocumentTree) -> None:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_document_trees (tenant_id, doc_id, tree) VALUES (%s, %s, %s)"
                " ON CONFLICT (tenant_id, doc_id) DO UPDATE SET tree = EXCLUDED.tree, updated_at = now()",
                (tenant_id, doc_id, Jsonb(tree.model_dump(mode="json"))),
            )

    async def get(self, tenant_id: str, doc_id: str) -> DocumentTree | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT tree FROM ai_document_trees WHERE tenant_id = %s AND doc_id = %s",
                (tenant_id, doc_id),
            )
            row = await cur.fetchone()
        return None if row is None else DocumentTree.model_validate(row[0])
