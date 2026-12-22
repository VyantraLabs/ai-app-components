"""PostgreSQL `TreeStore` and `JobSlotStore`.

Why: parsed document trees live in the database, not in Temporal payloads, and must be
readable by any worker; job slots must be counted across all of them. Rows carry `tenant_id` and are protected by row-level security.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from ..core.models import DocumentTree
from .ports import WAITER_TTL_S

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

    async def put(
        self, tenant_id: str, doc_id: str, tree: DocumentTree, parse_key: str = "", parsed_ref: dict | None = None
    ) -> None:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            # The update repeats the values as parameters: EXCLUDED.tree would need SELECT on the tree column.
            await conn.execute(
                "INSERT INTO ai_document_trees (tenant_id, doc_id, tree, parse_key, parsed_ref) VALUES (%(t)s, %(d)s, %(tree)s, %(k)s, %(ref)s)"
                " ON CONFLICT (tenant_id, doc_id) DO UPDATE SET tree = %(tree)s, updated_at = now(),"
                " parse_key = %(k)s, parsed_ref = %(ref)s",
                {"t": tenant_id, "d": doc_id, "tree": Jsonb(tree.model_dump(mode="json")), "k": parse_key,
                 "ref": None if parsed_ref is None else Jsonb(parsed_ref)},
            )

    async def parsed_ref(self, tenant_id: str, doc_id: str, parse_key: str) -> dict | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT parsed_ref FROM ai_document_trees WHERE tenant_id = %s AND doc_id = %s AND parse_key = %s",
                (tenant_id, doc_id, parse_key),
            )
            row = await cur.fetchone()
        return None if row is None else row[0]

    async def get(self, tenant_id: str, doc_id: str) -> DocumentTree | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT tree FROM ai_document_trees WHERE tenant_id = %s AND doc_id = %s",
                (tenant_id, doc_id),
            )
            row = await cur.fetchone()
        return None if row is None else DocumentTree.model_validate(row[0])


class PostgresJobSlotStore(_Postgres):
    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        super().__init__(conninfo, connection_factory)

    async def acquire(self, tenant_id: str, workflow_id: str, cap: int) -> bool:
        from psycopg.errors import LockNotAvailable

        key = {"t": tenant_id, "w": workflow_id, "cap": cap, "ttl": WAITER_TTL_S}
        # committed before the lock is asked for, so a denial on a busy lock keeps the place in line
        async with self._tx(tenant_id) as conn:
            await conn.execute("SET LOCAL statement_timeout = '10s'")
            await conn.execute(
                "INSERT INTO ai_job_slots (tenant_id, workflow_id, state, queued_at, seen_at)"
                " VALUES (%(t)s, %(w)s, 'waiting', clock_timestamp(), clock_timestamp())"
                " ON CONFLICT (tenant_id, workflow_id) DO UPDATE SET seen_at = clock_timestamp()",
                key,
            )
        try:
            async with self._tx(tenant_id) as conn:
                await conn.execute("SET LOCAL statement_timeout = '10s'")
                # Postgres grants a lock in the order asked, so a bounded wait starves no one
                await conn.execute("SET LOCAL lock_timeout = '2s'")
                # one tenant's grants run one at a time, so two cannot count the same free slot
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended('aiplane.job_slot:' || %(t)s, 0))", key
                )
                await conn.execute(
                    "DELETE FROM ai_job_slots WHERE tenant_id = %(t)s AND state = 'waiting'"
                    " AND seen_at < clock_timestamp() - make_interval(secs => %(ttl)s)",
                    key,
                )
                cur = await conn.execute(
                    "UPDATE ai_job_slots AS mine SET state = 'running'"
                    " WHERE tenant_id = %(t)s AND workflow_id = %(w)s AND (state = 'running' OR"
                    "  (SELECT count(*) FROM ai_job_slots AS ahead WHERE ahead.tenant_id = %(t)s AND"
                    "   (ahead.state = 'running'"
                    "    OR (ahead.queued_at, ahead.workflow_id) < (mine.queued_at, mine.workflow_id))) < %(cap)s)",
                    key,
                )
                return cur.rowcount == 1
        except LockNotAvailable:
            return False

    async def running(self, tenant_id: str, head: str | None = None) -> list[str]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT workflow_id FROM ai_job_slots WHERE tenant_id = %(t)s AND state = 'running'"
                " AND (%(head)s::text IS NULL OR %(head)s = (SELECT workflow_id FROM ai_job_slots"
                "  WHERE tenant_id = %(t)s AND state = 'waiting' ORDER BY queued_at, workflow_id LIMIT 1))",
                {"t": tenant_id, "head": head},
            )
            return [row[0] for row in await cur.fetchall()]

    async def release(self, tenant_id: str, workflow_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_job_slots WHERE tenant_id = %s AND workflow_id = %s", (tenant_id, workflow_id)
            )
