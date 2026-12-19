"""PostgreSQL `SourceStore`.

Every statement runs in a transaction that sets `aiplane.tenant_id`, so row-level security
(see schema.sql) confines it to one tenant on top of the explicit tenant predicates.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from .models import RegisteredSource, SourceItem, SourceRef
from .registry import ItemState

_SELECT_SOURCE = (
    "SELECT source_id, tenant_id, ref, registered_by, cursor, frozen_at, last_sync_at, schedule_assigned, status"
    " FROM ai_sources"
)
# What a write may change on an existing row: freezing and removing are permanent.
_MERGE = (
    "ref = EXCLUDED.ref, registered_by = EXCLUDED.registered_by,"
    " cursor = CASE WHEN ai_sources.frozen_at IS NULL THEN EXCLUDED.cursor ELSE ai_sources.cursor END,"
    " frozen_at = COALESCE(ai_sources.frozen_at, EXCLUDED.frozen_at),"
    " last_sync_at = CASE WHEN ai_sources.frozen_at IS NULL THEN EXCLUDED.last_sync_at"
    " ELSE ai_sources.last_sync_at END, schedule_assigned = EXCLUDED.schedule_assigned,"
    " status = CASE WHEN ai_sources.status = 'removing' THEN 'removing'"
    " WHEN ai_sources.frozen_at IS NULL THEN EXCLUDED.status ELSE 'frozen' END"
)
_SELECT_ITEM = "SELECT item_key, doc_id, etag, principals, item FROM ai_source_items"


class PostgresSourceStore:
    """`connection_factory` returns an async context manager yielding a psycopg AsyncConnection
    (for example `pool.connection`). Without it, one connection is opened per operation."""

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
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            yield conn

    async def create_schema(self) -> None:
        """Create the tables and policies. Run once as the role that should own them."""
        sql = resources.files("aiplane.retrieval.sources").joinpath("schema.sql").read_text("utf-8")
        async with self._connection() as conn:
            await conn.execute(sql)  # type: ignore[arg-type]
            await conn.commit()

    async def put_source(self, source: RegisteredSource) -> None:
        async with self._tx(source.tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by, cursor, frozen_at,"
                " last_sync_at, schedule_assigned, status) VALUES (%(tenant_id)s, %(source_id)s, %(ref)s,"
                " %(registered_by)s, %(cursor)s, %(frozen_at)s, %(last_sync_at)s, %(schedule_assigned)s,"
                " %(status)s) ON CONFLICT (tenant_id, source_id) DO UPDATE SET " + _MERGE,
                _params(source),
            )

    async def update_source(self, source: RegisteredSource) -> bool:
        # The same merge as put_source, with the new values as parameters instead of EXCLUDED.
        assignments = _MERGE
        for column in ("ref", "registered_by", "cursor", "frozen_at", "last_sync_at", "schedule_assigned", "status"):
            assignments = assignments.replace(f"EXCLUDED.{column}", f"%({column})s")
        async with self._tx(source.tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_sources SET " + assignments
                + " WHERE tenant_id = %(tenant_id)s AND source_id = %(source_id)s",
                _params(source),
            )
        return cur.rowcount > 0

    async def mark_removing(self, tenant_id: str, source_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "UPDATE ai_sources SET status = 'removing' WHERE tenant_id = %s AND source_id = %s",
                (tenant_id, source_id),
            )

    async def get_source(self, tenant_id: str, source_id: str) -> RegisteredSource | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_SOURCE + " WHERE tenant_id = %s AND source_id = %s", (tenant_id, source_id)
            )
            row = await cur.fetchone()
        return _source(row) if row else None

    async def list_sources(self, tenant_id: str) -> list[RegisteredSource]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(_SELECT_SOURCE + " WHERE tenant_id = %s ORDER BY source_id", (tenant_id,))
            rows = await cur.fetchall()
        return [_source(r) for r in rows]

    async def delete_source(self, tenant_id: str, source_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            for table in ("ai_source_items", "ai_sources"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND source_id = %s", (tenant_id, source_id)
                )

    async def put_item(self, tenant_id: str, source_id: str, state: ItemState) -> bool:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            # FOR SHARE serialises with mark_removing's row lock and re-checks the status after it.
            cur = await conn.execute(
                "INSERT INTO ai_source_items (tenant_id, source_id, item_key, doc_id, etag, principals, item)"
                " SELECT %s,%s,%s,%s,%s,%s,%s FROM ai_sources"
                " WHERE tenant_id = %s AND source_id = %s AND status <> 'removing' FOR SHARE"
                " ON CONFLICT (tenant_id, source_id, item_key) DO UPDATE SET doc_id = EXCLUDED.doc_id,"
                " etag = EXCLUDED.etag, principals = EXCLUDED.principals, item = EXCLUDED.item",
                (
                    tenant_id, source_id, state.item_key, state.doc_id, state.etag, state.principals,
                    Jsonb(state.item.model_dump(mode="json")), tenant_id, source_id,
                ),
            )
        return cur.rowcount > 0

    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_ITEM + " WHERE tenant_id = %s AND source_id = %s AND item_key = %s",
                (tenant_id, source_id, item_key),
            )
            row = await cur.fetchone()
        return _item(row) if row else None

    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_ITEM + " WHERE tenant_id = %s AND source_id = %s ORDER BY item_key",
                (tenant_id, source_id),
            )
            rows = await cur.fetchall()
        return [_item(r) for r in rows]

    async def delete_item(self, tenant_id: str, source_id: str, item_key: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_source_items WHERE tenant_id = %s AND source_id = %s AND item_key = %s",
                (tenant_id, source_id, item_key),
            )

    async def find_by_doc(self, tenant_id: str, doc_id: str) -> tuple[RegisteredSource, ItemState] | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT s.source_id, s.tenant_id, s.ref, s.registered_by, s.cursor, s.frozen_at, s.last_sync_at,"
                " s.schedule_assigned, s.status, i.item_key, i.doc_id, i.etag, i.principals, i.item"
                " FROM ai_source_items i JOIN ai_sources s"
                " ON s.tenant_id = i.tenant_id AND s.source_id = i.source_id"
                " WHERE i.tenant_id = %s AND i.doc_id = %s ORDER BY i.source_id, i.item_key LIMIT 1",
                (tenant_id, doc_id),
            )
            row = await cur.fetchone()
        return (_source(row[:9]), _item(row[9:])) if row else None


def _source(row: Any) -> RegisteredSource:
    return RegisteredSource(
        source_id=row[0], tenant_id=row[1], ref=SourceRef.model_validate(row[2]), registered_by=row[3],
        cursor=row[4], frozen_at=row[5], last_sync_at=row[6], schedule_assigned=row[7],
        # from frozen_at first: rows frozen before the status column existed say 'active'
        status="removing" if row[8] == "removing" else "frozen" if row[5] is not None else row[8],
    )


def _params(source: RegisteredSource) -> dict[str, Any]:
    from psycopg.types.json import Jsonb

    return {
        "tenant_id": source.tenant_id, "source_id": source.source_id,
        "ref": Jsonb(source.ref.model_dump(mode="json")), "registered_by": source.registered_by,
        "cursor": source.cursor, "frozen_at": source.frozen_at, "last_sync_at": source.last_sync_at,
        "schedule_assigned": source.schedule_assigned,
        "status": "frozen" if source.frozen_at is not None and source.status != "removing" else source.status,
    }


def _item(row: Any) -> ItemState:
    return ItemState(
        item_key=row[0], doc_id=row[1], etag=row[2], principals=list(row[3]), item=SourceItem.model_validate(row[4])
    )


@asynccontextmanager
async def _open(psycopg: Any, conninfo: str | None) -> AsyncIterator[Any]:
    conn = await psycopg.AsyncConnection.connect(conninfo)
    try:
        yield conn
    finally:
        await conn.close()
