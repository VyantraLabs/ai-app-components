"""PostgreSQL `SourceStore`.

Every statement runs in a transaction that sets `aiplane.tenant_id`, so row-level security
(see schema.sql) confines it to one tenant on top of the explicit tenant predicates.
"""
from __future__ import annotations

import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from .models import PlannedItem, RegisteredSource, SourceItem, SourceRef
from .registry import ItemState
from .staging import STALE_AFTER, StagedDoc, StagingRow, StagingSummary, tally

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
_SELECT_ITEM = "SELECT item_key, doc_id, etag, principals, item, pending_at FROM ai_source_items"


async def _note_tenant(conn: Any, tenant_id: str) -> None:
    await conn.execute("INSERT INTO ai_source_tenants (tenant_id) VALUES (%s) ON CONFLICT DO NOTHING", (tenant_id,))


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
            await _note_tenant(conn, source.tenant_id)
            await conn.execute(
                "INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by, cursor, frozen_at,"
                " last_sync_at, schedule_assigned, status) VALUES (%(tenant_id)s, %(source_id)s, %(ref)s,"
                " %(registered_by)s, %(cursor)s, %(frozen_at)s, %(last_sync_at)s, %(schedule_assigned)s,"
                " %(status)s) ON CONFLICT (tenant_id, source_id) DO UPDATE SET " + _MERGE,
                _params(source),
            )

    async def update_source(self, source: RegisteredSource, owner: str | None = None) -> bool:
        """With `owner`: only while that run still owns the source."""
        # The same merge as put_source, with the new values as parameters instead of EXCLUDED.
        assignments = _MERGE
        for column in ("ref", "registered_by", "cursor", "frozen_at", "last_sync_at", "schedule_assigned", "status"):
            assignments = assignments.replace(f"EXCLUDED.{column}", f"%({column})s")
        async with self._tx(source.tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_sources SET " + assignments
                + " WHERE tenant_id = %(tenant_id)s AND source_id = %(source_id)s"
                " AND (%(owner)s::text IS NULL OR sync_owner = %(owner)s)",
                {**_params(source), "owner": owner},
            )
            if cur.rowcount > 0:
                await _note_tenant(conn, source.tenant_id)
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

    async def list_tenants(self) -> list[str]:
        async with self._connection() as conn:
            cur = await conn.execute("SELECT tenant_id FROM ai_source_tenants ORDER BY tenant_id")
            return [r[0] for r in await cur.fetchall()]

    async def delete_source(self, tenant_id: str, source_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            for table in ("ai_source_items", "ai_sources"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND source_id = %s", (tenant_id, source_id)
                )

    async def put_item(self, tenant_id: str, source_id: str, state: ItemState, owner: str | None = None) -> bool:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            # FOR SHARE serialises with mark_removing's row lock and re-checks the status after it.
            cur = await conn.execute(
                "INSERT INTO ai_source_items (tenant_id, source_id, item_key, doc_id, etag, principals, item,"
                " pending_at) SELECT %s,%s,%s,%s,%s,%s,%s,%s FROM ai_sources"
                " WHERE tenant_id = %s AND source_id = %s AND status <> 'removing'"
                " AND (%s::text IS NULL OR sync_owner = %s) FOR SHARE"
                " ON CONFLICT (tenant_id, source_id, item_key) DO UPDATE SET doc_id = EXCLUDED.doc_id,"
                " etag = EXCLUDED.etag, principals = EXCLUDED.principals, item = EXCLUDED.item,"
                " pending_at = EXCLUDED.pending_at",
                (
                    tenant_id, source_id, state.item_key, state.doc_id, state.etag, state.principals,
                    Jsonb(state.item.model_dump(mode="json")), state.pending_at, tenant_id, source_id, owner, owner,
                ),
            )
        return cur.rowcount > 0

    async def put_item_if_absent(self, tenant_id: str, source_id: str, state: ItemState) -> bool:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "INSERT INTO ai_source_items (tenant_id, source_id, item_key, doc_id, etag, principals, item,"
                " pending_at) SELECT %s,%s,%s,%s,%s,%s,%s,%s FROM ai_sources"
                " WHERE tenant_id = %s AND source_id = %s AND status <> 'removing' FOR SHARE"
                " ON CONFLICT (tenant_id, source_id, item_key) DO NOTHING",
                (
                    tenant_id, source_id, state.item_key, state.doc_id, state.etag, state.principals,
                    Jsonb(state.item.model_dump(mode="json")), state.pending_at, tenant_id, source_id,
                ),
            )
        return cur.rowcount > 0

    async def commit_item(
        self, tenant_id: str, source_id: str, state: ItemState, owner: str | None, pending_at: float
    ) -> bool:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_source_items i SET doc_id = %s, etag = %s, principals = %s, item = %s, pending_at = NULL"
                " FROM (SELECT 1 FROM ai_sources WHERE tenant_id = %s AND source_id = %s AND status <> 'removing'"
                " AND (%s::text IS NULL OR sync_owner = %s) FOR SHARE) o"
                " WHERE i.tenant_id = %s AND i.source_id = %s AND i.item_key = %s AND i.pending_at = %s",
                (
                    state.doc_id, state.etag, state.principals, Jsonb(state.item.model_dump(mode="json")),
                    tenant_id, source_id, owner, owner, tenant_id, source_id, state.item_key, pending_at,
                ),
            )
        return cur.rowcount > 0

    async def claim_pending(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float, now: float
    ) -> bool:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_source_items SET pending_at = %s WHERE tenant_id = %s AND source_id = %s"
                " AND item_key = %s AND pending_at = %s",
                (now, tenant_id, source_id, item_key, pending_at),
            )
        return cur.rowcount > 0

    async def get_item(self, tenant_id: str, source_id: str, item_key: str) -> ItemState | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_ITEM + " WHERE tenant_id = %s AND source_id = %s AND item_key = %s AND pending_at IS NULL",
                (tenant_id, source_id, item_key),
            )
            row = await cur.fetchone()
        return _item(row) if row else None

    async def list_items(self, tenant_id: str, source_id: str) -> list[ItemState]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_ITEM + " WHERE tenant_id = %s AND source_id = %s AND pending_at IS NULL ORDER BY item_key",
                (tenant_id, source_id),
            )
            rows = await cur.fetchall()
        return [_item(r) for r in rows]

    async def list_pending(self, tenant_id: str, source_id: str | None = None) -> list[tuple[str, ItemState]]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT source_id, " + _SELECT_ITEM[len("SELECT "):] + " WHERE tenant_id = %s"
                " AND (%s::text IS NULL OR source_id = %s) AND pending_at IS NOT NULL ORDER BY source_id, item_key",
                (tenant_id, source_id, source_id),
            )
            rows = await cur.fetchall()
        return [(r[0], _item(r[1:])) for r in rows]

    async def delete_item(
        self, tenant_id: str, source_id: str, item_key: str, pending_at: float | None = None
    ) -> bool:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "DELETE FROM ai_source_items WHERE tenant_id = %s AND source_id = %s AND item_key = %s"
                " AND (%s::double precision IS NULL OR pending_at = %s)",
                (tenant_id, source_id, item_key, pending_at, pending_at),
            )
        return cur.rowcount > 0

    async def find_by_doc(self, tenant_id: str, doc_id: str) -> tuple[RegisteredSource, ItemState] | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT s.source_id, s.tenant_id, s.ref, s.registered_by, s.cursor, s.frozen_at, s.last_sync_at,"
                " s.schedule_assigned, s.status, i.item_key, i.doc_id, i.etag, i.principals, i.item,"
                " i.pending_at FROM ai_source_items i JOIN ai_sources s"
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
        item_key=row[0], doc_id=row[1], etag=row[2], principals=list(row[3]), item=SourceItem.model_validate(row[4]),
        pending_at=row[5],
    )


@asynccontextmanager
async def _open(psycopg: Any, conninfo: str | None) -> AsyncIterator[Any]:
    conn = await psycopg.AsyncConnection.connect(conninfo)
    try:
        yield conn
    finally:
        await conn.close()


# The caller still owns the source's run and the source is not being removed. FOR SHARE serialises
# with mark_removing's row lock, as in put_item.
_OWNS = (
    "(SELECT 1 FROM ai_sources WHERE tenant_id = %(t)s AND source_id = %(s)s AND sync_owner = %(owner)s"
    " AND status <> 'removing' FOR SHARE) o"
)
# set_tree runs as a role that may read these columns of ai_sources but not lock rows (docs/DECISIONS.md, T53).
_OWNS_UNLOCKED = _OWNS.replace(" FOR SHARE", "")
_ROW = (
    "item_key, action, status, item, doc_id, acl, filename, collection_id, data, tree, reject_reason, result,"
    " warnings, updated_at, data_key"
)
_ROW_COLUMNS = _ROW.split(", ")
_UNFINISHED_SQL = "status IN ('planned', 'staged', 'parsed', 'indexing')"


class PostgresStagingStore(PostgresSourceStore):
    """`SyncStagingStore` over ai_source_staging; the run's owner and planned cursor live on ai_sources."""

    async def begin(
        self, tenant_id: str, source_id: str, owner: str, cursor: str | None, rows: list[StagingRow], now: float
    ) -> list[StagedDoc] | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_sources SET sync_owner = %s, sync_cursor = %s, sync_done = false"
                " WHERE tenant_id = %s AND source_id = %s AND status <> 'removing'",
                (owner, cursor, tenant_id, source_id),
            )
            if cur.rowcount == 0:
                return None
            cur = await conn.execute(
                "DELETE FROM ai_source_staging WHERE tenant_id = %(t)s AND (source_id = %(s)s OR source_id IN"
                " (SELECT source_id FROM ai_source_staging WHERE tenant_id = %(t)s AND source_id <> %(s)s"
                " GROUP BY source_id HAVING max(updated_at) < %(cutoff)s))"
                " RETURNING source_id, item_key, doc_id, status",
                {"t": tenant_id, "s": source_id, "cutoff": now - STALE_AFTER},
            )
            gone = await cur.fetchall()
            dropped = [StagedDoc(source_id=r[0], item_key=r[1], doc_id=r[2]) for r in gone if r[3] == "indexing"]
            swept = sorted({r[0] for r in gone} - {source_id})
            if swept:  # a swept run's owner must not keep the source
                await conn.execute(
                    "UPDATE ai_sources SET sync_owner = NULL, sync_cursor = NULL, sync_done = false"
                    " WHERE tenant_id = %s AND source_id = ANY(%s)",
                    (tenant_id, swept),
                )
            async with conn.cursor() as c:
                await c.executemany(
                    "INSERT INTO ai_source_staging (tenant_id, source_id, " + _ROW + ") VALUES (%s, %s, "
                    + ", ".join(["%s"] * len(_ROW_COLUMNS)) + ")",
                    [(tenant_id, source_id, *_values(r)) for r in rows],
                )
        return dropped

    async def page(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedItem]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT t.item_key, t.action FROM ai_source_staging t JOIN ai_sources s"
                " ON s.tenant_id = t.tenant_id AND s.source_id = t.source_id"
                " WHERE t.tenant_id = %s AND t.source_id = %s AND s.sync_owner = %s AND t." + _UNFINISHED_SQL
                + " AND (%s::text IS NULL OR t.item_key > %s) ORDER BY t.item_key LIMIT %s",
                (tenant_id, source_id, owner, after, after, limit),
            )
            return [PlannedItem(item_key=r[0], action=r[1]) for r in await cur.fetchall()]

    async def get(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> StagingRow | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT " + ", ".join("t." + c for c in _ROW_COLUMNS) + " FROM ai_source_staging t JOIN ai_sources s"
                " ON s.tenant_id = t.tenant_id AND s.source_id = t.source_id"
                " WHERE t.tenant_id = %s AND t.source_id = %s AND s.sync_owner = %s AND t.item_key = %s",
                (tenant_id, source_id, owner, item_key),
            )
            row = await cur.fetchone()
        return _staging_row(row) if row else None

    async def put(self, tenant_id: str, source_id: str, owner: str, row: StagingRow) -> bool:
        v = _values(row)
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_source_staging t SET status = %(status)s, doc_id = %(doc_id)s, acl = %(acl)s,"
                " filename = %(filename)s, collection_id = %(collection_id)s, data = %(data)s, tree = %(tree)s,"
                " reject_reason = %(reject)s, result = %(result)s, warnings = %(warnings)s,"
                " updated_at = %(updated_at)s, data_key = %(data_key)s FROM " + _OWNS
                + " WHERE t.tenant_id = %(t)s AND t.source_id = %(s)s AND t.item_key = %(key)s",
                {
                    "t": tenant_id, "s": source_id, "owner": owner, "key": row.item_key, "status": v[2],
                    "doc_id": v[4], "acl": v[5], "filename": v[6], "collection_id": v[7], "data": v[8],
                    "tree": v[9], "reject": v[10], "result": v[11], "warnings": v[12], "updated_at": v[13],
                    "data_key": v[14],
                },
            )
        return cur.rowcount > 0

    async def set_tree(
        self, tenant_id: str, source_id: str, owner: str, item_key: str, tree: dict[str, Any] | None,
        reject_reason: str, now: float | None = None,
    ) -> bool:
        from psycopg.types.json import Jsonb

        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_source_staging t SET tree = %(tree)s, reject_reason = %(reject)s, status = 'parsed',"
                " updated_at = %(now)s"
                " FROM " + _OWNS_UNLOCKED + " WHERE t.tenant_id = %(t)s AND t.source_id = %(s)s AND t.item_key = %(key)s"
                " AND t.status IN ('staged', 'parsed')",
                {
                    "t": tenant_id, "s": source_id, "owner": owner, "key": item_key,
                    "tree": Jsonb(tree) if tree is not None else None, "reject": reject_reason,
                    "now": time.time() if now is None else now,
                },
            )
        return cur.rowcount > 0

    async def owns(self, tenant_id: str, source_id: str, owner: str) -> bool:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT 1 FROM ai_sources WHERE tenant_id = %s AND source_id = %s AND sync_owner = %s",
                (tenant_id, source_id, owner),
            )
            return await cur.fetchone() is not None

    async def summary(self, tenant_id: str, source_id: str, owner: str) -> StagingSummary | None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT sync_cursor, sync_done FROM ai_sources WHERE tenant_id = %s AND source_id = %s AND sync_owner = %s",
                (tenant_id, source_id, owner),
            )
            run = await cur.fetchone()
            if run is None:
                return None
            cur = await conn.execute(
                "SELECT status, result, count(*) FROM ai_source_staging WHERE tenant_id = %s AND source_id = %s"
                " GROUP BY status, result",
                (tenant_id, source_id),
            )
            counts, failed = tally([(r[0], r[1], r[2]) for r in await cur.fetchall()])
            cur = await conn.execute(
                "SELECT w FROM ai_source_staging, unnest(warnings) AS w WHERE tenant_id = %s AND source_id = %s"
                " ORDER BY item_key",
                (tenant_id, source_id),
            )
            warnings = [r[0] for r in await cur.fetchall()]
            cur = await conn.execute(
                "SELECT item_key, doc_id FROM ai_source_staging WHERE tenant_id = %s AND source_id = %s"
                " AND status = 'indexing' ORDER BY item_key",
                (tenant_id, source_id),
            )
            indexing = [StagedDoc(source_id=source_id, item_key=r[0], doc_id=r[1]) for r in await cur.fetchall()]
        return StagingSummary(
            counts=counts, failed=failed, cursor=run[0], warnings=warnings, indexing=indexing, done=run[1]
        )

    async def clear(self, tenant_id: str, source_id: str, owner: str) -> None:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "UPDATE ai_sources SET sync_cursor = NULL, sync_done = true"
                " WHERE tenant_id = %s AND source_id = %s AND sync_owner = %s",
                (tenant_id, source_id, owner),
            )
            if cur.rowcount:
                await conn.execute(
                    "DELETE FROM ai_source_staging WHERE tenant_id = %s AND source_id = %s", (tenant_id, source_id)
                )

    async def doc_ids(self, tenant_id: str, source_id: str) -> list[str]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT doc_id FROM ai_source_staging WHERE tenant_id = %s AND source_id = %s AND doc_id <> ''",
                (tenant_id, source_id),
            )
            return [r[0] for r in await cur.fetchall()]

    async def drop(self, tenant_id: str, source_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_source_staging WHERE tenant_id = %s AND source_id = %s", (tenant_id, source_id)
            )
            await conn.execute(
                "UPDATE ai_sources SET sync_owner = NULL, sync_cursor = NULL, sync_done = false"
                " WHERE tenant_id = %s AND source_id = %s",
                (tenant_id, source_id),
            )


def _values(row: StagingRow) -> tuple[Any, ...]:
    from psycopg.types.json import Jsonb

    return (
        row.item_key, row.action, row.status,
        Jsonb(row.item.model_dump(mode="json")) if row.item is not None else None, row.doc_id, row.acl,
        row.filename, row.collection_id, row.data, Jsonb(row.tree) if row.tree is not None else None,
        row.reject_reason, row.result, row.warnings, row.updated_at, row.data_key,
    )


def _staging_row(r: Any) -> StagingRow:
    return StagingRow(
        item_key=r[0], action=r[1], status=r[2], item=SourceItem.model_validate(r[3]) if r[3] is not None else None,
        doc_id=r[4], acl=list(r[5]) if r[5] is not None else None, filename=r[6], collection_id=r[7],
        data=bytes(r[8]) if r[8] is not None else None, tree=r[9], reject_reason=r[10], result=r[11],
        warnings=list(r[12]), updated_at=r[13], data_key=r[14],
    )
