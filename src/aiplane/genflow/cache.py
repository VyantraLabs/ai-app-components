"""Activity result caches: in-memory for tests and single process, PostgreSQL for production.

Why: a model call that already finished must never be paid for twice, across retries,
re-runs and worker restarts. The key is a content hash that includes the tenant.
"""
from __future__ import annotations

from typing import Any

from ..core.models import DocumentTree

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ai_activity_cache (
    key        text PRIMARY KEY,
    tenant_id  text,
    value      jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
)
"""
GET_SQL = "SELECT value FROM ai_activity_cache WHERE key = %s"
PUT_SQL = (
    "INSERT INTO ai_activity_cache (key, tenant_id, value, created_at) "
    "VALUES (%s, %s, %s, now()) "
    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, tenant_id = EXCLUDED.tenant_id"
)


class InMemoryActivityCache:
    def __init__(self) -> None:
        self._data: dict[str, dict] = {}

    async def get(self, key: str) -> dict | None:
        value = self._data.get(key)
        return None if value is None else dict(value)

    async def put(self, key: str, value: dict) -> None:
        self._data[key] = dict(value)

    def __len__(self) -> int:
        return len(self._data)


class PostgresActivityCache:
    """ActivityCache on PostgreSQL via psycopg 3.

    `pool` is anything with an async `.connection()` context manager yielding an
    AsyncConnection, such as `psycopg_pool.AsyncConnectionPool`. The tenant id is read
    from `value["tenant_id"]`, which every genflow activity stores.
    """

    def __init__(self, pool: Any):
        self._pool = pool

    async def ensure_schema(self) -> None:
        async with self._pool.connection() as conn:
            await conn.execute(SCHEMA_SQL)

    async def get(self, key: str) -> dict | None:
        async with self._pool.connection() as conn:
            cur = await conn.execute(GET_SQL, (key,))
            row = await cur.fetchone()
        return None if row is None else row[0]

    async def put(self, key: str, value: dict) -> None:
        from psycopg.types.json import Jsonb

        async with self._pool.connection() as conn:
            await conn.execute(PUT_SQL, (key, value.get("tenant_id"), Jsonb(value)))


class InMemoryTreeStore:
    def __init__(self) -> None:
        self._trees: dict[tuple[str, str], str] = {}

    async def put(self, tenant_id: str, doc_id: str, tree: DocumentTree) -> None:
        self._trees[(tenant_id, doc_id)] = tree.model_dump_json()

    async def get(self, tenant_id: str, doc_id: str) -> DocumentTree | None:
        raw = self._trees.get((tenant_id, doc_id))
        return None if raw is None else DocumentTree.model_validate_json(raw)

    def doc_ids(self, tenant_id: str) -> list[str]:
        return [d for (t, d) in self._trees if t == tenant_id]
