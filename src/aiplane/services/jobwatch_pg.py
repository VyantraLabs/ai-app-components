"""Durable 'who asked' record: the cache holds it too, but a cache restart empties the cache.

One row per (tenant, job, user), `tenant_id` on every row, row-level security as in the other stores.
Rows older than the cache's TTL are ignored and purged by the next write for that tenant.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ..core.models import Identity
from .jobwatch import TTL_S

SCHEMA = """
CREATE TABLE IF NOT EXISTS ai_job_watch (
    tenant_id   text NOT NULL,
    job_id      text NOT NULL,
    user_id     text NOT NULL,
    session_id  text NOT NULL DEFAULT '',
    start_token text NOT NULL DEFAULT '',
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, job_id, user_id)
);
CREATE INDEX IF NOT EXISTS ai_job_watch_updated ON ai_job_watch (tenant_id, updated_at);
ALTER TABLE ai_job_watch ENABLE ROW LEVEL SECURITY;
ALTER TABLE ai_job_watch FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON ai_job_watch;
CREATE POLICY tenant_isolation ON ai_job_watch
    USING (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''))
    WITH CHECK (tenant_id = nullif(current_setting('aiplane.tenant_id', true), ''));
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass('ai_job_watch') AND conname = 'ai_job_watch_tenant_nonempty') THEN
        ALTER TABLE ai_job_watch ADD CONSTRAINT ai_job_watch_tenant_nonempty CHECK (tenant_id <> '');
    END IF;
END $$;
"""

_FRESH = f"updated_at > now() - make_interval(secs => {TTL_S})"


class PostgresJobWatch:
    """`connection` returns an async context manager yielding a psycopg connection (for example `pool.connection`)."""

    def __init__(self, connection: Callable[[], Any]):
        self._connection = connection

    async def put(self, identity: Identity, job_id: str, start: str | None) -> None:
        tenant = identity.tenant_id
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
            # one writer per job at a time: the start-token delete and the insert must not interleave
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"{tenant}/{job_id}",))
            await conn.execute(f"DELETE FROM ai_job_watch WHERE tenant_id = %s AND NOT ({_FRESH})", (tenant,))
            if start:  # a new token is a new run of a reused job id: the earlier run's watchers go
                await conn.execute(
                    "DELETE FROM ai_job_watch WHERE tenant_id = %s AND job_id = %s AND start_token <> %s", (tenant, job_id, start))
            await conn.execute(
                "INSERT INTO ai_job_watch (tenant_id, job_id, user_id, session_id, start_token)"
                " VALUES (%s, %s, %s, %s, COALESCE(%s, (SELECT start_token FROM ai_job_watch WHERE tenant_id = %s AND job_id = %s LIMIT 1), ''))"
                " ON CONFLICT (tenant_id, job_id, user_id) DO UPDATE SET"
                " session_id = EXCLUDED.session_id, start_token = EXCLUDED.start_token, updated_at = now()",
                (tenant, job_id, identity.user_id, identity.session_id or "", start or None, tenant, job_id),
            )
            # the watchers share one session, the newest writer's (as the cache record does); every watcher's row stays fresh while the job is written
            await conn.execute(
                "UPDATE ai_job_watch SET session_id = %s, updated_at = now() WHERE tenant_id = %s AND job_id = %s",
                (identity.session_id or "", tenant, job_id),
            )

    async def get(self, tenant_id: str, job_id: str) -> tuple[list[str], str] | None:
        """(watchers, session) of a fresh record in this tenant, or None."""
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            cur = await conn.execute(
                f"SELECT user_id, session_id FROM ai_job_watch WHERE tenant_id = %s AND job_id = %s AND {_FRESH}"
                " ORDER BY user_id", (tenant_id, job_id))
            rows = await cur.fetchall()
        return ([r[0] for r in rows], rows[0][1]) if rows else None


async def create_schema(url: str) -> None:
    import psycopg

    async with await psycopg.AsyncConnection.connect(url) as conn:
        await conn.execute(SCHEMA)
        await conn.commit()
