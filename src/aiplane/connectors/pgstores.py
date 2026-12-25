"""PostgreSQL implementations of the connector persistence ports.

`PostgresConnectionStore` and `PostgresAuditSink` run every statement in a transaction that
sets `aiplane.tenant_id`, so row-level security (see schema.sql) confines them to one tenant.
`PostgresApprovalStore` is platform-wide and sets no tenant. None of them stores a secret: a
connection carries `secret_ref` only, an audit row carries the fields of `AuditRecord` only.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from .calls import CallIntent, CallOutcome
from .contracts import AuditRecord, Connection


class _Database:
    """`connection_factory` returns an async context manager yielding a psycopg AsyncConnection
    (for example `pool.connection`). Without it, one connection is opened per operation."""

    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        if conninfo is None and connection_factory is None:
            raise ValueError("give conninfo or connection_factory")
        self._conninfo, self._factory = conninfo, connection_factory

    @asynccontextmanager
    async def tx(self, tenant_id: str | None = None) -> AsyncIterator[Any]:
        if self._factory is not None:
            cm = self._factory()
        else:
            import psycopg

            cm = _open(psycopg, self._conninfo)
        async with cm as conn, conn.transaction():
            if tenant_id is not None:
                await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            yield conn


async def create_schema(conninfo: str) -> None:
    """Create the tables and policies. Run once as the role that should own them."""
    import psycopg

    sql = resources.files("aiplane.connectors").joinpath("schema.sql").read_text("utf-8")
    async with _open(psycopg, conninfo) as conn:
        await conn.execute(sql)  # type: ignore[arg-type]
        await conn.commit()


class PostgresConnectionStore(_Database):
    async def get(self, tenant_id: str, connection_id: str) -> Connection | None:
        async with self.tx(tenant_id) as conn:
            cur = await conn.execute(
                _SELECT_CONNECTION + " WHERE tenant_id = %s AND connection_id = %s", (tenant_id, connection_id)
            )
            row = await cur.fetchone()
        return _connection(row) if row else None

    async def list(self, tenant_id: str) -> list[Connection]:
        async with self.tx(tenant_id) as conn:
            cur = await conn.execute(_SELECT_CONNECTION + " WHERE tenant_id = %s ORDER BY connection_id", (tenant_id,))
            rows = await cur.fetchall()
        return [_connection(r) for r in rows]

    async def put(self, connection: Connection) -> None:
        from psycopg.types.json import Jsonb

        async with self.tx(connection.tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_connections (tenant_id, connection_id, connector, version, enabled,"
                " allowed_roles, secret_ref, settings) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
                " ON CONFLICT (tenant_id, connection_id) DO UPDATE SET connector = EXCLUDED.connector,"
                " version = EXCLUDED.version, enabled = EXCLUDED.enabled,"
                " allowed_roles = EXCLUDED.allowed_roles, secret_ref = EXCLUDED.secret_ref,"
                " settings = EXCLUDED.settings",
                (
                    connection.tenant_id, connection.connection_id, connection.connector, connection.version,
                    connection.enabled, connection.allowed_roles, connection.secret_ref,
                    Jsonb(connection.settings),
                ),
            )

    async def delete(self, tenant_id: str, connection_id: str) -> None:
        async with self.tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_connections WHERE tenant_id = %s AND connection_id = %s",
                (tenant_id, connection_id),
            )


_SELECT_CONNECTION = (
    "SELECT connection_id, tenant_id, connector, version, enabled, allowed_roles, secret_ref, settings"
    " FROM ai_connections"
)


def _connection(row: Any) -> Connection:
    return Connection(
        connection_id=row[0], tenant_id=row[1], connector=row[2], version=row[3], enabled=row[4],
        allowed_roles=list(row[5]), secret_ref=row[6], settings=row[7],
    )


class PostgresApprovalStore(_Database):
    """Manifest approvals, platform-wide (see schema.sql). Satisfies `registry.ApprovalStore`."""

    async def load(self) -> dict[tuple[str, str], tuple[str, str]]:
        async with self.tx() as conn:
            cur = await conn.execute(
                "SELECT name, version, fingerprint, approved_by FROM ai_manifest_approvals WHERE blocked_at IS NULL"
            )
            rows = await cur.fetchall()
        return {(n, v): (fp, by) for n, v, fp, by in rows}

    async def save(self, name: str, version: str, fingerprint: str, approved_by: str) -> None:
        async with self.tx() as conn:
            await conn.execute(
                "INSERT INTO ai_manifest_approvals (name, version, fingerprint, approved_by)"
                " VALUES (%s,%s,%s,%s) ON CONFLICT (name, version) DO UPDATE SET"
                " fingerprint = EXCLUDED.fingerprint, approved_by = EXCLUDED.approved_by, approved_at = now(), blocked_at = NULL",
                (name, version, fingerprint, approved_by),
            )

    async def block(self, name: str, version: str, fingerprint: str) -> bool:
        async with self.tx() as conn:
            cur = await conn.execute(
                "UPDATE ai_manifest_approvals SET blocked_at = now()"
                " WHERE name = %s AND version = %s AND fingerprint = %s AND blocked_at IS NULL",
                (name, version, fingerprint),
            )
        return cur.rowcount == 1

    async def delete(self, name: str, version: str) -> bool:
        """Needs DELETE, which only the admin role has."""
        async with self.tx() as conn:
            cur = await conn.execute(
                "DELETE FROM ai_manifest_approvals WHERE name = %s AND version = %s", (name, version)
            )
        return cur.rowcount == 1


class PostgresAuditSink(_Database):
    """Append-only. `list` exists for operators and tests; the service role needs SELECT for it."""

    async def record(self, record: AuditRecord) -> None:
        async with self.tx(record.tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_connector_audit (tenant_id, ts, user_id, connection_id, connector, operation,"
                " kind, args_hash, outcome, detail, result_bytes, duration_ms,"
                " correlation_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    record.tenant_id, record.ts, record.user_id, record.connection_id, record.connector,
                    record.operation, record.kind, record.args_hash, record.outcome, record.detail,
                    record.result_bytes, record.duration_ms, record.correlation_id,
                ),
            )

    async def list(self, tenant_id: str) -> list[AuditRecord]:
        async with self.tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT ts, tenant_id, user_id, connection_id, connector, operation, kind, args_hash, outcome,"
                " detail, result_bytes, duration_ms, correlation_id FROM ai_connector_audit WHERE tenant_id = %s ORDER BY id",
                (tenant_id,),
            )
            rows = await cur.fetchall()
        return [
            AuditRecord(
                ts=r[0], tenant_id=r[1], user_id=r[2], connection_id=r[3], connector=r[4], operation=r[5],
                kind=r[6], args_hash=r[7], outcome=r[8], detail=r[9], result_bytes=r[10], duration_ms=r[11],
                correlation_id=r[12],
            )
            for r in rows
        ]


class PostgresCallLedger(_Database):
    """Append-only call ledger. Needs INSERT and SELECT on `ai_connector_calls`, nothing more."""

    async def intent(self, intent: CallIntent) -> None:
        async with self.tx(intent.tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_connector_calls (tenant_id, call_id, phase, ts, user_id, connection_id, connector,"
                " operation, kind, correlation_id) VALUES (%s,%s,'intent',%s,%s,%s,%s,%s,%s,%s)",
                (intent.tenant_id, intent.call_id, intent.ts, intent.user_id, intent.connection_id,
                 intent.connector, intent.operation, intent.kind, intent.correlation_id),
            )

    async def outcome(self, outcome: CallOutcome) -> None:
        async with self.tx(outcome.tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_connector_calls (tenant_id, call_id, phase, ts, outcome, detail, result_bytes,"
                " duration_ms) VALUES (%s,%s,'outcome',%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (outcome.tenant_id, outcome.call_id, outcome.ts, outcome.outcome, outcome.detail,
                 outcome.result_bytes, outcome.duration_ms),
            )

    async def stale_intents(self, older_than: float) -> list[tuple[str, str, float]]:
        async with self.tx() as conn:
            await conn.execute("SELECT set_config('aiplane.sweep', 'on', true)")
            cur = await conn.execute(
                "SELECT i.tenant_id, i.call_id, i.ts FROM ai_connector_calls i WHERE i.phase = 'intent' AND i.ts < %s"
                " AND NOT EXISTS (SELECT 1 FROM ai_connector_calls o WHERE o.tenant_id = i.tenant_id"
                " AND o.call_id = i.call_id AND o.phase = 'outcome') ORDER BY i.ts",
                (older_than,),
            )
            return [(r[0], r[1], r[2]) for r in await cur.fetchall()]

    async def rows(self, tenant_id: str) -> list[tuple[str, str]]:
        """(call_id, phase) in write order, for operators and tests."""
        async with self.tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT call_id, phase FROM ai_connector_calls WHERE tenant_id = %s ORDER BY ts, phase DESC",
                (tenant_id,),
            )
            return [(r[0], r[1]) for r in await cur.fetchall()]


@asynccontextmanager
async def _open(psycopg: Any, conninfo: str | None) -> AsyncIterator[Any]:
    conn = await psycopg.AsyncConnection.connect(conninfo)
    try:
        yield conn
    finally:
        await conn.close()
