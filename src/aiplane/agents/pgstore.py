"""PostgreSQL `ConversationStore`.

Why: conversation memory must survive restarts and be shared by every chat pod. Rows carry
`tenant_id` and are protected by row-level security; each method sets the tenant for its
transaction. The key includes the user, so a guessed conversation id never reaches another user.
"""
from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from .ports import ConversationState, ConversationTurn

SCHEMA = resources.files("aiplane.agents").joinpath("schema.sql")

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


class PostgresConversationStore(_Postgres):
    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        super().__init__(conninfo, connection_factory)

    async def load(self, tenant_id: str, user_id: str, conversation_id: str) -> ConversationState:
        key = (tenant_id, user_id, conversation_id)
        async with self._tx(tenant_id) as conn:
            head = await (
                await conn.execute(
                    "SELECT summary, summarised_turns FROM ai_conversations"
                    " WHERE tenant_id = %s AND user_id = %s AND conversation_id = %s",
                    key,
                )
            ).fetchone()
            rows = await (
                await conn.execute(
                    "SELECT role, content FROM ai_conversation_turns"
                    " WHERE tenant_id = %s AND user_id = %s AND conversation_id = %s ORDER BY ord",
                    key,
                )
            ).fetchall()
        summary, summarised_turns = head or ("", 0)
        return ConversationState(
            summary=summary,
            summarised_turns=summarised_turns,
            turns=[ConversationTurn(role=r, content=c) for r, c in rows],
        )

    async def append(
        self, tenant_id: str, user_id: str, conversation_id: str, turns: list[ConversationTurn]
    ) -> None:
        async with self._tx(tenant_id) as conn:
            await self._lock_conversation(conn, tenant_id, user_id, conversation_id)
            cur = await conn.execute(
                "SELECT coalesce(max(ord) + 1, 0) FROM ai_conversation_turns"
                " WHERE tenant_id = %s AND user_id = %s AND conversation_id = %s",
                (tenant_id, user_id, conversation_id),
            )
            first = (await cur.fetchone())[0]  # type: ignore[index]
            async with conn.cursor() as cur:
                await cur.executemany(
                    "INSERT INTO ai_conversation_turns (tenant_id, user_id, conversation_id, ord, role, content)"
                    " VALUES (%s, %s, %s, %s, %s, %s)",
                    [
                        (tenant_id, user_id, conversation_id, first + i, t.role, t.content)
                        for i, t in enumerate(turns)
                    ],
                )

    async def set_summary(
        self, tenant_id: str, user_id: str, conversation_id: str, summary: str, summarised_turns: int
    ) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_conversations (tenant_id, user_id, conversation_id, summary, summarised_turns)"
                " VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT (tenant_id, user_id, conversation_id)"
                " DO UPDATE SET summary = EXCLUDED.summary, summarised_turns = EXCLUDED.summarised_turns",
                (tenant_id, user_id, conversation_id, summary, summarised_turns),
            )

    @staticmethod
    async def _lock_conversation(conn: Any, tenant_id: str, user_id: str, conversation_id: str) -> None:
        """Create the conversation if new and lock it, so concurrent appends number turns in order."""
        key = (tenant_id, user_id, conversation_id)
        await conn.execute(
            "INSERT INTO ai_conversations (tenant_id, user_id, conversation_id) VALUES (%s, %s, %s)"
            " ON CONFLICT DO NOTHING",
            key,
        )
        await conn.execute(
            "SELECT 1 FROM ai_conversations"
            " WHERE tenant_id = %s AND user_id = %s AND conversation_id = %s FOR UPDATE",
            key,
        )
