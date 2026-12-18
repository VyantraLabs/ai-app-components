"""Checks that row-level security still holds on a connection reused after a tenant-scoped store call."""
from __future__ import annotations

from contextlib import asynccontextmanager

import psycopg
import pytest


def shared_connection_factory(conn):
    """A connection factory that hands out the same connection every time, like a pooled
    connection that is reused by the next request."""
    @asynccontextmanager
    async def factory():
        yield conn

    return factory


async def assert_tenant_backstop(conn, tables: list[str], insert_with_empty_tenant: str) -> None:
    """Call after a store has used `conn` for a tenant-scoped transaction.

    The tenant setting must be back to the empty string (so it was set transaction-locally),
    an unscoped read must see nothing, every table must refuse an empty tenant id by a CHECK
    constraint, and an insert with an empty tenant id must be rejected.
    """
    async def scalar(statement: str, *params):
        return (await (await conn.execute(statement, params)).fetchone())[0]

    assert await scalar("SELECT current_setting('aiplane.tenant_id', true)") == ""
    for table in tables:
        assert await scalar(f"SELECT count(*) FROM {table}") == 0, table
        assert await scalar(
            "SELECT count(*) FROM pg_constraint WHERE conrelid = %s::regclass AND contype = 'c'"
            " AND pg_get_constraintdef(oid) LIKE %s",
            table, "%tenant_id%<>%''%",
        ) == 1, table
    with pytest.raises((psycopg.errors.InsufficientPrivilege, psycopg.errors.CheckViolation)):
        await conn.execute(insert_with_empty_tenant)
    await conn.rollback()
