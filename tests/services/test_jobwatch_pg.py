"""`ai_job_watch` against a real PostgreSQL as the job and bridge roles: grants, row-level security, tenant scope.
Skips without PostgreSQL (needs only the plain server: `AIPLANE_TEST_PG_URL` is enough, no pgvector)."""
from __future__ import annotations

import asyncio
import uuid

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool
from support.pg import ensure_login_roles

from aiplane.core.models import Identity
from aiplane.services import grants, jobwatch_pg
from aiplane.services.jobwatch_pg import PostgresJobWatch

pytest_plugins = ["support.pg"]
pytestmark = pytest.mark.integration
ROLES = ("aiplane_job", "aiplane_bridge")


@pytest.fixture(scope="module")
def database(pg_admin_conninfo):
    ensure_login_roles(pg_admin_conninfo, ROLES)
    db = f"aiplane_jw_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_admin_conninfo, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
    url = make_conninfo(pg_admin_conninfo, dbname=db)
    asyncio.run(jobwatch_pg.create_schema(url))
    with psycopg.connect(url, autocommit=True) as owner:
        for role in ROLES:
            privileges = grants.ROLE_GRANTS[role]["ai_job_watch"]
            owner.execute(sql.SQL("GRANT {} ON ai_job_watch TO {}").format(sql.SQL(", ").join(map(sql.SQL, privileges)), sql.Identifier(role)))
    yield url
    with psycopg.connect(pg_admin_conninfo, autocommit=True) as admin:
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(db)))


def connect_as(url: str, role: str, tenant: str | None) -> psycopg.Connection:
    conn = psycopg.connect(make_conninfo(url, user=role), autocommit=True)
    if tenant is not None:
        conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
    return conn


async def test_written_by_the_job_role_and_read_by_the_bridge_role_within_a_tenant(database):
    async with (AsyncConnectionPool(make_conninfo(database, user="aiplane_job"), open=False) as job,
                AsyncConnectionPool(make_conninfo(database, user="aiplane_bridge"), open=False) as bridge):
        await job.open()
        await bridge.open()
        writer, reader = PostgresJobWatch(job.connection), PostgresJobWatch(bridge.connection)
        await writer.put(Identity(tenant_id="t1", user_id="u1", session_id="s1"), "j1", "run1")
        await writer.put(Identity(tenant_id="t1", user_id="u2", session_id="s1"), "j1", "run1")
        assert await reader.get("t1", "j1") == (["u1", "u2"], "s1")
        assert await reader.get("t2", "j1") is None  # another tenant never resolves it
        await writer.put(Identity(tenant_id="t1", user_id="u3"), "j1", "run2")  # a new run: the old watchers go
        assert await reader.get("t1", "j1") == (["u3"], "")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            await PostgresJobWatch(bridge.connection).put(Identity(tenant_id="t1", user_id="x"), "j1", None)


async def test_the_bridge_role_sees_no_rows_of_another_tenant_or_without_a_tenant(database):
    async with AsyncConnectionPool(make_conninfo(database, user="aiplane_job"), open=False) as job:
        await job.open()
        await PostgresJobWatch(job.connection).put(Identity(tenant_id="t1", user_id="u1"), "jrls", None)
    count = "SELECT count(*) FROM ai_job_watch"
    with connect_as(database, "aiplane_bridge", "t1") as own, connect_as(database, "aiplane_bridge", "t2") as other, \
            connect_as(database, "aiplane_bridge", None) as unset:
        assert own.execute(count).fetchone()[0] >= 1
        assert other.execute(count).fetchone()[0] == 0
        assert unset.execute(count).fetchone()[0] == 0


async def test_a_write_for_another_tenant_fails_the_policys_check(database):
    with connect_as(database, "aiplane_job", "t1") as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):  # "new row violates row-level security policy"
            conn.execute("INSERT INTO ai_job_watch (tenant_id, job_id, user_id) VALUES ('t2', 'j', 'u')")
