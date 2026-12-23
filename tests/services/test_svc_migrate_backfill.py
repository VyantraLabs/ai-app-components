"""migrate fills ai_source_tenants from sources that predate it, without leaving row-level security weakened."""
from __future__ import annotations

import asyncio

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import SecretStr
from support.pg import ensure_login_roles

from aiplane.retrieval.sources.pgstore import PostgresSourceStore
from aiplane.services import grants, migrate
from aiplane.services.settings import Settings

pytest_plugins = ["support.pg"]
pytestmark = pytest.mark.integration


def test_migrate_backfills_tenants_that_predate_the_listing(pg_admin_conninfo, pg_app_conninfo):
    ensure_login_roles(pg_admin_conninfo, tuple(grants.ROLE_GRANTS))
    settings = Settings(pg_migrate_url=SecretStr(pg_app_conninfo), embedding_dim=4)
    asyncio.run(migrate.run(settings))
    with psycopg.connect(pg_app_conninfo) as owner:  # the state before T66: sources, no listing
        for tenant in ("t-old-a", "t-old-b"):
            with owner.transaction():
                owner.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
                owner.execute("INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by)"
                              " VALUES (%s, 's', '{}', 'u')", (tenant,))
        owner.execute("DELETE FROM ai_source_tenants")
    worker = PostgresSourceStore(make_conninfo(pg_app_conninfo, user="aiplane_worker"))
    assert asyncio.run(worker.list_tenants()) == []

    for _ in range(2):  # a re-run is safe
        asyncio.run(migrate.run(settings))
        assert asyncio.run(worker.list_tenants()) == ["t-old-a", "t-old-b"]

    with psycopg.connect(pg_app_conninfo) as owner:
        forced = owner.execute("SELECT relforcerowsecurity FROM pg_class WHERE relname = 'ai_sources'").fetchone()
        assert forced == (True,)
        assert owner.execute("SELECT count(*) FROM ai_sources").fetchone() == (0,)  # the owner is still bound
    with psycopg.connect(make_conninfo(pg_app_conninfo, user="aiplane_job"), autocommit=True) as job:
        assert job.execute("SELECT count(*) FROM ai_sources").fetchone() == (0,)
        job.execute("SELECT set_config('aiplane.tenant_id', 't-old-a', false)")
        assert job.execute("SELECT tenant_id FROM ai_sources").fetchall() == [("t-old-a",)]
