"""The same behavioural assertions run against the in-memory and the PostgreSQL `SourceStore`.
PostgreSQL cases are integration tests and skip when no server is available. The role used is
an ordinary one, so row-level security is really in force."""
import uuid
from contextlib import asynccontextmanager

import pytest
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.connectors.contracts import FileRef
from aiplane.retrieval.sources import InMemorySourceStore
from aiplane.retrieval.sources.models import RegisteredSource, SourceItem, SourceRef
from aiplane.retrieval.sources.pgstore import PostgresSourceStore
from aiplane.retrieval.sources.registry import ItemState

pytest_plugins = ["support.pg"]


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
async def store(request):
    if request.param == "memory":
        return InMemorySourceStore()
    pg = PostgresSourceStore(request.getfixturevalue("pg_app_conninfo"))
    await pg.create_schema()
    return pg


@pytest.fixture
def tenants():
    suffix = uuid.uuid4().hex[:8]
    return f"ta-{suffix}", f"tb-{suffix}"


def source(tenant, source_id="s1", **kw):
    ref = SourceRef(
        kind="connector", uri="m365://site/docs", connection_id="c1", options={"recursive": True, "max_items": 5},
        access_mode="mirror", assigned_principals=["g:x"], collection_id="col",
    )
    return RegisteredSource(**{"source_id": source_id, "tenant_id": tenant, "ref": ref, "registered_by": "u1", **kw})


def item_state(source_id, key, doc_id=None, etag="e1", principals=("g:a",)):
    file = FileRef(item_id=key, name=f"{key}.md", media_type="text/markdown", size=12, etag=etag, parent_id="p")
    return ItemState(
        item_key=key, doc_id=doc_id or f"doc-{key}", etag=etag, principals=list(principals),
        item=SourceItem(source_id=source_id, item_key=key, name=f"{key}.md", etag=etag, file=file),
    )


async def test_source_roundtrip_update_and_list(store, tenants):
    ta, _ = tenants
    original = source(ta)
    await store.put_source(original)
    assert await store.get_source(ta, "s1") == original

    synced = original.model_copy(
        update={"cursor": "cur-2", "last_sync_at": 1700000000.5, "frozen_at": 1700000001.0, "status": "frozen"}
    )
    await store.put_source(synced)
    await store.put_source(source(ta, "s0"))
    assert await store.get_source(ta, "s1") == synced
    assert sorted(s.source_id for s in await store.list_sources(ta)) == ["s0", "s1"]
    assert await store.get_source(ta, "missing") is None


async def test_status_is_stored(store, tenants):
    ta, _ = tenants
    await store.put_source(source(ta, status="degraded"))
    await store.put_item(ta, "s1", item_state("s1", "k", doc_id="d-1"))
    assert (await store.get_source(ta, "s1")).status == "degraded"
    assert [s.status for s in await store.list_sources(ta)] == ["degraded"]
    assert (await store.find_by_doc(ta, "d-1"))[0].status == "degraded"


async def test_no_later_write_unfreezes_a_source(store, tenants):
    ta, _ = tenants
    stale = source(ta)
    await store.put_source(stale)
    frozen = source(ta, frozen_at=1700000001.0, status="frozen", cursor="c1", last_sync_at=1700000000.0)
    await store.put_source(frozen)
    later = source(ta, frozen_at=1800000000.0, status="degraded", cursor="c2", last_sync_at=1800000000.0)
    for writer in (stale, later):
        await store.put_source(writer)
        got = await store.get_source(ta, "s1")
        assert got == frozen


async def test_item_state_roundtrip_update_and_delete(store, tenants):
    ta, _ = tenants
    await store.put_source(source(ta))
    first = item_state("s1", "k1")
    await store.put_item(ta, "s1", first)
    await store.put_item(ta, "s1", item_state("s1", "k2"))
    assert await store.get_item(ta, "s1", "k1") == first

    changed = item_state("s1", "k1", etag="e2", principals=("g:a", "g:b"))
    await store.put_item(ta, "s1", changed)
    assert await store.get_item(ta, "s1", "k1") == changed
    assert sorted(i.item_key for i in await store.list_items(ta, "s1")) == ["k1", "k2"]

    await store.delete_item(ta, "s1", "k1")
    await store.delete_item(ta, "s1", "k1")  # deleting a missing item is not an error
    assert await store.get_item(ta, "s1", "k1") is None
    assert [i.item_key for i in await store.list_items(ta, "s1")] == ["k2"]


async def test_deleting_a_source_removes_its_items_only(store, tenants):
    ta, _ = tenants
    for sid in ("s1", "s2"):
        await store.put_source(source(ta, sid))
        await store.put_item(ta, sid, item_state(sid, "k"))
    await store.delete_source(ta, "s1")

    assert await store.get_source(ta, "s1") is None
    assert await store.list_items(ta, "s1") == []
    assert await store.get_source(ta, "s2") is not None
    assert len(await store.list_items(ta, "s2")) == 1


async def test_find_by_doc_needs_a_registered_source(store, tenants):
    ta, _ = tenants
    assert await store.put_item(ta, "ghost", item_state("ghost", "k", doc_id="d-ghost")) is False
    assert await store.list_items(ta, "ghost") == []
    assert await store.find_by_doc(ta, "d-ghost") is None

    await store.put_source(source(ta))
    state = item_state("s1", "k", doc_id="d-1")
    await store.put_item(ta, "s1", state)
    assert await store.find_by_doc(ta, "d-1") == (source(ta), state)
    assert await store.find_by_doc(ta, "unknown") is None


async def test_everything_is_isolated_by_tenant(store, tenants):
    ta, tb = tenants
    await store.put_source(source(ta))
    await store.put_item(ta, "s1", item_state("s1", "k", doc_id="shared-doc"))
    await store.put_source(source(tb, registered_by="u2"))
    await store.put_item(tb, "s1", item_state("s1", "k", doc_id="shared-doc", etag="eb"))

    assert (await store.get_source(tb, "s1")).registered_by == "u2"
    assert (await store.get_item(tb, "s1", "k")).etag == "eb"
    assert (await store.find_by_doc(tb, "shared-doc"))[0].tenant_id == tb

    await store.delete_source(tb, "s1")
    assert await store.get_source(ta, "s1") is not None
    assert len(await store.list_items(ta, "s1")) == 1


# ---------------------------------------------------------------- PostgreSQL only


@pytest.fixture
async def raw(pg_app_conninfo):
    import psycopg

    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        yield conn


@pytest.mark.integration
async def test_rls_hides_other_tenants_rows_from_the_application_role(raw, pg_app_conninfo, tenants):
    import psycopg

    ta, tb = tenants
    pg = PostgresSourceStore(pg_app_conninfo)
    await pg.create_schema()
    for tenant in (ta, tb):
        await pg.put_source(source(tenant))
        await pg.put_item(tenant, "s1", item_state("s1", "k"))

    role = await (await raw.execute("SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user")).fetchone()
    assert role == (False, False)
    for table in ("ai_sources", "ai_source_items"):
        assert (await (await raw.execute(f"SELECT count(*) FROM {table}")).fetchone())[0] == 0  # no tenant set
    await raw.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (ta,))
    for table in ("ai_sources", "ai_source_items"):
        assert await (await raw.execute(f"SELECT DISTINCT tenant_id FROM {table}")).fetchall() == [(ta,)]

    with pytest.raises(psycopg.errors.InsufficientPrivilege):  # WITH CHECK refuses a foreign tenant_id
        await raw.execute(
            "INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by) VALUES (%s, 'x', '{}', 'u')", (tb,)
        )


@pytest.mark.integration
async def test_store_accepts_an_injected_connection_factory_and_schema_is_idempotent(pg_app_conninfo, tenants):
    import psycopg

    ta, _ = tenants
    await PostgresSourceStore(pg_app_conninfo).create_schema()
    await PostgresSourceStore(pg_app_conninfo).create_schema()

    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
            yield conn

    pooled = PostgresSourceStore(connection_factory=factory)
    await pooled.put_source(source(ta))
    assert (await pooled.get_source(ta, "s1")).registered_by == "u1"
    with pytest.raises(ValueError):
        PostgresSourceStore()


@pytest.mark.integration
async def test_create_schema_uses_the_connection_factory(pg_app_conninfo):
    import psycopg

    opened = []

    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
            opened.append(conn)
            yield conn

    await PostgresSourceStore(connection_factory=factory).create_schema()
    assert len(opened) == 1
    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        assert (await (await conn.execute("SELECT to_regclass('ai_sources')")).fetchone())[0] == "ai_sources"


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(pg_app_conninfo, tenants):
    import psycopg

    ta, _ = tenants
    await PostgresSourceStore(pg_app_conninfo).create_schema()
    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        pooled = PostgresSourceStore(connection_factory=shared_connection_factory(conn))
        await pooled.put_source(source(ta))
        await pooled.put_item(ta, "s1", item_state("s1", "k"))
        await assert_tenant_backstop(
            conn,
            ["ai_sources", "ai_source_items"],
            "INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by) VALUES ('', 'x', '{}', 'u')",
        )


async def test_schedule_eligibility_is_stored_and_defaults_to_no(store, tenants):
    ta, _ = tenants
    await store.put_source(source(ta))
    assert not (await store.get_source(ta, "s1")).schedule_assigned
    await store.put_source(source(ta, schedule_assigned=True))
    await store.put_item(ta, "s1", item_state("s1", "k", doc_id="d-1"))
    assert (await store.get_source(ta, "s1")).schedule_assigned
    assert (await store.find_by_doc(ta, "d-1"))[0].schedule_assigned


@pytest.mark.integration
async def test_an_existing_table_gains_the_eligibility_column_as_not_eligible(pg_app_conninfo, tenants):
    ta, _ = tenants
    pg = PostgresSourceStore(pg_app_conninfo)
    await pg.create_schema()
    await pg.put_source(source(ta, schedule_assigned=True))
    async with pg._tx(ta) as conn:
        await conn.execute("ALTER TABLE ai_sources DROP COLUMN schedule_assigned")
    await pg.create_schema()
    assert not (await pg.get_source(ta, "s1")).schedule_assigned


@pytest.mark.integration
async def test_an_existing_frozen_row_reads_as_frozen_after_the_status_column_is_added(pg_app_conninfo, tenants):
    ta, _ = tenants
    pg = PostgresSourceStore(pg_app_conninfo)
    await pg.create_schema()
    await pg.put_source(source(ta, frozen_at=1700000001.0))
    await pg.put_source(source(ta, "s2"))
    async with pg._tx(ta) as conn:
        await conn.execute("ALTER TABLE ai_sources DROP COLUMN IF EXISTS status")
    await pg.create_schema()
    assert (await pg.get_source(ta, "s1")).status == "frozen"
    assert (await pg.get_source(ta, "s2")).status == "active"


@pytest.mark.integration
async def test_a_source_first_stored_frozen_has_status_frozen_in_the_table(pg_app_conninfo, tenants):
    ta, _ = tenants
    pg = PostgresSourceStore(pg_app_conninfo)
    await pg.create_schema()
    await pg.put_source(source(ta, frozen_at=1700000001.0))  # status left at its 'active' default
    async with pg._tx(ta) as conn:
        assert await (await conn.execute("SELECT status FROM ai_sources")).fetchall() == [("frozen",)]
