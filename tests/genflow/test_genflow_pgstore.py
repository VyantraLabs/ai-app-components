"""TreeStore behaviour, asserted against the in-memory and PostgreSQL stores alike."""
import asyncio
import uuid
from contextlib import asynccontextmanager

import psycopg
import pytest
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.core.models import Block, DocumentTree, Section
from aiplane.genflow.cache import InMemoryTreeStore
from aiplane.genflow.pgstore import PostgresTreeStore

pytest_plugins = ["support.pg"]


@pytest.fixture(scope="module")
def pg_trees(pg_app_conninfo):
    asyncio.run(PostgresTreeStore(pg_app_conninfo).create_schema())
    return pg_app_conninfo


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
def store(request):
    if request.param == "memory":
        return InMemoryTreeStore()
    return PostgresTreeStore(request.getfixturevalue("pg_trees"))


@pytest.fixture
def tenant() -> str:
    return f"t-{uuid.uuid4().hex[:8]}"


def tree(tenant: str, doc_id: str = "d1", title: str = "Quarterly report") -> DocumentTree:
    return DocumentTree(
        tenant_id=tenant, doc_id=doc_id, title=title,
        sections=[Section(section_id="s0", title="Intro مرحبا", level=1, page_start=2,
                          blocks=[Block(block_id="b0", text="body \"quoted\"", page=2)])],
    )


async def test_missing_tree_is_none(store, tenant):
    assert await store.get(tenant, "nope") is None


async def test_tree_round_trips_and_put_replaces(store, tenant):
    first = tree(tenant)
    await store.put(tenant, "d1", first)
    assert await store.get(tenant, "d1") == first
    revised = tree(tenant, title="Revised")
    await store.put(tenant, "d1", revised)
    assert await store.get(tenant, "d1") == revised


async def test_parsed_ref_is_returned_only_for_the_key_it_was_stored_with(store, tenant):
    assert await store.parsed_ref(tenant, "d1", "k1") is None
    await store.put(tenant, "d1", tree(tenant), parse_key="k1", parsed_ref={"doc_id": "d1", "n": 1})
    assert await store.parsed_ref(tenant, "d1", "k1") == {"doc_id": "d1", "n": 1}
    assert await store.parsed_ref(tenant, "d1", "k2") is None
    assert await store.parsed_ref(tenant + "-b", "d1", "k1") is None
    await store.put(tenant, "d1", tree(tenant), parse_key="k2", parsed_ref={"doc_id": "d1", "n": 2})
    assert await store.parsed_ref(tenant, "d1", "k1") is None
    assert await store.parsed_ref(tenant, "d1", "k2") == {"doc_id": "d1", "n": 2}
    await store.put(tenant, "d1", tree(tenant))  # a put without a key forgets the record
    assert await store.parsed_ref(tenant, "d1", "k2") is None


async def test_trees_are_tenant_isolated(store, tenant):
    await store.put(tenant, "d1", tree(tenant))
    assert await store.get(tenant + "-b", "d1") is None


@pytest.mark.integration
async def test_row_level_security_hides_other_tenants_from_the_application_role(pg_trees, tenant):
    store, other = PostgresTreeStore(pg_trees), tenant + "-b"
    await store.put(tenant, "d1", tree(tenant))
    await store.put(other, "d1", tree(other))
    async with await psycopg.AsyncConnection.connect(pg_trees) as conn:
        assert (await (await conn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).fetchone()) == (False,)
        assert (await (await conn.execute("SELECT count(*) FROM ai_document_trees")).fetchone())[0] == 0
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        rows = await (await conn.execute("SELECT DISTINCT tenant_id FROM ai_document_trees")).fetchall()
        assert rows == [(tenant,)]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):  # WITH CHECK refuses a foreign tenant_id
            await conn.execute(
                "INSERT INTO ai_document_trees (tenant_id, doc_id, tree) VALUES (%s, 'x', '{}')", (other,)
            )


@pytest.mark.integration
async def test_accepts_an_injected_connection_factory(pg_trees, tenant):
    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(pg_trees) as conn:
            yield conn

    store = PostgresTreeStore(connection_factory=factory)
    await store.put(tenant, "d1", tree(tenant))
    assert await store.get(tenant, "d1") == tree(tenant)


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(pg_trees, tenant):
    async with await psycopg.AsyncConnection.connect(pg_trees) as conn:
        await PostgresTreeStore(connection_factory=shared_connection_factory(conn)).put(tenant, "d1", tree(tenant))
        await assert_tenant_backstop(
            conn,
            ["ai_document_trees"],
            "INSERT INTO ai_document_trees (tenant_id, doc_id, tree) VALUES ('', 'x', '{}')",
        )
