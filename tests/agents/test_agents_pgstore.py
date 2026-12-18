"""ConversationStore behaviour, asserted against the in-memory and the PostgreSQL store alike."""
import asyncio
import uuid
from contextlib import asynccontextmanager

import psycopg
import pytest
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.agents.pgstore import PostgresConversationStore
from aiplane.agents.ports import ConversationTurn, InMemoryConversationStore

pytest_plugins = ["support.pg"]


def turn(role: str, content: str) -> ConversationTurn:
    return ConversationTurn(role=role, content=content)


@pytest.fixture(scope="module")
def pg_conversations(pg_app_conninfo):
    asyncio.run(PostgresConversationStore(pg_app_conninfo).create_schema())
    return pg_app_conninfo


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
def store(request):
    if request.param == "memory":
        return InMemoryConversationStore()
    return PostgresConversationStore(request.getfixturevalue("pg_conversations"))


@pytest.fixture
def tenant() -> str:
    return f"t-{uuid.uuid4().hex[:8]}"


async def test_unknown_conversation_is_empty(store, tenant):
    state = await store.load(tenant, "u1", "c1")
    assert (state.summary, state.summarised_turns, state.turns) == ("", 0, [])


async def test_appends_keep_order_across_calls(store, tenant):
    await store.append(tenant, "u1", "c1", [turn("user", "one"), turn("assistant", "two")])
    await store.append(tenant, "u1", "c1", [turn("user", "three")])
    await store.append(tenant, "u1", "c1", [])
    assert [(t.role, t.content) for t in (await store.load(tenant, "u1", "c1")).turns] == [
        ("user", "one"), ("assistant", "two"), ("user", "three"),
    ]


async def test_summary_survives_later_appends_and_can_come_first(store, tenant):
    await store.set_summary(tenant, "u1", "c1", "so far", 2)
    await store.append(tenant, "u1", "c1", [turn("user", "next")])
    state = await store.load(tenant, "u1", "c1")
    assert (state.summary, state.summarised_turns, [t.content for t in state.turns]) == ("so far", 2, ["next"])
    await store.set_summary(tenant, "u1", "c1", "newer", 3)
    assert (await store.load(tenant, "u1", "c1")).summary == "newer"


async def test_other_user_and_other_tenant_do_not_see_the_conversation(store, tenant):
    await store.append(tenant, "u1", "c1", [turn("user", "private")])
    await store.set_summary(tenant, "u1", "c1", "secret summary", 1)
    for other_tenant, other_user in ((tenant, "u2"), (tenant + "-b", "u1")):
        state = await store.load(other_tenant, other_user, "c1")
        assert (state.summary, state.turns) == ("", [])


async def test_loaded_state_is_a_copy(store, tenant):
    await store.append(tenant, "u1", "c1", [turn("user", "keep")])
    (await store.load(tenant, "u1", "c1")).turns.clear()
    assert len((await store.load(tenant, "u1", "c1")).turns) == 1


@pytest.mark.integration
async def test_concurrent_appends_to_one_conversation_all_land(pg_conversations, tenant):
    store = PostgresConversationStore(pg_conversations)
    await asyncio.gather(*(store.append(tenant, "u1", "c1", [turn("user", f"m{i}")]) for i in range(8)))
    assert sorted(t.content for t in (await store.load(tenant, "u1", "c1")).turns) == sorted(
        f"m{i}" for i in range(8)
    )


@pytest.mark.integration
async def test_accepts_an_injected_connection_factory(pg_conversations, tenant):
    opened = []

    @asynccontextmanager
    async def factory():
        conn = await psycopg.AsyncConnection.connect(pg_conversations)
        opened.append(conn)
        try:
            yield conn
        finally:
            await conn.close()

    store = PostgresConversationStore(connection_factory=factory)
    await store.append(tenant, "u1", "c1", [turn("user", "via pool")])
    assert [t.content for t in (await store.load(tenant, "u1", "c1")).turns] == ["via pool"]
    assert len(opened) == 2


@pytest.mark.integration
async def test_row_level_security_hides_other_tenants_from_the_application_role(pg_conversations, tenant):
    store = PostgresConversationStore(pg_conversations)
    other = tenant + "-b"
    await store.append(tenant, "u1", "c1", [turn("user", "a")])
    await store.append(other, "u1", "c1", [turn("user", "b")])
    async with await psycopg.AsyncConnection.connect(pg_conversations) as conn:
        assert (await (await conn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).fetchone()) == (False,)
        for table in ("ai_conversations", "ai_conversation_turns"):
            assert (await (await conn.execute(f"SELECT count(*) FROM {table}")).fetchone())[0] == 0
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
            rows = await (await conn.execute(f"SELECT DISTINCT tenant_id FROM {table}")).fetchall()
            assert rows == [(tenant,)]
            await conn.execute("SELECT set_config('aiplane.tenant_id', '', false)")
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            await conn.execute(
                "INSERT INTO ai_conversations (tenant_id, user_id, conversation_id) VALUES (%s, 'u', 'c')", (other,)
            )


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(pg_conversations, tenant):
    async with await psycopg.AsyncConnection.connect(pg_conversations) as conn:
        store = PostgresConversationStore(connection_factory=shared_connection_factory(conn))
        await store.append(tenant, "u1", "c1", [turn("user", "hello")])
        await assert_tenant_backstop(
            conn,
            ["ai_conversations", "ai_conversation_turns"],
            "INSERT INTO ai_conversations (tenant_id, user_id, conversation_id) VALUES ('', 'u', 'c')",
        )
