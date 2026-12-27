"""migrate grants each service role what its service needs and nothing more; RLS still binds them."""
from __future__ import annotations

import logging

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import SecretStr
from support.pg import ensure_login_roles

from aiplane.connectors.pgstores import PostgresApprovalStore
from aiplane.core.models import Block, DocumentTree, Section
from aiplane.genflow.pgstore import PostgresTreeStore
from aiplane.retrieval.sources.pgstore import PostgresSourceStore, PostgresStagingStore
from aiplane.retrieval.sources.staging_blobs import (
    BlobStagingStore,
    InMemoryStagingBlobs,
    staging_key,
)
from aiplane.services import grants, migrate
from aiplane.services.settings import Settings
from aiplane.wiring import SyncStagingAdapter

pytest_plugins = ["support.pg"]
pytestmark = pytest.mark.integration

ROLES = tuple(grants.ROLE_GRANTS)
CHUNK = (
    "INSERT INTO ai_documents (tenant_id, doc_id, title) VALUES ('t1', 'd1', 'T')",
    ("INSERT INTO ai_chunks (tenant_id, doc_id, chunk_id, section_id, ord, text, content_hash)"
    " VALUES ('t1', 'd1', 'c1', 's1', 0, 'x', 'h')"),
)
AUDIT = (
    "INSERT INTO ai_connector_audit (tenant_id, ts, user_id, connector, operation, args_hash, outcome)"
    " VALUES ('t1', 1.0, 'u', 'conn', 'op', 'h', 'ok')"
)


@pytest.fixture(scope="module")
def database(pg_admin_conninfo, pg_app_conninfo, request):
    ensure_login_roles(pg_admin_conninfo, ROLES)
    import asyncio

    asyncio.run(migrate.run(Settings(pg_migrate_url=SecretStr(pg_app_conninfo), embedding_dim=4)))
    with psycopg.connect(pg_app_conninfo) as owner, owner.transaction():
        owner.execute("SELECT set_config('aiplane.tenant_id', 't1', true)")
        for statement in (*CHUNK, AUDIT):
            owner.execute(statement)
        owner.execute(
            "INSERT INTO ai_manifest_approvals (name, version, fingerprint, approved_by) VALUES ('m', '1', 'f', 'a')"
        )
    return pg_app_conninfo


def connect_as(database: str, role: str, tenant: str | None = "t1") -> psycopg.Connection:
    conn = psycopg.connect(make_conninfo(database, user=role), autocommit=True)
    if tenant is not None:
        conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
    return conn


def denied(conn: psycopg.Connection, statement: str) -> bool:
    try:
        conn.execute(statement)
    except psycopg.errors.InsufficientPrivilege:
        return True
    return False


@pytest.mark.parametrize("role", ["aiplane_chat", "aiplane_worker"])
def test_service_roles_append_and_read_audit_but_cannot_change_it(database, role):
    with connect_as(database, role) as conn:
        conn.execute(AUDIT)
        assert conn.execute("SELECT count(*) FROM ai_connector_audit").fetchone()[0] >= 2
        assert denied(conn, "UPDATE ai_connector_audit SET outcome = 'x'")
        assert denied(conn, "DELETE FROM ai_connector_audit")
        assert denied(conn, "TRUNCATE ai_connector_audit")


@pytest.mark.parametrize("role", ROLES)
def test_data_plane_roles_read_approvals_and_cannot_write_them(database, role):
    with connect_as(database, role, tenant=None) as conn:
        if role in ("aiplane_retrieval", "aiplane_parse"):
            assert denied(conn, "SELECT * FROM ai_manifest_approvals")  # they run no connectors
            return
        assert conn.execute("SELECT name FROM ai_manifest_approvals").fetchall() == [("m",)]
        for write in (
            "INSERT INTO ai_manifest_approvals (name, version, fingerprint, approved_by) VALUES ('n', '1', 'f', 'a')",
            "UPDATE ai_manifest_approvals SET fingerprint = 'evil'",
            "DELETE FROM ai_manifest_approvals",
        ):
            assert denied(conn, write)


async def test_only_the_worker_role_can_block_an_approval_and_it_changes_nothing_else(database):
    with connect_as(database, "aiplane_chat", tenant=None) as chat, connect_as(database, "aiplane_job", tenant=None) as job:
        for conn in (chat, job):
            assert denied(conn, "UPDATE ai_manifest_approvals SET blocked_at = now()")
    store = PostgresApprovalStore(make_conninfo(database, user="aiplane_worker"))
    assert await store.block("m", "1", "f")
    assert await store.load() == {}
    with connect_as(database, "aiplane_worker", tenant=None) as conn:
        assert denied(conn, "UPDATE ai_manifest_approvals SET blocked_at = NULL, fingerprint = 'evil'")
        assert denied(conn, "UPDATE ai_manifest_approvals SET approved_by = 'evil'")


def test_retrieval_role_reads_chunks_and_nothing_else(database):
    with connect_as(database, "aiplane_retrieval") as conn:
        assert conn.execute("SELECT chunk_id FROM ai_chunks").fetchall() == [("c1",)]
        assert denied(conn, "DELETE FROM ai_chunks")
        assert denied(conn, "SELECT * FROM ai_conversations")
        assert denied(conn, "SELECT * FROM ai_connections")


def test_chat_role_reads_chunks_and_writes_conversations_and_connections(database):
    with connect_as(database, "aiplane_chat") as conn:
        assert conn.execute("SELECT chunk_id FROM ai_chunks").fetchall() == [("c1",)]
        assert denied(conn, CHUNK[1].replace("'c1'", "'c2'"))
        conn.execute("INSERT INTO ai_conversations (tenant_id, user_id, conversation_id) VALUES ('t1', 'u', 'cv')")
        conn.execute("UPDATE ai_conversations SET summary = 's'")
        conn.execute(
            "INSERT INTO ai_conversation_turns (tenant_id, user_id, conversation_id, ord, role, content)"
            " VALUES ('t1', 'u', 'cv', 0, 'user', 'hi')"
        )
        conn.execute("INSERT INTO ai_connections (tenant_id, connection_id, connector, version) VALUES ('t1', 'k', 'c', '1')")
        conn.execute("DELETE FROM ai_connections")
        assert denied(conn, "SELECT * FROM ai_activity_cache")
        assert denied(conn, "SELECT * FROM ai_document_trees")
        assert denied(conn, "SELECT * FROM ai_job_slots")


def test_worker_role_writes_chunks_cache_trees_and_sources_and_reads_segments(database):
    with connect_as(database, "aiplane_worker") as conn:
        conn.execute("DELETE FROM ai_chunks")
        conn.execute(CHUNK[1])
        conn.execute("INSERT INTO ai_activity_cache (key, tenant_id, value) VALUES ('k', 't1', '{}')")
        conn.execute("UPDATE ai_activity_cache SET value = '{\"a\": 1}'")
        conn.execute("INSERT INTO ai_document_trees (tenant_id, doc_id, tree) VALUES ('t1', 'd1', '{}')")
        conn.execute("INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by) VALUES ('t1', 's', '{}', 'u')")
        conn.execute("DELETE FROM ai_sources")
        conn.execute(
            "INSERT INTO ai_job_slots (tenant_id, workflow_id, state, queued_at, seen_at)"
            " VALUES ('t1', 'w', 'waiting', now(), now())"
        )
        conn.execute("UPDATE ai_job_slots SET state = 'running'")
        conn.execute("DELETE FROM ai_job_slots")
        assert conn.execute("SELECT count(*) FROM ai_segments").fetchone()[0] == 0
        assert denied(conn, "DELETE FROM ai_segments")
        assert denied(conn, "SELECT * FROM ai_conversations")


@pytest.mark.parametrize(
    ("role", "table"),
    [
        ("aiplane_retrieval", "ai_chunks"),
        ("aiplane_chat", "ai_chunks"),
        ("aiplane_worker", "ai_chunks"),
        ("aiplane_job", "ai_connector_audit"),  # the job role has no grant on chunks
    ],
)
def test_row_level_security_still_binds_the_granted_roles(database, role, table):
    count = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
    with connect_as(database, role) as own_tenant:
        assert own_tenant.execute(count).fetchone()[0] > 0
    with connect_as(database, role, tenant="t2") as other_tenant:
        assert other_tenant.execute(count).fetchone()[0] == 0
    with connect_as(database, role, tenant=None) as no_tenant:
        assert no_tenant.execute(count).fetchone()[0] == 0


def test_rls_refuses_a_write_into_another_tenant_even_with_the_privilege(database):
    with connect_as(database, "aiplane_worker", tenant="t2") as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute(CHUNK[0])
    with connect_as(database, "aiplane_chat", tenant="t2") as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute(AUDIT)  # audit row for t1 under tenant t2


async def test_a_role_that_does_not_exist_is_skipped_and_logged(database, monkeypatch, caplog):
    monkeypatch.setitem(grants.ROLE_GRANTS, "aiplane_absent_role", {"ai_chunks": ("SELECT",)})
    with caplog.at_level(logging.WARNING, logger="aiplane.services.migrate"):
        await grants.apply_grants(database)
    assert "aiplane_absent_role does not exist" in caplog.text


def test_job_role_registers_sources_and_appends_audit_and_nothing_else(database):
    with connect_as(database, "aiplane_job") as conn:
        conn.execute("INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by) VALUES ('t1', 'j', '{}', 'u')")
        conn.execute("UPDATE ai_sources SET frozen_at = 1 WHERE source_id = 'j'")
        conn.execute("SELECT * FROM ai_connections")
        conn.execute(AUDIT)
        assert denied(conn, "DELETE FROM ai_sources")
        assert denied(conn, "DELETE FROM ai_connections")
        assert denied(conn, "UPDATE ai_connector_audit SET outcome = 'x'")
        assert denied(conn, "SELECT * FROM ai_chunks")
        assert denied(conn, "SELECT * FROM ai_source_items")


def test_job_role_reads_the_transcript_tables_and_cannot_change_them(database):
    assert grants.ROLE_GRANTS["aiplane_job"]["ai_segments"] == grants.ROLE_GRANTS["aiplane_job"]["ai_excluded_spans"] == ("SELECT",)
    with connect_as(database, "aiplane_job") as conn:
        for table in ("ai_segments", "ai_excluded_spans"):
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
            assert denied(conn, f"DELETE FROM {table}")
            assert denied(conn, f"UPDATE {table} SET tenant_id = 't1'")


# ---------------------------------------------------------------- aiplane_parse (T53)

PARSE_TABLES = {"ai_source_staging", "ai_sources", "ai_document_trees"}
OWNER = "run-1"
STAGING_ROWS = (
    "INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by, sync_owner) VALUES ('t1', 'src', '{}', 'u', 'run-1')",
    ("INSERT INTO ai_sources (tenant_id, source_id, ref, registered_by, sync_owner, status)"
     " VALUES ('t1', 'gone', '{}', 'u', 'run-1', 'removing')"),
    ("INSERT INTO ai_source_staging (tenant_id, source_id, item_key, action, status, updated_at)"
     " VALUES ('t1', 'src', 'a', 'index', 'staged', 1), ('t1', 'src', 'b', 'index', 'indexing', 1),"
     " ('t1', 'src', 'c', 'index', 'staged', 1), ('t1', 'src', 'd', 'index', 'staged', 1),"
     " ('t1', 'gone', 'a', 'index', 'staged', 1)"),
)


@pytest.fixture(scope="module")
def parse_world(database):
    with psycopg.connect(database) as owner, owner.transaction():
        owner.execute("SELECT set_config('aiplane.tenant_id', 't1', true)")
        for statement in STAGING_ROWS:
            owner.execute(statement)
    return database


def parse_tree(tenant: str = "t1", doc_id: str = "d1") -> DocumentTree:
    return DocumentTree(
        tenant_id=tenant, doc_id=doc_id, title="T",
        sections=[Section(section_id="s0", title="S", level=1, blocks=[Block(block_id="b0", text="body")])],
    )


def test_parse_role_reaches_no_table_outside_its_three(parse_world):
    with connect_as(parse_world, "aiplane_parse") as conn:
        tables = [r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")]
        assert PARSE_TABLES < set(tables)
        for table in set(tables) - PARSE_TABLES:
            assert denied(conn, f'SELECT * FROM "{table}"'), table
            assert denied(conn, f'INSERT INTO "{table}" DEFAULT VALUES'), table


def test_parse_role_does_what_parsing_needs(parse_world):
    with connect_as(parse_world, "aiplane_parse") as conn:
        assert conn.execute("SELECT count(*) FROM ai_source_staging").fetchone()[0] == 5
        assert conn.execute("SELECT sync_owner FROM ai_sources WHERE source_id = 'src'").fetchone() == ("run-1",)
        conn.execute(
            "UPDATE ai_source_staging SET tree = '{}', reject_reason = '', status = 'parsed', updated_at = 2"
            " WHERE item_key = 'c' AND source_id = 'src'"
        )
        conn.execute(
            "INSERT INTO ai_document_trees (tenant_id, doc_id, tree, parse_key, parsed_ref) VALUES ('t1', 'p', '{}', 'k', '{}')"
        )
        conn.execute("SELECT parse_key, parsed_ref FROM ai_document_trees")
        conn.execute("UPDATE ai_document_trees SET tree = '{}', updated_at = now(), parse_key = 'k2', parsed_ref = '{}'")


def test_parse_role_column_limits(parse_world):
    with connect_as(parse_world, "aiplane_parse") as conn:
        for statement in (
            "SELECT tree FROM ai_document_trees",
            "SELECT * FROM ai_document_trees",
            "SELECT ref FROM ai_sources",
            "SELECT source_id FROM ai_sources FOR SHARE",
            "UPDATE ai_sources SET sync_owner = 'x'",
            ("INSERT INTO ai_source_staging (tenant_id, source_id, item_key, action, status, updated_at)"
             " VALUES ('t1', 'src', 'z', 'index', 'staged', 1)"),
            "DELETE FROM ai_source_staging",
            "UPDATE ai_source_staging SET doc_id = 'x'",
            "UPDATE ai_source_staging SET data_key = 'x'",
            "UPDATE ai_document_trees SET doc_id = 'x'",
            "DELETE FROM ai_document_trees",
        ):
            assert denied(conn, statement), statement


def test_parse_role_can_only_set_a_staged_row_to_parsed(parse_world):
    with connect_as(parse_world, "aiplane_parse") as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("UPDATE ai_source_staging SET status = 'done' WHERE item_key = 'a' AND source_id = 'src'")
        cur = conn.execute("UPDATE ai_source_staging SET tree = '{}' , status = 'parsed' WHERE item_key = 'b'")
        assert cur.rowcount == 0  # 'indexing' is past the parse step


def test_parse_role_rls_binds(parse_world):
    for tenant in ("t2", None):
        with connect_as(parse_world, "aiplane_parse", tenant=tenant) as conn:
            assert conn.execute("SELECT count(*) FROM ai_source_staging").fetchone()[0] == 0
            assert conn.execute("SELECT count(*) FROM ai_sources").fetchone()[0] == 0
            assert conn.execute("UPDATE ai_source_staging SET status = 'parsed'").rowcount == 0
    with connect_as(parse_world, "aiplane_parse", tenant="t2") as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
        conn.execute("INSERT INTO ai_document_trees (tenant_id, doc_id, tree) VALUES ('t1', 'x', '{}')")


async def test_store_level_parse_as_the_parse_role(parse_world):
    url = make_conninfo(parse_world, user="aiplane_parse")
    store = PostgresStagingStore(url)
    assert await store.set_tree("t1", "src", OWNER, "a", {"title": "x"}, "") is True
    assert await store.set_tree("t1", "src", "someone-else", "a", {}, "") is False
    assert await store.set_tree("t1", "gone", OWNER, "a", {}, "") is False  # source is being removed
    blobs = InMemoryStagingBlobs()
    adapter = SyncStagingAdapter(BlobStagingStore(store, blobs))
    with psycopg.connect(parse_world) as owner, owner.transaction():  # the owner stages bytes for item 'd'
        owner.execute("SELECT set_config('aiplane.tenant_id', 't1', true)")
        owner.execute("UPDATE ai_source_staging SET data_key = %s, filename = 'f.txt' WHERE item_key = 'd'",
                      (staging_key("t1", "src", OWNER, "d"),))
    blobs.objects[staging_key("t1", "src", OWNER, "d")] = b"hello"
    blob = await adapter.blob("t1", "src", "d", OWNER)
    assert blob is not None and blob.data == b"hello"

    trees = PostgresTreeStore(url)
    tree = parse_tree()
    await trees.put("t1", "d9", tree, parse_key="k1", parsed_ref={"doc_id": "d9"})
    assert await trees.parsed_ref("t1", "d9", "k1") == {"doc_id": "d9"}
    assert await trees.parsed_ref("t1", "d9", "other") is None
    await trees.put("t1", "d9", tree, parse_key="k2", parsed_ref={"doc_id": "d9", "v": 2})  # the upsert
    assert await trees.parsed_ref("t1", "d9", "k2") == {"doc_id": "d9", "v": 2}


async def test_source_tenants_are_written_by_job_and_worker_and_listed_by_worker(database):
    from aiplane.retrieval.sources.models import RegisteredSource, SourceRef

    src = RegisteredSource(source_id="s-tenants", tenant_id="t-grants", registered_by="u",
                           ref=SourceRef(kind="link", uri="https://example.test/x"))
    await PostgresSourceStore(make_conninfo(database, user="aiplane_job")).put_source(src)
    worker = PostgresSourceStore(make_conninfo(database, user="aiplane_worker"))
    assert await worker.update_source(src.model_copy(update={"status": "degraded"})) is True
    assert "t-grants" in await worker.list_tenants()


@pytest.mark.parametrize("role", ["aiplane_job", "aiplane_retrieval", "aiplane_chat", "aiplane_parse"])
def test_only_the_worker_may_list_source_tenants(database, role):
    with connect_as(database, role) as conn:
        assert denied(conn, "SELECT tenant_id FROM ai_source_tenants")


def test_job_may_insert_but_not_update_or_delete_source_tenants(database):
    with connect_as(database, "aiplane_job") as conn:
        conn.execute("INSERT INTO ai_source_tenants (tenant_id) VALUES ('t-job') ON CONFLICT DO NOTHING")
        assert denied(conn, "UPDATE ai_source_tenants SET tenant_id = 'x'")
        assert denied(conn, "DELETE FROM ai_source_tenants")


async def test_job_watch_is_written_by_the_job_role_and_read_by_the_bridge_role_within_a_tenant(database):
    from psycopg_pool import AsyncConnectionPool

    from aiplane.core.models import Identity
    from aiplane.services.jobwatch_pg import PostgresJobWatch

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
