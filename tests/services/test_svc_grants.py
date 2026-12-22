"""migrate grants each service role what its service needs and nothing more; RLS still binds them."""
from __future__ import annotations

import logging

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import SecretStr

from aiplane.connectors.pgstores import PostgresApprovalStore
from aiplane.services import grants, migrate
from aiplane.services.settings import Settings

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
    with psycopg.connect(pg_admin_conninfo) as admin:
        admin.execute("SELECT pg_advisory_xact_lock(7340211)")  # roles are cluster-wide: parallel runs must not race
        # A server that asks for passwords (docker publishes ports through a non-loopback hop) needs the
        # roles to carry the admin's test password, as pg_app_conninfo does for its role; trust ignores it.
        password = conninfo_to_dict(pg_admin_conninfo).get("password")
        for role in ROLES:
            if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
                admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role)))
            if password:
                admin.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role), sql.Literal(password)))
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
        if role == "aiplane_retrieval":
            assert denied(conn, "SELECT * FROM ai_manifest_approvals")  # it runs no connectors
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
