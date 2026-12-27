"""Least-privilege grants for the service roles, applied by `migrate` after the schemas exist.

Why: migrate creates every table as the owner and the services connect as separate roles
(docs/DECISIONS.md, "Retrieval stays in-process"), so without these grants they get "permission
denied". Row-level security still binds every role here: none of them owns a table.
"""
from __future__ import annotations

import logging

log = logging.getLogger("aiplane.services.migrate")

_READ = ("SELECT",)
_WRITE = ("SELECT", "INSERT", "UPDATE", "DELETE")
_UPSERT = ("SELECT", "INSERT", "UPDATE")

_CHUNKS = ("ai_documents", "ai_sections", "ai_chunks")
_CONNECTOR_TABLES = {
    "ai_connections": _WRITE,
    "ai_connector_audit": ("SELECT", "INSERT"),  # append-only: no UPDATE or DELETE, ever
    "ai_connector_calls": ("SELECT", "INSERT"),  # the call ledger: append-only too
    "ai_manifest_approvals": _READ,  # approving is an admin act (`python -m aiplane.services.approve`)
}

ROLE_GRANTS: dict[str, dict[str, tuple[str, ...]]] = {
    "aiplane_retrieval": {t: _READ for t in _CHUNKS},
    "aiplane_chat": {
        **{t: _READ for t in _CHUNKS},
        "ai_conversations": _UPSERT,
        "ai_conversation_turns": ("SELECT", "INSERT"),
        **_CONNECTOR_TABLES,
    },
    "aiplane_job": {  # the source routes: register, freeze and read; ingest and sync run on the worker
        "ai_sources": _UPSERT,
        "ai_connections": _READ,
        "ai_connector_audit": _CONNECTOR_TABLES["ai_connector_audit"],
        "ai_connector_calls": _CONNECTOR_TABLES["ai_connector_calls"],
        "ai_manifest_approvals": _READ,
        "ai_job_watch": _WRITE,  # records who asked (writes, and purges expired rows)
        "ai_segments": _READ,  # the transcript route
        "ai_excluded_spans": _READ,
        "ai_source_tenants": ("INSERT",),  # put_source records the tenant; the table has no RLS, so no SELECT
    },
    "aiplane_bridge": {"ai_job_watch": _READ},  # the bridge finds who asked after a cache restart
    "aiplane_worker": {
        **{t: _WRITE for t in _CHUNKS},
        "ai_activity_cache": _UPSERT,
        "ai_document_trees": _UPSERT,
        "ai_job_slots": _WRITE,
        "ai_sources": _WRITE,
        "ai_source_items": _WRITE,
        "ai_source_staging": _WRITE,
        "ai_source_tenants": ("SELECT", "INSERT"),  # the orphan sweep lists tenants
        "ai_segments": _READ,
        **_CONNECTOR_TABLES,
        # the scheduled MCP drift check blocks an approval; it cannot create or re-pin one
        "ai_manifest_approvals": ("SELECT", "UPDATE (blocked_at)"),
    },
    # worker-parse runs untrusted-input parsers, so it gets columns, not tables (docs/DECISIONS.md, T53)
    "aiplane_parse": {
        "ai_source_staging": ("SELECT", "UPDATE (tree, reject_reason, status, updated_at)"),
        "ai_sources": ("SELECT (tenant_id, source_id, sync_owner, status)",),
        "ai_document_trees": (
            "SELECT (tenant_id, doc_id, parse_key, parsed_ref)",
            "INSERT (tenant_id, doc_id, tree, parse_key, parsed_ref)",
            "UPDATE (tree, updated_at, parse_key, parsed_ref)",
        ),
    },
}

# Parsing may only move a staged row to parsed; the other roles keep their own rules.
PARSE_POLICY = (
    "CREATE POLICY parse_sets_tree ON ai_source_staging AS RESTRICTIVE FOR UPDATE TO aiplane_parse"
    " USING (status IN ('staged', 'parsed')) WITH CHECK (status = 'parsed')"
)


async def apply_grants(conninfo: str) -> None:
    import psycopg
    from psycopg import sql

    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        cur = await conn.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(ROLE_GRANTS),))
        existing = {row[0] for row in await cur.fetchall()}
        for role, tables in ROLE_GRANTS.items():
            if role not in existing:
                log.warning("role %s does not exist; skipped its grants", role)
                continue
            for table, privileges in tables.items():
                await conn.execute(
                    sql.SQL("GRANT {} ON {} TO {}").format(
                        sql.SQL(", ").join(sql.SQL(p) for p in privileges),
                        sql.Identifier(table), sql.Identifier(role),
                    )
                )
            log.info("granted %s on %d tables", role, len(tables))
        if "aiplane_parse" in existing:
            await conn.execute("DROP POLICY IF EXISTS parse_sets_tree ON ai_source_staging")
            await conn.execute(PARSE_POLICY)
        await conn.commit()
