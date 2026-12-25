"""The same behavioural assertions run against the in-memory and the PostgreSQL implementations,
so they cannot drift. PostgreSQL cases are integration tests and skip when no server is available.
The PostgreSQL role used is an ordinary one, so row-level security is really in force."""
import uuid
from contextlib import asynccontextmanager

import pytest
from connectors_helpers import m365_manifest
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.connectors.calls import CallIntent, CallOutcome, InMemoryCallLedger
from aiplane.connectors.contracts import AuditRecord, Connection
from aiplane.connectors.errors import ManifestChanged, ManifestNotApproved
from aiplane.connectors.harness import InMemoryAuditSink
from aiplane.connectors.pgstores import (
    PostgresApprovalStore,
    PostgresAuditSink,
    PostgresCallLedger,
    PostgresConnectionStore,
    create_schema,
)
from aiplane.connectors.registry import (
    InMemoryApprovalStore,
    InMemoryConnectionStore,
    ManifestRegistry,
)

pytest_plugins = ["support.pg"]


IMPLEMENTATIONS = [
    "memory",
    pytest.param("postgres", marks=pytest.mark.integration),
]


async def postgres_ready(request):
    info = request.getfixturevalue("pg_app_conninfo")
    await create_schema(info)
    return info


@pytest.fixture
async def conninfo(pg_app_conninfo):
    await create_schema(pg_app_conninfo)
    return pg_app_conninfo


@pytest.fixture
def tenants():
    suffix = uuid.uuid4().hex[:8]
    return f"ta-{suffix}", f"tb-{suffix}"


@pytest.fixture(params=IMPLEMENTATIONS)
async def connection_store(request):
    if request.param == "memory":
        return InMemoryConnectionStore()
    return PostgresConnectionStore(await postgres_ready(request))


@pytest.fixture(params=IMPLEMENTATIONS)
async def approval_store(request):
    if request.param == "memory":
        return InMemoryApprovalStore()
    return PostgresApprovalStore(await postgres_ready(request))


@pytest.fixture(params=IMPLEMENTATIONS)
async def audit(request):
    """(sink, read) where read(tenant_id) returns that tenant's records in write order."""
    if request.param == "memory":
        sink = InMemoryAuditSink()

        async def read(tenant_id):
            return [r for r in sink.records if r.tenant_id == tenant_id]

        return sink, read
    sink = PostgresAuditSink(await postgres_ready(request))
    return sink, sink.list


def connection(tenant, cid="c1", **kw):
    return Connection(**{"connection_id": cid, "tenant_id": tenant, "connector": "m365", "version": "1", **kw})


def audit_record(tenant, **kw):
    base = {
        "ts": 1700000000.25, "tenant_id": tenant, "user_id": "u1", "connection_id": "c1", "connector": "m365",
        "operation": "search_files", "kind": "search", "args_hash": "ab" * 32, "outcome": "ok", "detail": "",
        "result_bytes": 120, "duration_ms": 7, "correlation_id": "req-1",
    }
    return AuditRecord(**{**base, **kw})


# ---------------------------------------------------------------- connection store


async def test_connection_roundtrip_update_and_delete(connection_store, tenants):
    ta, _ = tenants
    full = connection(
        ta, enabled=False, allowed_roles=["member", "admin"], secret_ref="vault://t/c1",
        settings={"entra_tenant": "abc", "nested": {"n": 1}},
    )
    await connection_store.put(full)
    assert await connection_store.get(ta, "c1") == full

    updated = full.model_copy(update={"enabled": True, "secret_ref": None, "allowed_roles": []})
    await connection_store.put(updated)
    assert await connection_store.get(ta, "c1") == updated
    assert len(await connection_store.list(ta)) == 1

    await connection_store.delete(ta, "c1")
    await connection_store.delete(ta, "c1")  # deleting a missing row is not an error
    assert await connection_store.get(ta, "c1") is None
    assert await connection_store.list(ta) == []


async def test_connections_are_isolated_by_tenant(connection_store, tenants):
    ta, tb = tenants
    await connection_store.put(connection(ta, "b"))
    await connection_store.put(connection(ta, "a"))
    await connection_store.put(connection(tb, "a", connector="google_workspace"))

    assert sorted(c.connection_id for c in await connection_store.list(ta)) == ["a", "b"]
    assert [c.connector for c in await connection_store.list(tb)] == ["google_workspace"]
    assert await connection_store.get(tb, "b") is None
    await connection_store.delete(tb, "b")  # another tenant's id: no effect
    assert await connection_store.get(ta, "b") is not None


# ---------------------------------------------------------------- manifest approvals


async def test_approvals_survive_restart_and_pin_the_fingerprint(approval_store):
    manifest = m365_manifest()
    first = ManifestRegistry()
    fingerprint = await first.approve_and_save(manifest, "admin@example.com", approval_store)

    restarted = ManifestRegistry()
    restarted.register(manifest)
    with pytest.raises(ManifestNotApproved):
        restarted.get(manifest.name, manifest.version)
    await restarted.load_approvals(approval_store)
    assert restarted.get(manifest.name, manifest.version) == manifest
    assert restarted.approved_by(manifest.name, manifest.version) == "admin@example.com"
    assert restarted.approvals() == {(manifest.name, manifest.version): fingerprint}

    drifted = ManifestRegistry()
    drifted.register(manifest.model_copy(update={"rate_limit_per_minute": manifest.rate_limit_per_minute + 1}))
    await drifted.load_approvals(approval_store)
    with pytest.raises(ManifestChanged):
        drifted.get(manifest.name, manifest.version)


async def test_reapproval_replaces_the_pinned_fingerprint(approval_store):
    manifest = m365_manifest()
    changed = manifest.model_copy(update={"rate_limit_per_minute": manifest.rate_limit_per_minute + 1})
    registry = ManifestRegistry()
    old = await registry.approve_and_save(manifest, "first", approval_store)
    new = await registry.approve_and_save(changed, "second", approval_store)
    assert old != new

    assert await approval_store.load() == {(manifest.name, manifest.version): (new, "second")}


async def test_a_deleted_approval_is_gone_after_the_registry_reloads(approval_store):
    manifest = m365_manifest()
    registry = ManifestRegistry()
    registry.register(manifest)
    await registry.approve_and_save(manifest, "admin", approval_store)
    await registry.load_approvals(approval_store)
    assert registry.get(manifest.name, manifest.version) == manifest

    await approval_store.delete(manifest.name, manifest.version)
    await approval_store.delete(manifest.name, manifest.version)  # deleting again is not an error
    await registry.load_approvals(approval_store)
    with pytest.raises(ManifestNotApproved):
        registry.get(manifest.name, manifest.version)


async def test_a_block_hides_the_approval_until_it_is_saved_again(approval_store):
    key = (f"blk-{uuid.uuid4().hex[:8]}", "1")
    await approval_store.save(*key, "old", "admin")
    assert not await approval_store.block(*key, "another")  # a newer approval is never blocked
    assert key in await approval_store.load()

    assert await approval_store.block(*key, "old")
    assert not await approval_store.block(*key, "old")
    assert key not in await approval_store.load()

    await approval_store.save(*key, "old", "admin")
    assert (await approval_store.load())[key] == ("old", "admin")

    await approval_store.block(*key, "old")
    assert await approval_store.delete(*key)  # a blocked approval can still be revoked
    assert not await approval_store.delete(*key)


# ---------------------------------------------------------------- audit


async def test_audit_keeps_every_field_in_write_order_per_tenant(audit, tenants):
    sink, read = audit
    ta, tb = tenants
    first = audit_record(ta)
    second = audit_record(ta, outcome="denied", detail="role_denied", connection_id=None, kind=None, ts=1700000001.5, correlation_id=None)
    await sink.record(first)
    await sink.record(audit_record(tb, user_id="other"))
    await sink.record(second)

    assert await read(ta) == [first, second]
    assert [r.user_id for r in await read(tb)] == ["other"]


# ---------------------------------------------------------------- PostgreSQL only


@pytest.fixture
async def raw(conninfo):
    import psycopg

    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        yield conn


async def as_tenant(conn, tenant):
    await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))


@pytest.mark.integration
async def test_rls_hides_other_tenants_rows_from_the_application_role(raw, conninfo, tenants):
    ta, tb = tenants
    connections = PostgresConnectionStore(conninfo)
    sink = PostgresAuditSink(conninfo)
    await connections.put(connection(ta, "a-only"))
    await connections.put(connection(tb, "b-only"))
    await sink.record(audit_record(ta))
    await sink.record(audit_record(tb))

    role = (await (await raw.execute(
        "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user")).fetchone())
    assert role == (False, False)
    for table in ("ai_connections", "ai_connector_audit"):
        assert (await (await raw.execute(f"SELECT count(*) FROM {table}")).fetchone())[0] == 0  # no tenant set
    await as_tenant(raw, ta)
    seen = await (await raw.execute("SELECT DISTINCT tenant_id FROM ai_connections")).fetchall()
    assert seen == [(ta,)]
    seen = await (await raw.execute("SELECT DISTINCT tenant_id FROM ai_connector_audit")).fetchall()
    assert seen == [(ta,)]

    import psycopg

    with pytest.raises(psycopg.errors.InsufficientPrivilege):  # WITH CHECK refuses a foreign tenant_id
        await raw.execute(
            "INSERT INTO ai_connections (tenant_id, connection_id, connector, version) VALUES (%s,'x','m','1')",
            (tb,),
        )


@pytest.mark.integration
async def test_audit_rows_cannot_be_changed_or_removed(raw, conninfo, tenants):
    ta, _ = tenants
    await PostgresAuditSink(conninfo).record(audit_record(ta))
    await as_tenant(raw, ta)

    updated = await raw.execute("UPDATE ai_connector_audit SET outcome = 'ok', detail = 'edited'")
    deleted = await raw.execute("DELETE FROM ai_connector_audit")
    assert (updated.rowcount, deleted.rowcount) == (0, 0)
    assert [r.detail for r in await PostgresAuditSink(conninfo).list(ta)] == [""]


@pytest.mark.integration
async def test_service_role_with_insert_and_select_only_is_denied_update_and_delete(
    pg_admin_conninfo, conninfo, tenants
):
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict, make_conninfo

    ta, _ = tenants
    role = f"svc_{uuid.uuid4().hex[:8]}"
    db = psycopg.conninfo.conninfo_to_dict(conninfo)["dbname"]
    async with await psycopg.AsyncConnection.connect(make_conninfo(pg_admin_conninfo, dbname=db), autocommit=True) as admin:
        password = conninfo_to_dict(conninfo).get("password")
        await admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(role), sql.Literal(password)))
        await admin.execute(f"GRANT INSERT, SELECT ON ai_connector_audit TO {role}")
        await admin.execute(f"GRANT USAGE ON SEQUENCE ai_connector_audit_id_seq TO {role}")
    service = PostgresAuditSink(make_conninfo(conninfo, user=role))
    await service.record(audit_record(ta))
    assert len(await service.list(ta)) == 1

    async with await psycopg.AsyncConnection.connect(make_conninfo(conninfo, user=role)) as conn:
        for statement in ("UPDATE ai_connector_audit SET detail = 'x'", "DELETE FROM ai_connector_audit"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                await conn.execute(statement)
            await conn.rollback()


@pytest.mark.integration
async def test_no_table_has_a_column_that_could_hold_a_secret(raw):
    cur = await raw.execute(
        "SELECT table_name, column_name FROM information_schema.columns"
        " WHERE table_name IN ('ai_connections', 'ai_manifest_approvals', 'ai_connector_audit')"
    )
    columns = {f"{t}.{c}" for t, c in await cur.fetchall()}
    assert "ai_connections.secret_ref" in columns
    assert not [c for c in columns if any(w in c for w in ("token", "password", "secret_value", "body"))]
    assert {c for c in columns if c.startswith("ai_connector_audit.")} == {
        f"ai_connector_audit.{name}" for name in {"id", *AuditRecord.model_fields}
    }


@pytest.mark.integration
async def test_stores_accept_an_injected_connection_factory(conninfo, tenants):
    import psycopg

    ta, _ = tenants
    opened = []

    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(conninfo) as conn:
            opened.append(conn)
            yield conn

    store = PostgresConnectionStore(connection_factory=factory)
    await store.put(connection(ta))
    assert (await store.get(ta, "c1")).connector == "m365"
    assert len(opened) == 2
    with pytest.raises(ValueError):
        PostgresConnectionStore()


@pytest.mark.integration
async def test_schema_creation_is_idempotent(conninfo):
    await create_schema(conninfo)
    await create_schema(conninfo)


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(conninfo, tenants):
    import psycopg

    ta, _ = tenants
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        factory = shared_connection_factory(conn)
        await PostgresConnectionStore(connection_factory=factory).put(connection(ta))
        await PostgresAuditSink(connection_factory=factory).record(audit_record(ta))
        await assert_tenant_backstop(
            conn,
            ["ai_connections", "ai_connector_audit"],
            "INSERT INTO ai_connections (tenant_id, connection_id, connector, version) VALUES ('', 'x', 'm', '1')",
        )
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            await conn.execute(
                "INSERT INTO ai_connector_audit (tenant_id, ts, user_id, connector, operation, args_hash, outcome)"
                " VALUES ('', 0, 'u', 'c', 'o', 'h', 'ok')"
            )


@pytest.mark.integration
async def test_schema_upgrades_a_database_created_with_the_old_policies(conninfo, tenants):
    import psycopg

    ta, _ = tenants
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
        await conn.execute("ALTER TABLE ai_connections DROP CONSTRAINT ai_connections_tenant_nonempty")
        await conn.execute("DROP POLICY tenant_isolation ON ai_connections")
        await conn.execute(
            "CREATE POLICY tenant_isolation ON ai_connections"
            " USING (tenant_id = current_setting('aiplane.tenant_id', true))"
        )
        await conn.execute("SELECT set_config('aiplane.tenant_id', '', false)")
        await conn.execute("INSERT INTO ai_connections (tenant_id, connection_id, connector, version) VALUES ('', 'x', 'm', '1')")
        assert (await (await conn.execute("SELECT count(*) FROM ai_connections")).fetchone())[0] == 1  # the hole
        await conn.execute("DELETE FROM ai_connections")

        await create_schema(conninfo)
        await create_schema(conninfo)
        assert (await (await conn.execute("SELECT count(*) FROM pg_constraint WHERE conname = 'ai_connections_tenant_nonempty'")).fetchone())[0] == 1
        await PostgresConnectionStore(conninfo).put(connection(ta))
        assert (await (await conn.execute("SELECT count(*) FROM ai_connections")).fetchone())[0] == 0


@pytest.mark.integration
async def test_audit_table_cannot_be_truncated(raw, conninfo, tenants):
    import psycopg

    ta, _ = tenants
    await PostgresAuditSink(conninfo).record(audit_record(ta))
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        await raw.execute("TRUNCATE ai_connector_audit")
    await raw.rollback()
    assert len(await PostgresAuditSink(conninfo).list(ta)) == 1


# ---------------------------------------------------------------- call ledger


@pytest.fixture(params=IMPLEMENTATIONS)
async def ledger(request):
    if request.param == "memory":
        return InMemoryCallLedger()
    return PostgresCallLedger(await postgres_ready(request))


def call_pair(tenant, call_id, ts=100.0):
    intent = CallIntent(call_id=call_id, ts=ts, tenant_id=tenant, user_id="u", connection_id="c1",
                        connector="m365", operation="search_files", kind="search", correlation_id="r1")
    return intent, CallOutcome(call_id=call_id, ts=ts + 1, tenant_id=tenant, outcome="ok", result_bytes=5)


async def test_ledger_stale_intents_and_idempotent_outcome(ledger, tenants):
    ta, tb = tenants
    (ia, oa), (ib, _) = call_pair(ta, "a"), call_pair(tb, "b", ts=50.0)
    for i in (ia, ib):
        await ledger.intent(i)
    assert {c for _, c, _ in await ledger.stale_intents(1e9)} >= {"a", "b"}
    await ledger.outcome(oa)
    await ledger.outcome(oa)  # replay after a crash: no error, no second row
    stale = [row for row in await ledger.stale_intents(1e9) if row[0] in tenants]
    assert stale == [(tb, "b", 50.0)]
    assert await ledger.stale_intents(10.0) == [] or all(t not in tenants for t, _, _ in await ledger.stale_intents(10.0))


@pytest.mark.integration
async def test_postgres_ledger_rows_are_tenant_scoped(conninfo, tenants):
    ta, tb = tenants
    pg = PostgresCallLedger(conninfo)
    intent, outcome = call_pair(ta, "x")
    await pg.intent(intent)
    await pg.outcome(outcome)
    await pg.outcome(outcome)
    assert await pg.rows(ta) == [("x", "intent"), ("x", "outcome")] and await pg.rows(tb) == []
