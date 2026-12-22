"""PostgreSQL staging store: tenant isolation by row-level security and the conditional writes.
Integration tests: they skip without a server. The role is an ordinary one, so RLS really applies."""
import uuid

import pytest
from src_world import FOLDER_URL
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.retrieval.sources import SourceRef
from aiplane.retrieval.sources.models import RegisteredSource
from aiplane.retrieval.sources.pgstore import PostgresStagingStore
from aiplane.retrieval.sources.staging import StagingRow

pytest_plugins = ["support.pg"]
pytestmark = pytest.mark.integration


@pytest.fixture
async def store(pg_app_conninfo):
    s = PostgresStagingStore(pg_app_conninfo)
    await s.create_schema()
    return s


async def source(store, tenant, sid="s1"):
    ref = SourceRef(kind="link", uri=FOLDER_URL, connection_id="c")
    await store.put_source(RegisteredSource(source_id=sid, tenant_id=tenant, ref=ref, registered_by="u"))


def row(key, **kw):
    return StagingRow(item_key=key, action="index", doc_id=f"doc-{key}", updated_at=100.0, **kw)


async def test_tenants_cannot_see_or_change_each_others_rows(store):
    suffix = uuid.uuid4().hex[:8]
    ta, tb = f"ta-{suffix}", f"tb-{suffix}"
    for t in (ta, tb):
        await source(store, t)
    assert await store.begin(ta, "s1", "run", "c1", [row("k1", data=b"secret")], 100.0) == []
    assert await store.get(tb, "s1", "run", "k1") is None
    assert await store.page(tb, "s1", "run", None, 10) == []
    assert await store.doc_ids(tb, "s1") == []
    assert not await store.put(tb, "s1", "run", row("k1", status="done"))
    assert await store.begin(tb, "s1", "run", None, [], 100.0) == []  # tb's own plan removes only tb's rows
    got = await store.get(ta, "s1", "run", "k1")
    assert got.data == b"secret" and got.status == "planned"


async def test_a_pooled_connection_without_a_tenant_sees_and_writes_nothing(pg_app_conninfo):
    import psycopg

    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        s = PostgresStagingStore(connection_factory=shared_connection_factory(conn))
        await s.create_schema()
        await conn.commit()
        await source(s, "t-backstop")
        await s.begin("t-backstop", "s1", "run", None, [row("k")], 1.0)
        await assert_tenant_backstop(
            conn, ["ai_source_staging"],
            "INSERT INTO ai_source_staging (tenant_id, source_id, item_key, action, status, updated_at)"
            " VALUES ('', 's', 'k', 'index', 'planned', 0)",
        )


async def test_writes_need_the_owner_and_a_source_that_is_not_being_removed(store):
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    await source(store, tenant)
    assert await store.begin(tenant, "s1", "a", "c9", [row("k1"), row("k2")], 100.0) == []
    staged = row("k1", status="staged", data=b"x", acl=["g:a"])
    assert not await store.put(tenant, "s1", "b", staged)  # not the owner
    assert await store.get(tenant, "s1", "b", "k1") is None
    assert await store.put(tenant, "s1", "a", staged)
    assert await store.set_tree(tenant, "s1", "a", "k1", {"t": 1}, "")
    assert not await store.set_tree(tenant, "s1", "a", "k2", {"t": 1}, "")  # k2 was never staged
    assert (await store.get(tenant, "s1", "a", "k1")).tree == {"t": 1}

    await store.begin(tenant, "s1", "b", "c10", [row("k1")], 101.0)  # takeover
    assert not await store.put(tenant, "s1", "a", staged)
    assert await store.summary(tenant, "s1", "a") is None
    assert (await store.summary(tenant, "s1", "b")).cursor == "c10"

    await store.mark_removing(tenant, "s1")
    assert not await store.put(tenant, "s1", "b", staged)
    assert not await store.set_tree(tenant, "s1", "b", "k1", None, "limit")
    assert await store.begin(tenant, "s1", "c", None, [row("k1")], 102.0) is None
    assert await store.doc_ids(tenant, "s1") == ["doc-k1"]
    await store.drop(tenant, "s1")
    assert await store.doc_ids(tenant, "s1") == []


async def test_clear_ends_the_run_only_for_its_owner(store):
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    await source(store, tenant)
    await store.begin(tenant, "s1", "a", "c9", [row("k1", status="indexing")], 100.0)
    await store.clear(tenant, "s1", "b")
    assert await store.get(tenant, "s1", "a", "k1") is not None
    await store.clear(tenant, "s1", "a")
    assert await store.doc_ids(tenant, "s1") == []
    ended = await store.summary(tenant, "s1", "a")  # the owner stays, so a repeated end is told from a takeover
    assert ended.done and ended.cursor is None and ended.counts == {}
    assert await store.summary(tenant, "s1", "b") is None


async def test_item_and_source_writes_can_be_gated_on_the_run_owner(store):
    from aiplane.retrieval.sources.models import SourceItem
    from aiplane.retrieval.sources.registry import ItemState

    tenant = f"t-{uuid.uuid4().hex[:8]}"
    await source(store, tenant)
    await store.begin(tenant, "s1", "a", "c1", [row("k1")], 100.0)
    state = ItemState(item_key="k1", doc_id="d", item=SourceItem(item_key="k1", name="n", source_id="s1"))
    assert not await store.put_item(tenant, "s1", state, "b")
    assert await store.put_item(tenant, "s1", state, "a")
    got = await store.get_source(tenant, "s1")
    assert not await store.update_source(got, "b")
    assert await store.update_source(got, "a")


async def test_a_plan_sweeps_only_whole_stale_runs_of_other_sources(store):
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    for sid in ("s1", "s2", "s3"):
        await source(store, tenant, sid)
    week = 7 * 24 * 3600.0
    old, new = StagingRow(item_key="o", action="index", updated_at=10.0), StagingRow(item_key="n", action="index", updated_at=week)
    await store.begin(tenant, "s2", "r2", "c2", [old, new], 100.0)  # one old row, one fresh row: kept whole
    await store.begin(tenant, "s3", "r3", "c3", [old], 100.0)  # only old rows: swept
    await store.begin(tenant, "s1", "r1", "c1", [], week + 100.0)
    assert [p.item_key for p in await store.page(tenant, "s2", "r2", None, 10)] == ["n", "o"]
    assert await store.summary(tenant, "s3", "r3") is None  # swept, owner released


async def test_with_blobs_the_row_holds_the_key_and_no_bytes_and_an_old_inline_row_still_reads(store, pg_app_conninfo):
    import psycopg

    from aiplane.retrieval.sources.staging_blobs import (
        BlobStagingStore,
        InMemoryStagingBlobs,
    )

    tenant = f"t-{uuid.uuid4().hex[:8]}"
    await source(store, tenant)
    blobs = InMemoryStagingBlobs()
    wrapped = BlobStagingStore(store, blobs)
    await wrapped.begin(tenant, "s1", "a", None, [row("k1"), row("old", status="staged", data=b"inline")], 100.0)
    assert await wrapped.put(tenant, "s1", "a", row("k1", status="staged", data=b"payload"))
    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn, conn.transaction():
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
        cur = await conn.execute("SELECT item_key, data, data_key FROM ai_source_staging ORDER BY item_key")
        rows = {r[0]: (r[1], r[2]) for r in await cur.fetchall()}
    assert rows["k1"][0] is None and rows["k1"][1] in blobs.objects
    assert rows["old"] == (b"inline", "")
    assert (await wrapped.get(tenant, "s1", "a", "k1")).data == b"payload"
    assert (await wrapped.get(tenant, "s1", "a", "old")).data == b"inline"
    assert await wrapped.put(tenant, "s1", "a", row("k1", status="done"))
    assert blobs.objects == {}
