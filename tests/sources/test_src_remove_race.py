"""`remove` landing while a sync, ingest or freeze is running must not write the source back or
leave anything of it searchable. Run against both stores."""
import asyncio
import uuid
from contextlib import asynccontextmanager

import pytest
from src_world import ALICE, FOLDER_URL, World

from aiplane.genflow.source_sync import SyncRefused
from aiplane.retrieval.sources import SourceRef
from aiplane.retrieval.sources.models import RegisteredSource, SourceItem
from aiplane.retrieval.sources.pgstore import PostgresSourceStore, PostgresStagingStore
from aiplane.retrieval.sources.registry import ItemState
from aiplane.wiring import SourceServiceSyncer

pytest_plugins = ["support.pg"]


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
async def world(request):
    w = World()
    if request.param == "postgres":
        w.store = w.staging = PostgresStagingStore(request.getfixturevalue("pg_app_conninfo"))  # one pair, as composed
        await w.store.create_schema()
        w.service._store, w.service._staging = w.store, w.staging
    w.folder()
    return w


def md(text):
    return f"# Notes\n\n{text}.\n".encode()


async def register(world):
    return await world.service.register(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365"), ALICE)


async def indexed(world):
    src = await register(world)
    await world.service.ingest(src.source_id, ALICE)
    return src


def change(world):
    """One changed item and one new item."""
    world.harness.update("f1", md("Revenue shrank in cloud"), "e-f1-2")
    world.harness.add("m365", "f3", "c.md", md("Hiring is paused"), parent="root",
                      perms=world.harness.perms["f2"])


def once(monkeypatch, obj, name, hook, *, before=False):
    """Run `hook` once, after (or before) the next call of `obj.name`."""
    real = getattr(obj, name)

    async def call(*args, **kw):
        monkeypatch.setattr(obj, name, real)
        if before:
            await hook()
            return await real(*args, **kw)
        result = await real(*args, **kw)
        await hook()
        return result

    monkeypatch.setattr(obj, name, call)


def remover(world, src):
    return lambda: world.service.remove(src.source_id, ALICE)


async def assert_gone(world, src):
    assert await world.store.get_source("t1", src.source_id) is None
    assert await world.store.list_items("t1", src.source_id) == []
    assert not world.chunks._doc_acl
    for needle in ("revenue", "cyber risk", "hiring"):
        assert not await world.has(ALICE, needle)


async def run(world, src, how):
    if how == "sync":
        return await world.service.sync(src.source_id, ALICE, full=True)
    return await world.service.ingest(src.source_id, ALICE)


@pytest.mark.parametrize("how", ["sync", "ingest"])
@pytest.mark.parametrize("during", ["resolve", "fetch"])
@pytest.mark.parametrize("already_indexed", [False, True])
async def test_remove_during_a_run_stays_removed(world, monkeypatch, how, during, already_indexed):
    src = await (indexed(world) if already_indexed else register(world))
    if already_indexed:
        change(world)
    once(monkeypatch, world.adapters["link"], during, remover(world, src))
    report = await run(world, src, how)
    assert not report.cursor_stored and not report.frozen
    assert report.count("ingested") == 0
    await assert_gone(world, src)


@pytest.mark.parametrize("how", ["sync", "ingest"])
@pytest.mark.parametrize("already_indexed", [False, True])
async def test_remove_during_indexing_leaves_nothing_searchable(world, monkeypatch, how, already_indexed):
    src = await (indexed(world) if already_indexed else register(world))
    if already_indexed:
        change(world)
    once(monkeypatch, world.retrieval, "index_tree", remover(world, src), before=True)
    report = await run(world, src, how)
    assert report.count("ingested") == 0
    assert "removed" in [i.detail for i in report.items]
    await assert_gone(world, src)


async def test_indexing_that_fails_after_a_remove_is_cleaned_up(world, monkeypatch):
    src = await register(world)
    real = world.retrieval.index_tree

    async def ingest_then_fail(*args, **kw):
        await world.service.remove(src.source_id, ALICE)
        await real(*args, **kw)
        raise RuntimeError("boom")

    monkeypatch.setattr(world.retrieval, "index_tree", ingest_then_fail)
    await world.service.ingest(src.source_id, ALICE)
    await assert_gone(world, src)


@pytest.mark.parametrize("cancelled_in", ["ingest", "delete_document"])
async def test_a_cancelled_run_still_takes_the_document_out(world, monkeypatch, cancelled_in):
    src = await register(world)
    if cancelled_in == "ingest":
        once(monkeypatch, world.retrieval, "index_tree", remover(world, src), before=True)

        async def cancel():
            raise asyncio.CancelledError
        once(monkeypatch, world.retrieval, "index_tree", cancel)  # after the remove and the real index_tree
    else:  # cancelled as the refused write is being cleaned up, after `remove` finished
        real = world.retrieval.delete_document

        async def cancelled(*args):
            monkeypatch.setattr(world.retrieval, "delete_document", real)
            raise asyncio.CancelledError

        async def remove_then_arm():
            await world.service.remove(src.source_id, ALICE)
            monkeypatch.setattr(world.retrieval, "delete_document", cancelled)
        once(monkeypatch, world.retrieval, "index_tree", remove_then_arm, before=True)
    with pytest.raises(asyncio.CancelledError):
        await world.service.ingest(src.source_id, ALICE)
    await assert_gone(world, src)


async def test_a_freeze_that_writes_after_a_remove_does_not_resurrect(world, monkeypatch):
    src = await indexed(world)
    once(monkeypatch, world.store, "get_source", remover(world, src))
    with pytest.raises(KeyError):
        await world.service.freeze(src.source_id, ALICE)
    await assert_gone(world, src)


async def test_a_part_way_remove_can_be_retried_and_nothing_else_touches_the_source(world, monkeypatch):
    src = await indexed(world)
    stale = await world.service.get(src.source_id, ALICE)
    real = world.retrieval.delete_document

    async def down(*args):
        raise ConnectionError("index down")

    monkeypatch.setattr(world.retrieval, "delete_document", down)
    with pytest.raises(ConnectionError):
        await world.service.remove(src.source_id, ALICE)
    monkeypatch.setattr(world.retrieval, "delete_document", real)

    change(world)
    await world.store.put_source(stale)  # a late write must not make it active again
    calls = len(world.harness.calls)
    for how in ("sync", "ingest"):
        report = await run(world, src, how)
        assert report.items == [] and not report.cursor_stored
    frozen = await world.service.freeze(src.source_id, ALICE)
    assert frozen.status == "removing" and frozen.frozen_at is None
    assert (await world.service.get(src.source_id, ALICE)).status == "removing"
    assert not await world.has(ALICE, "hiring")
    with pytest.raises(SyncRefused, match="source_not_found"):
        await SourceServiceSyncer(world.service, world.store).sync("t1", src.source_id)
    assert len(world.harness.calls) == calls

    await world.service.remove(src.source_id, ALICE)
    await assert_gone(world, src)


async def test_removing_takes_precedence_over_frozen(world):
    src = await indexed(world)
    await world.service.freeze(src.source_id, ALICE)
    await world.store.mark_removing("t1", src.source_id)
    assert (await world.service.get(src.source_id, ALICE)).status == "removing"
    assert (await world.service.sync(src.source_id, ALICE)).frozen is False


async def test_the_store_never_inserts_on_update_and_refuses_items_of_a_removed_source(world):
    src = await indexed(world)
    state = (await world.store.list_items("t1", src.source_id))[0]
    assert await world.store.update_source(src) is True
    assert await world.store.put_item("t1", src.source_id, state) is True
    await world.store.mark_removing("t1", src.source_id)
    assert await world.store.put_item("t1", src.source_id, state) is False
    await world.service.remove(src.source_id, ALICE)
    assert await world.store.update_source(src) is False
    assert await world.store.put_item("t1", src.source_id, state) is False
    await assert_gone(world, src)


# ---------------------------------------------------------------- PostgreSQL only: real transactions


def held_open(conninfo, written, release):
    """A store whose transaction stays uncommitted, holding its row locks, until `release`."""
    import psycopg

    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(conninfo) as conn, conn.transaction():
            yield conn  # the store's own transaction is a savepoint inside this one
            written.set()
            await release.wait()

    return PostgresSourceStore(connection_factory=factory)


@pytest.mark.integration
@pytest.mark.parametrize("first", ["put_item", "mark_removing"])
async def test_put_item_and_mark_removing_in_concurrent_transactions(pg_app_conninfo, first):
    store = PostgresSourceStore(pg_app_conninfo)
    await store.create_schema()
    tenant, sid = f"t-{uuid.uuid4().hex[:8]}", "s1"
    ref = SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365")
    await store.put_source(RegisteredSource(source_id=sid, tenant_id=tenant, ref=ref, registered_by="u"))
    state = ItemState(item_key="k", doc_id="d", item=SourceItem(source_id=sid, item_key="k", name="k.md"))
    written, release = asyncio.Event(), asyncio.Event()

    def call(s, name):
        return s.put_item(tenant, sid, state) if name == "put_item" else s.mark_removing(tenant, sid)

    second = "mark_removing" if first == "put_item" else "put_item"
    holder = asyncio.create_task(call(held_open(pg_app_conninfo, written, release), first))
    await asyncio.wait_for(written.wait(), 10)
    waiter = asyncio.create_task(call(store, second))
    done, _ = await asyncio.wait({waiter}, timeout=0.5)
    assert not done  # blocked on the other transaction's row lock
    release.set()
    held, waited = await asyncio.wait_for(asyncio.gather(holder, waiter), 10)

    items = [i.item_key for i in await store.list_items(tenant, sid)]
    if first == "put_item":
        assert held is True and items == ["k"]  # committed before the mark: remove will list it
    else:
        assert waited is False and items == []  # re-read the row after the mark: refused
