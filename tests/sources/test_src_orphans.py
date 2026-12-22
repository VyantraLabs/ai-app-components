"""A document left behind by a crash or a failed delete is not searchable, `remove` finds it and
a sweep takes it out. Run against both stores (PostgreSQL cases skip without a server)."""
import pytest
from src_world import ALICE, FOLDER_URL, World
from test_src_sync_steps import LOCKED_PDF

from aiplane.retrieval.sources import SourceRef
from aiplane.retrieval.sources.pgstore import PostgresStagingStore
from aiplane.retrieval.sources.staging import STALE_AFTER

pytest_plugins = ["support.pg"]


class Crash(BaseException):
    """The process dying: nothing in the service may catch it."""


@pytest.fixture(autouse=True)
def parse_in_process(monkeypatch):
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
async def world(request):
    w = World()
    w.staging = w.service._staging
    if request.param == "postgres":
        w.store = w.staging = PostgresStagingStore(request.getfixturevalue("pg_app_conninfo"))
        await w.store.create_schema()
        w.service._store, w.service._staging = w.store, w.staging
    w.folder()
    return w


async def register(world):
    return await world.service.register(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365"), ALICE)


def crash_after_index(world, monkeypatch):
    """The first index write lands, then the process dies before the item is recorded."""
    real = world.retrieval.index_tree

    async def index_then_die(*args, **kw):
        await real(*args, **kw)
        monkeypatch.setattr(world.retrieval, "index_tree", real)
        raise Crash

    monkeypatch.setattr(world.retrieval, "index_tree", index_then_die)


def failing_deletes(world, monkeypatch, after=0):
    real = world.retrieval.delete_document
    calls = []

    async def delete(tenant_id, doc_id):
        calls.append(doc_id)
        if len(calls) > after:
            raise RuntimeError("store down")
        await real(tenant_id, doc_id)

    monkeypatch.setattr(world.retrieval, "delete_document", delete)
    return lambda: monkeypatch.setattr(world.retrieval, "delete_document", real)


async def crashed(world, monkeypatch):
    src = await register(world)
    crash_after_index(world, monkeypatch)
    with pytest.raises(Crash):
        await world.service.ingest(src.source_id, ALICE)
    return src


async def test_crash_after_indexing_leaves_nothing_searchable(world, monkeypatch):
    await crashed(world, monkeypatch)
    assert world.chunks._doc_acl  # the write did land
    for needle in ("revenue", "cyber risk"):
        assert not await world.has(ALICE, needle)


async def test_remove_finds_a_document_the_staging_rows_no_longer_name(world, monkeypatch):
    src = await crashed(world, monkeypatch)
    await world.staging.drop("t1", src.source_id)
    await world.service.remove(src.source_id, ALICE)
    assert not world.chunks._doc_acl
    assert await world.store.get_source("t1", src.source_id) is None


async def test_a_failed_cleanup_delete_does_not_lose_the_document(world, monkeypatch):
    src = await crashed(world, monkeypatch)
    restore = failing_deletes(world, monkeypatch)
    with pytest.raises(RuntimeError):
        await world.service.sync(src.source_id, ALICE)  # its plan drops the run's rows, then the delete fails
    restore()
    assert not await world.has(ALICE, "revenue")
    assert world.chunks._doc_acl
    await world.staging.drop("t1", src.source_id)
    world.now += STALE_AFTER + 1
    await world.service.sweep(ALICE)
    assert not world.chunks._doc_acl


async def test_sweep_leaves_a_live_run_alone_and_is_idempotent(world, monkeypatch):
    await crashed(world, monkeypatch)
    await world.service.sweep(ALICE)
    assert world.chunks._doc_acl  # inside the lease: the run may still be going
    world.now += STALE_AFTER + 1
    await world.service.sweep(ALICE)
    await world.service.sweep(ALICE)
    assert not world.chunks._doc_acl


async def test_sweep_is_tenant_scoped(world, monkeypatch):
    await crashed(world, monkeypatch)
    world.now += STALE_AFTER + 1
    await world.service.sweep(type(ALICE)(tenant_id="t2", user_id="carol"))
    assert world.chunks._doc_acl


async def test_a_sync_after_a_crash_indexes_the_item_again(world, monkeypatch):
    src = await crashed(world, monkeypatch)
    report = await world.service.sync(src.source_id, ALICE)
    assert report.count("ingested") == 2
    assert await world.has(ALICE, "revenue")


async def test_remove_that_fails_partway_leaves_nothing_searchable_and_can_be_finished(world, monkeypatch):
    src = await register(world)
    await world.service.ingest(src.source_id, ALICE)
    restore = failing_deletes(world, monkeypatch, after=1)
    with pytest.raises(RuntimeError):
        await world.service.remove(src.source_id, ALICE)
    restore()
    for needle in ("revenue", "cyber risk"):
        assert not await world.has(ALICE, needle)
    await world.service.sweep(ALICE)  # a removing source needs no lease
    assert not world.chunks._doc_acl
    assert await world.store.get_source("t1", src.source_id) is None


async def test_a_failed_delete_of_a_rejected_item_does_not_keep_serving_it(world, monkeypatch):
    src = await register(world)
    await world.service.ingest(src.source_id, ALICE)
    world.harness.update("f1", LOCKED_PDF, "e-f1-2")
    restore = failing_deletes(world, monkeypatch)
    report = await world.service.sync(src.source_id, ALICE, full=True)
    restore()
    assert report.count("failed") == 1
    assert not await world.has(ALICE, "revenue")
    world.now += STALE_AFTER + 1
    await world.service.sweep(ALICE)
    assert len(world.chunks._doc_acl) == 1


async def test_a_claimed_pending_row_cannot_be_committed_by_the_run_that_wrote_it(world):
    from aiplane.retrieval.sources.models import SourceItem
    from aiplane.retrieval.sources.registry import ItemState

    src = await register(world)
    item = SourceItem(source_id=src.source_id, item_key="k", name="k.md")
    pending = ItemState(item_key="k", doc_id="d", item=item, pending_at=5.0)
    assert await world.store.put_item("t1", src.source_id, pending)
    assert await world.store.get_item("t1", src.source_id, "k") is None
    assert [s.doc_id for _, s in await world.store.list_pending("t1", src.source_id)] == ["d"]
    assert await world.store.list_pending("t2") == []
    assert await world.store.claim_pending("t1", src.source_id, "k", 5.0, 9.0)
    assert not await world.store.claim_pending("t1", src.source_id, "k", 5.0, 10.0)
    done = pending.model_copy(update={"pending_at": None, "etag": "e"})
    assert not await world.store.commit_item("t1", src.source_id, done, None, 5.0)
    assert await world.store.commit_item("t1", src.source_id, done, None, 9.0)
    assert (await world.store.get_item("t1", src.source_id, "k")).etag == "e"
    assert await world.store.list_pending("t1") == []


@pytest.mark.parametrize("where", ["commit_item", "set_document_acl", "put_item_last"])
async def test_a_crash_at_any_step_of_the_commit_never_serves_an_unrecorded_document(world, monkeypatch, where):
    src = await register(world)
    target, name = {
        "commit_item": (world.store, "commit_item"), "set_document_acl": (world.retrieval, "set_document_acl"),
        "put_item_last": (world.store, "put_item"),
    }[where]
    real, calls = getattr(target, name), []

    async def die_once(*args, **kw):
        calls.append(1)
        if len(calls) == (2 if where == "put_item_last" else 1):  # put_item's first call is the pending row
            raise Crash
        return await real(*args, **kw)

    monkeypatch.setattr(target, name, die_once)
    with pytest.raises(Crash):
        await world.service.ingest(src.source_id, ALICE)
    recorded = {i.doc_id for i in await world.store.list_items("t1", src.source_id)}
    readable = {doc for (_, doc), acl in world.chunks._doc_acl.items() if acl != ["__nobody__"]}
    assert readable <= recorded  # nothing readable without a committed item
    if where != "put_item_last":
        assert not await world.has(ALICE, "revenue")
    report = await world.service.sync(src.source_id, ALICE)
    assert report.count("ingested") == 2 and await world.has(ALICE, "revenue")


# ------------------------------------------------------------ review fixes

@pytest.mark.parametrize("mode", ["mirror", "verify_at_query"])
async def test_reindexing_an_existing_item_hides_its_old_document_for_the_whole_window(world, monkeypatch, mode):
    src = await world.service.register(
        SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", access_mode=mode), ALICE)
    await world.service.ingest(src.source_id, ALICE)
    assert await world.has(ALICE, "revenue")
    world.harness.update("f1", b"# Notes\n\nRevenue grew in cloud, v2.\n", "e-f1-2")

    async def embed_dies(*a, **k):
        raise Crash

    monkeypatch.setattr(world.retrieval._embedder, "embed_chunks", embed_dies)
    with pytest.raises(Crash):
        await world.service.sync(src.source_id, ALICE, full=True)
    assert not await world.has(ALICE, "revenue")  # the old version is not served from a pending item
    pending = await world.store.list_pending("t1", src.source_id)
    assert len(pending) == 1
    found = await world.store.find_by_doc("t1", pending[0][1].doc_id)
    assert found is not None and found[0].ref.access_mode == mode  # the verifier still sees a row


async def test_a_rejected_items_document_is_hidden_before_anything_else_is_written(world, monkeypatch):
    src = await register(world)
    await world.service.ingest(src.source_id, ALICE)
    world.harness.update("f1", LOCKED_PDF, "e-f1-2")
    real = world.store.put_item

    async def die(*args, **kw):
        assert not await world.has(ALICE, "revenue")  # already hidden when the pending row is written
        raise Crash

    monkeypatch.setattr(world.store, "put_item", die)
    with pytest.raises(Crash):
        await world.service.sync(src.source_id, ALICE, full=True)
    monkeypatch.setattr(world.store, "put_item", real)
    assert not await world.has(ALICE, "revenue")


async def test_a_sweep_that_loses_the_race_to_a_live_run_leaves_its_document_and_row(world, monkeypatch):
    src = await crashed(world, monkeypatch)
    ((_, stale),) = [p for p in await world.store.list_pending("t1", src.source_id)][:1]
    world.now += STALE_AFTER + 1
    real = world.store.delete_item

    async def live_run_commits_first(*args, **kw):  # after the sweep's claim, before its delete
        monkeypatch.setattr(world.store, "delete_item", real)
        again = stale.model_copy(update={"pending_at": world.now + 1})
        assert await world.store.put_item("t1", src.source_id, again)
        await world.store.commit_item("t1", src.source_id, again.model_copy(update={"pending_at": None, "etag": "e"}),
                                      None, world.now + 1)
        await world.chunks.set_document_acl("t1", stale.doc_id, ["g:finance"])
        return await real(*args, **kw)

    monkeypatch.setattr(world.store, "delete_item", live_run_commits_first)
    await world.service.sweep(ALICE)
    assert ("t1", stale.doc_id) in world.chunks._doc_acl
    assert [i.doc_id for i in await world.store.list_items("t1", src.source_id)] == [stale.doc_id]


async def test_a_run_whose_pending_row_was_swept_takes_its_own_document_out(world, monkeypatch):
    src = await register(world)
    real = world.retrieval.index_tree

    async def sweep_then_index(*args, **kw):  # the run stalls before indexing; the lease runs out
        world.now += STALE_AFTER + 1
        await world.service.sweep(ALICE)
        monkeypatch.setattr(world.retrieval, "index_tree", real)
        return await real(*args, **kw)

    monkeypatch.setattr(world.retrieval, "index_tree", sweep_then_index)
    report = await world.service.ingest(src.source_id, ALICE)
    assert report.count("ingested") == 1  # the other item
    assert await world.store.list_pending("t1", src.source_id) == []
    recorded = {i.doc_id for i in await world.store.list_items("t1", src.source_id)}
    assert {d for (_, d) in world.chunks._doc_acl} == recorded  # no document without an item


async def test_delete_item_with_a_stamp_only_deletes_that_pending_row(world):
    from aiplane.retrieval.sources.models import SourceItem
    from aiplane.retrieval.sources.registry import ItemState

    src = await register(world)
    item = SourceItem(source_id=src.source_id, item_key="k", name="k.md")
    assert await world.store.put_item("t1", src.source_id, ItemState(item_key="k", doc_id="d", item=item, pending_at=5.0))
    assert not await world.store.delete_item("t1", src.source_id, "k", pending_at=4.0)
    assert await world.store.list_pending("t1", src.source_id)
    assert await world.store.delete_item("t1", src.source_id, "k", pending_at=5.0)
    assert await world.store.list_pending("t1", src.source_id) == []


@pytest.mark.integration
async def test_pending_at_column_migration_is_idempotent_and_keeps_rows(pg_app_conninfo):
    from aiplane.retrieval.sources.models import RegisteredSource, SourceItem
    from aiplane.retrieval.sources.registry import ItemState

    store = PostgresStagingStore(pg_app_conninfo)
    await store.create_schema()
    await store.put_source(RegisteredSource(
        source_id="s-mig", tenant_id="t1", ref=SourceRef(kind="upload", uri="d"), registered_by="u"))
    item = SourceItem(source_id="s-mig", item_key="k", name="k.md")
    await store.put_item("t1", "s-mig", ItemState(item_key="k", doc_id="d", item=item, pending_at=5.0))
    await store.create_schema()
    await store.create_schema()
    assert [s.pending_at for _, s in await store.list_pending("t1", "s-mig")] == [5.0]
