"""The sync run as steps (plan, next_items, stage, parse, commit, finish) against the in-memory and
the PostgreSQL staging store. PostgreSQL cases are integration tests and skip without a server."""
import uuid

import pytest
from src_world import ALICE, FOLDER_URL, World

from aiplane.connectors.contracts import AccessEntry
from aiplane.retrieval.sources import InMemorySourceStore, SourceRef
from aiplane.retrieval.sources.pgstore import PostgresStagingStore
from aiplane.retrieval.sources.staging import InMemoryStagingStore, row_blob

pytest_plugins = ["support.pg"]
LOCKED_PDF = b"%PDF-1.7\ntrailer<</Encrypt 1 0 R>>"


@pytest.fixture(autouse=True)
def parse_in_process(monkeypatch):
    """A child process per item would make the 300-item runs take a minute; isolation has its own tests."""
    async def parse_here(parser, blob, limits=None):
        return parser.parse(blob)

    monkeypatch.setattr("aiplane.retrieval.service.parse_isolated", parse_here)


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
async def world(request):
    w = await make_world(request.param == "postgres" and request.getfixturevalue("pg_app_conninfo"))
    return w


async def make_world(conninfo=False, source_id=None):
    w = World()
    w.staging = PostgresStagingStore(conninfo) if conninfo else InMemoryStagingStore()
    if conninfo:
        await w.staging.create_schema()
        w.store = w.staging
    else:
        w.store = InMemorySourceStore()
    w.service._store, w.service._staging = w.store, w.staging
    w.service._new_id = (lambda: source_id) if source_id else (lambda: "s-" + uuid.uuid4().hex[:12])
    return w


def library(world, n):
    h = world.harness
    perms = [AccessEntry(principal_type="group", principal_id="grp-fin")]
    h.link(FOLDER_URL, h.add("m365", "root", "Report", folder=True))
    for i in range(n):
        h.add("m365", f"f{i:03}", f"n{i:03}.md", f"# Notes\n\nTopic number {i:03} alpha.\n".encode(), parent="root", perms=perms)


async def register(world):
    return await world.service.register(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365"), ALICE)


async def parse(world, src, owner, key):
    row = await world.staging.get("t1", src.source_id, owner, key)
    tree, _ = await world.retrieval.parse_and_outline(row_blob("t1", row))
    assert await world.staging.set_tree("t1", src.source_id, owner, key, tree.model_dump(mode="json"), "")


async def run_item(world, src, owner, planned):
    svc, sid = world.service, src.source_id
    if planned.action != "delete":
        staged = await svc.stage(sid, ALICE, owner, planned.item_key)
        if staged.status != "staged":
            return staged
        await parse(world, src, owner, planned.item_key)
    return await svc.commit(sid, ALICE, owner, planned.item_key)


async def drive(world, src, owner, *, page=100, full=True):
    """What a workflow does: plan, then pages of items one at a time, then finish."""
    svc = world.service
    plan = await svc.plan(src.source_id, ALICE, owner, full=full)
    results, after = [], None
    while items := await svc.next_items(src.source_id, ALICE, owner, after, page):
        for planned in items:
            results.append(await run_item(world, src, owner, planned))
        after = items[-1].item_key
    return plan, results, await svc.finish(src.source_id, ALICE, owner)


async def no_leftovers(world, src):
    assert await world.staging.doc_ids("t1", src.source_id) == []
    assert await world.staging.page("t1", src.source_id, "any", None, 10) == []


# ------------------------------------------------------------ happy path

async def test_a_many_item_library_goes_through_the_steps(world):
    library(world, 300)
    src = await register(world)
    plan, results, done = await drive(world, src, "run-1")
    assert (plan.status, plan.count) == ("planned", 300)
    assert [r.status for r in results] == ["ingested"] * 300
    assert (done.status, done.counts, done.cursor_stored) == ("done", {"ingested": 300}, True)
    assert len(await world.store.list_items("t1", src.source_id)) == 300
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"
    assert await world.has(ALICE, "number 299")
    await no_leftovers(world, src)


async def test_next_items_pages_in_key_order_and_skips_finished_rows(world):
    library(world, 5)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run-1")
    first = await world.service.next_items(src.source_id, ALICE, "run-1", None, 3)
    assert [p.item_key for p in first] == ["d1:f000", "d1:f001", "d1:f002"]
    await run_item(world, src, "run-1", first[0])
    rest = await world.service.next_items(src.source_id, ALICE, "run-1", None, 10)
    assert [p.item_key for p in rest] == ["d1:f001", "d1:f002", "d1:f003", "d1:f004"]
    assert [p.item_key for p in await world.service.next_items(src.source_id, ALICE, "run-1", "d1:f002", 10)] == [
        "d1:f003", "d1:f004"]


# ------------------------------------------------------------ cursor rules

async def test_a_failed_item_keeps_the_cursor_and_the_next_run_resumes(world):
    library(world, 300)
    world.harness.fail_items["f150"] = RuntimeError("boom")
    src = await register(world)
    r = await world.service.sync(src.source_id, ALICE)
    assert r.count("ingested") == 299 and r.count("failed") == 1 and not r.cursor_stored
    got = await world.service.get(src.source_id, ALICE)
    assert got.cursor is None and got.status == "degraded"
    await no_leftovers(world, src)

    del world.harness.fail_items["f150"]
    downloads = world.harness.op_count("download")
    r = await world.service.sync(src.source_id, ALICE)
    assert world.harness.op_count("download") - downloads == 1  # committed items are skipped by etag
    assert r.count("ingested") == 1 and r.count("failed") == 0 and r.cursor_stored
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"
    assert len(await world.store.list_items("t1", src.source_id)) == 300


async def test_a_rejected_item_does_not_block_the_cursor(world):
    library(world, 3)
    world.harness.add("m365", "locked", "locked.pdf", LOCKED_PDF, parent="root")
    src = await register(world)
    r = await world.service.sync(src.source_id, ALICE)
    assert r.count("rejected") == 1 and r.count("ingested") == 3 and r.cursor_stored
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"


# ------------------------------------------------------------ crashes

async def test_a_crash_at_stage_or_after_index_tree_leaves_the_same_index_after_a_retry(world, monkeypatch):
    sid = "s-" + uuid.uuid4().hex[:12]
    reference = await make_world(source_id=sid)
    for w in (reference, world):
        library(w, 3)
    world.service._new_id = lambda: sid
    ref_src = await register(reference)
    await drive(reference, ref_src, "run-1")

    src = await register(world)
    world.harness.fail_items["f000"] = RuntimeError("fetch died")
    await world.service.plan(src.source_id, ALICE, "run-1", full=True)
    with pytest.raises(RuntimeError):
        await world.service.stage(src.source_id, ALICE, "run-1", "d1:f000")
    del world.harness.fail_items["f000"]

    real_commit_item = world.store.commit_item
    crashes = []

    async def commit_item_dies_once(*args):
        if not crashes:
            crashes.append(1)
            raise ConnectionError("died after index_tree")
        return await real_commit_item(*args)

    monkeypatch.setattr(world.store, "commit_item", commit_item_dies_once)
    done_results = []
    for planned in await world.service.next_items(src.source_id, ALICE, "run-1", None, 10):
        try:
            done_results.append(await run_item(world, src, "run-1", planned))
        except ConnectionError:
            row = await world.staging.get("t1", src.source_id, "run-1", planned.item_key)
            assert row.status == "indexing"  # indexed, not recorded
            done_results.append(await world.service.commit(src.source_id, ALICE, "run-1", planned.item_key))
    done = await world.service.finish(src.source_id, ALICE, "run-1")

    assert crashes and [r.status for r in done_results] == ["ingested"] * 3
    assert done.cursor_stored
    assert await world.store.list_items("t1", sid) == await reference.store.list_items("t1", sid)
    assert world.chunks._doc_acl == reference.chunks._doc_acl


async def test_a_commit_repeated_after_it_landed_changes_nothing(world):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run-1", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "run-1")
    first = await run_item(world, src, "run-1", planned)
    again = await world.service.commit(src.source_id, ALICE, "run-1", planned.item_key)
    assert first == again and first.status == "ingested"
    assert len(await world.store.list_items("t1", src.source_id)) == 1


# ------------------------------------------------------------ freeze and remove mid-run

async def test_freeze_mid_run_stops_the_index_and_leaves_no_rows(world):
    library(world, 6)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run-1", full=True)
    items = await world.service.next_items(src.source_id, ALICE, "run-1")
    for planned in items[:2]:
        await run_item(world, src, "run-1", planned)
    await world.service.freeze(src.source_id, ALICE)
    later = [await run_item(world, src, "run-1", p) for p in items[2:]]
    assert {(r.status, r.detail) for r in later} == {("unchanged", "frozen")}
    done = await world.service.finish(src.source_id, ALICE, "run-1")
    assert done.frozen and not done.cursor_stored
    assert len(await world.store.list_items("t1", src.source_id)) == 2
    assert (await world.service.get(src.source_id, ALICE)).cursor is None
    await no_leftovers(world, src)


async def test_remove_mid_run_leaves_no_rows_and_no_documents(world, monkeypatch):
    library(world, 4)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run-1", full=True)
    items = await world.service.next_items(src.source_id, ALICE, "run-1")
    await run_item(world, src, "run-1", items[0])
    await world.service.stage(src.source_id, ALICE, "run-1", items[1].item_key)  # bytes waiting in a row
    real_commit_item = world.store.commit_item

    async def commit_item_dies(*args):
        raise ConnectionError("died after index_tree")

    monkeypatch.setattr(world.store, "commit_item", commit_item_dies)
    await parse(world, src, "run-1", items[1].item_key)
    with pytest.raises(ConnectionError):
        await world.service.commit(src.source_id, ALICE, "run-1", items[1].item_key)  # indexed, not recorded
    monkeypatch.setattr(world.store, "commit_item", real_commit_item)
    assert world.chunks._doc_acl and not await world.has(ALICE, "number 001")  # written, but unreadable

    await world.service.remove(src.source_id, ALICE)
    assert await world.store.get_source("t1", src.source_id) is None
    assert not world.chunks._doc_acl
    assert (await world.service.commit(src.source_id, ALICE, "run-1", items[2].item_key)).detail == "superseded"
    assert (await world.service.stage(src.source_id, ALICE, "run-1", items[2].item_key)).detail == "superseded"
    assert (await world.service.finish(src.source_id, ALICE, "run-1")).status == "superseded"
    await no_leftovers(world, src)


# ------------------------------------------------------------ takeover and sweep

async def test_a_second_owner_takes_the_source_over_and_the_first_changes_nothing(world):
    library(world, 4)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    first, second = (await world.service.next_items(src.source_id, ALICE, "old"))[:2]
    await world.service.stage(src.source_id, ALICE, "old", first.item_key)
    await parse(world, src, "old", first.item_key)

    assert (await world.service.plan(src.source_id, ALICE, "new", full=True)).count == 4
    assert await world.service.next_items(src.source_id, ALICE, "old") == []
    assert (await world.service.commit(src.source_id, ALICE, "old", first.item_key)).detail == "superseded"
    assert (await world.service.stage(src.source_id, ALICE, "old", second.item_key)).detail == "superseded"
    assert (await world.service.finish(src.source_id, ALICE, "old")).status == "superseded"
    assert await world.store.list_items("t1", src.source_id) == []
    assert await world.has(ALICE, "number 000") is False

    done = (await drive_from_plan(world, src, "new"))
    assert done.cursor_stored and len(await world.store.list_items("t1", src.source_id)) == 4


async def drive_from_plan(world, src, owner):
    after = None
    while items := await world.service.next_items(src.source_id, ALICE, owner, after, 100):
        for planned in items:
            await run_item(world, src, owner, planned)
        after = items[-1].item_key
    return await world.service.finish(src.source_id, ALICE, owner)


async def test_a_new_plan_deletes_the_document_an_old_run_indexed_but_never_recorded(world, monkeypatch):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "old")

    async def commit_item_dies(*args):
        raise ConnectionError("died after index_tree")

    with monkeypatch.context() as m:
        m.setattr(world.store, "commit_item", commit_item_dies)
        with pytest.raises(ConnectionError):
            await run_item(world, src, "old", planned)
    assert world.chunks._doc_acl and not await world.has(ALICE, "number 000")  # written, but unreadable
    await world.service.plan(src.source_id, ALICE, "new", full=True)
    assert not world.chunks._doc_acl


async def test_a_plan_sweeps_week_old_rows_of_the_tenants_other_sources(world, monkeypatch):
    library(world, 1)
    old = await register(world)
    world.service._new_id = lambda: "s-" + uuid.uuid4().hex[:12]
    other = await register(world)
    await world.service.plan(old.source_id, ALICE, "old-run", full=True)
    (planned,) = await world.service.next_items(old.source_id, ALICE, "old-run")

    async def commit_item_dies(*args):
        raise ConnectionError("died after index_tree")

    with monkeypatch.context() as m:
        m.setattr(world.store, "commit_item", commit_item_dies)
        with pytest.raises(ConnectionError):
            await run_item(world, old, "old-run", planned)
    assert world.chunks._doc_acl and not await world.has(ALICE, "number 000")  # written, but unreadable

    world.now += 3600  # a day later nothing is swept
    await world.service.plan(other.source_id, ALICE, "run-2", full=True)
    assert await world.staging.doc_ids("t1", old.source_id) != []
    world.now += 8 * 24 * 3600
    await world.service.plan(other.source_id, ALICE, "run-3", full=True)
    assert await world.staging.doc_ids("t1", old.source_id) == []
    assert not world.chunks._doc_acl  # and the document nothing refers to went with it


# ------------------------------------------------------------ review fixes

async def commit_item_dies(*args):
    raise ConnectionError("died after index_tree")


async def test_a_freeze_after_a_crash_between_index_and_record_leaves_no_orphan(world, monkeypatch):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "run")
    with monkeypatch.context() as m:
        m.setattr(world.store, "commit_item", commit_item_dies)
        with pytest.raises(ConnectionError):
            await run_item(world, src, "run", planned)
    await world.service.freeze(src.source_id, ALICE)
    assert (await world.service.commit(src.source_id, ALICE, "run", planned.item_key)).detail == "frozen"
    await world.service.finish(src.source_id, ALICE, "run")
    assert await world.store.list_items("t1", src.source_id) == [] and not world.chunks._doc_acl


async def test_finish_deletes_the_document_of_a_row_still_indexing(world, monkeypatch):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "run")
    monkeypatch.setattr(world.store, "commit_item", commit_item_dies)
    with pytest.raises(ConnectionError):
        await run_item(world, src, "run", planned)
    done = await world.service.finish(src.source_id, ALICE, "run")
    assert not done.cursor_stored and not world.chunks._doc_acl
    await no_leftovers(world, src)


async def test_a_finish_repeated_after_it_landed_is_done_and_the_cursor_stays(world):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "run")
    await run_item(world, src, "run", planned)
    assert (await world.service.finish(src.source_id, ALICE, "run")).cursor_stored
    again = await world.service.finish(src.source_id, ALICE, "run")
    assert again.status == "done" and not again.cursor_stored
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"
    # another owner still takes over, and the finished one is then superseded
    assert (await world.service.plan(src.source_id, ALICE, "next", full=True)).status == "planned"
    assert (await world.service.finish(src.source_id, ALICE, "run")).status == "superseded"
    assert (await world.service.finish(src.source_id, ALICE, "other")).status == "superseded"


async def test_a_run_that_lost_the_source_after_indexing_records_nothing(world, monkeypatch):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "old")
    real = world.retrieval.index_tree

    async def takeover_after_index(*args, **kwargs):
        await real(*args, **kwargs)
        await world.service.plan(src.source_id, ALICE, "new", full=True)

    monkeypatch.setattr(world.retrieval, "index_tree", takeover_after_index)
    result = await run_item(world, src, "old", planned)
    assert result.detail == "superseded"
    assert await world.store.list_items("t1", src.source_id) == []
    assert (await world.service.finish(src.source_id, ALICE, "old")).status == "superseded"


async def test_a_superseded_finish_does_not_move_the_cursor(world, monkeypatch):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "old")
    await run_item(world, src, "old", planned)
    real = world.service._stopped

    async def takeover_after_the_checks(source):
        why = await real(source)
        await world.service.plan(src.source_id, ALICE, "new", full=True)
        return why

    monkeypatch.setattr(world.service, "_stopped", takeover_after_the_checks)
    assert (await world.service.finish(src.source_id, ALICE, "old")).status == "superseded"
    assert (await world.service.get(src.source_id, ALICE)).cursor is None


async def test_a_row_without_an_access_list_is_not_indexed(world):
    library(world, 1)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "run")
    await world.service.stage(src.source_id, ALICE, "run", planned.item_key)
    await parse(world, src, "run", planned.item_key)
    row = await world.staging.get("t1", src.source_id, "run", planned.item_key)
    assert await world.staging.put("t1", src.source_id, "run", row.model_copy(update={"acl": None}))
    with pytest.raises(ValueError):
        await world.service.commit(src.source_id, ALICE, "run", planned.item_key)
    assert not world.chunks._doc_acl


async def test_a_plan_sweeps_only_whole_runs_and_releases_their_source(world):
    library(world, 2)
    a = await register(world)
    world.service._new_id = lambda: "s-" + uuid.uuid4().hex[:12]
    b = await register(world)
    await world.service.plan(a.source_id, ALICE, "run-a", full=True)
    first = (await world.service.next_items(a.source_id, ALICE, "run-a"))[0]
    await world.service.stage(a.source_id, ALICE, "run-a", first.item_key)
    world.now += 6 * 24 * 3600
    await parse_at(world, a, "run-a", first.item_key)  # a parse is progress too
    world.now += 2 * 24 * 3600
    await world.service.plan(b.source_id, ALICE, "run-b", full=True)  # a's row 2 is 8 days old, its run is not
    assert len(await world.service.next_items(a.source_id, ALICE, "run-a")) == 2

    world.now += 8 * 24 * 3600
    await world.service.plan(b.source_id, ALICE, "run-b2", full=True)
    assert await world.service.next_items(a.source_id, ALICE, "run-a") == []
    assert (await world.service.finish(a.source_id, ALICE, "run-a")).status == "superseded"


async def parse_at(world, src, owner, key):
    row = await world.staging.get("t1", src.source_id, owner, key)
    tree, _ = await world.retrieval.parse_and_outline(row_blob("t1", row))
    assert await world.staging.set_tree("t1", src.source_id, owner, key, tree.model_dump(mode="json"), "", now=world.now)


async def test_a_superseded_run_does_not_delete_the_new_owners_version(world):
    library(world, 1)
    src = await register(world)
    await drive(world, src, "run-1")
    world.harness.update("f000", b"# New\n\nTopic changed.\n", "e-new")
    await world.service.plan(src.source_id, ALICE, "old", full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, "old")
    assert planned.action == "index"
    await world.service.stage(src.source_id, ALICE, "old", planned.item_key)
    assert await world.staging.set_tree("t1", src.source_id, "old", planned.item_key, None, "limit")
    await world.service.plan(src.source_id, ALICE, "new", full=True)
    assert (await world.service.commit(src.source_id, ALICE, "old", planned.item_key)).detail == "superseded"
    assert len(await world.store.list_items("t1", src.source_id)) == 1
    assert world.chunks._doc_acl


async def test_a_frozen_run_reports_unstarted_rows_as_unchanged_not_failed(world):
    library(world, 3)
    src = await register(world)
    await world.service.plan(src.source_id, ALICE, "run", full=True)
    await world.service.freeze(src.source_id, ALICE)
    done = await world.service.finish(src.source_id, ALICE, "run")
    assert done.frozen and done.counts == {"unchanged": 3}


# ------------------------------------------------------------ second review: who may delete what

async def _prepared(world, owner="old", *, recorded):
    """One item staged and parsed by `owner`; with `recorded`, an older version is already in the index."""
    library(world, 1)
    src = await register(world)
    if recorded:
        await drive(world, src, "run-1")
        world.harness.update("f000", b"# New\n\nTopic changed.\n", "e-new")
    await world.service.plan(src.source_id, ALICE, owner, full=True)
    (planned,) = await world.service.next_items(src.source_id, ALICE, owner)
    return src, planned


@pytest.mark.parametrize("recorded", [False, True])
async def test_a_commit_finishing_in_the_gap_of_a_remove_leaves_no_document(world, monkeypatch, recorded):
    src, planned = await _prepared(world, recorded=recorded)
    real = world.retrieval.index_tree

    async def remove_stopped_after_its_deletes(*args, **kwargs):
        await world.store.mark_removing("t1", src.source_id)  # remove() has deleted the doc, delete_source is next
        for state in await world.store.list_items("t1", src.source_id):
            await world.retrieval.delete_document("t1", state.doc_id)
        await real(*args, **kwargs)  # this commit's index_tree completes in the gap

    monkeypatch.setattr(world.retrieval, "index_tree", remove_stopped_after_its_deletes)
    result = await run_item(world, src, "old", planned)
    assert result.detail == "removed"
    assert not world.chunks._doc_acl


async def test_a_superseded_commit_leaves_the_new_owners_document_and_record(world, monkeypatch):
    src, planned = await _prepared(world, recorded=False)
    real = world.retrieval.index_tree

    async def new_owner_records_the_same_document(*args, **kwargs):
        await real(*args, **kwargs)
        monkeypatch.setattr(world.retrieval, "index_tree", real)
        await world.service.plan(src.source_id, ALICE, "new", full=True)
        (again,) = await world.service.next_items(src.source_id, ALICE, "new")
        assert (await run_item(world, src, "new", again)).status == "ingested"

    monkeypatch.setattr(world.retrieval, "index_tree", new_owner_records_the_same_document)
    assert (await run_item(world, src, "old", planned)).detail == "superseded"
    assert world.chunks._doc_acl and len(await world.store.list_items("t1", src.source_id)) == 1


async def test_a_reject_that_lost_ownership_after_settling_deletes_nothing(world, monkeypatch):
    src, planned = await _prepared(world, recorded=True)
    world.harness.update("f000", LOCKED_PDF, "e-locked")
    real = world.service._write

    async def takeover_after_the_write(*args, **kwargs):
        ok = await real(*args, **kwargs)
        await world.service.plan(src.source_id, ALICE, "new", full=True)
        return ok

    monkeypatch.setattr(world.service, "_write", takeover_after_the_write)
    await world.service.stage(src.source_id, ALICE, "old", planned.item_key)
    assert len(await world.store.list_items("t1", src.source_id)) == 1
    assert world.chunks._doc_acl


async def test_a_frozen_source_marks_a_row_without_an_access_list_held(world):
    src, planned = await _prepared(world, recorded=False)
    await world.service.stage(src.source_id, ALICE, "old", planned.item_key)
    await parse(world, src, "old", planned.item_key)
    row = await world.staging.get("t1", src.source_id, "old", planned.item_key)
    await world.staging.put("t1", src.source_id, "old", row.model_copy(update={"acl": None}))
    await world.service.freeze(src.source_id, ALICE)
    assert (await world.service.commit(src.source_id, ALICE, "old", planned.item_key)).detail == "frozen"
