import pytest
from src_fakes import md
from src_world import (
    ALICE,
    BOB,
    CAROL,
    FOLDER_URL,
    world_fixture,  # noqa: F401
)

from aiplane.connectors.contracts import (
    AccessEntry,
    AuthorizationRequired,
    ConnectorDenied,
    OperationResult,
)
from aiplane.retrieval import ParseLimits
from aiplane.retrieval.sources import NOBODY, SourceRef, doc_id_for


def link_ref(**kw) -> SourceRef:
    return SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", **kw)


def acl_of(world, tenant, doc_id):
    return world.chunks._doc_acl[(tenant, doc_id)]


async def registered(world, **kw):
    world.folder(kw.pop("perms", None))
    src = await world.service.register(link_ref(**kw), ALICE)
    report = await world.service.ingest(src.source_id, ALICE)
    return src, report


# ------------------------------------------------------------ registration

async def test_register_refused_when_user_cannot_open_link(world):
    world.folder()
    world.harness.denied_users.add("bob")
    with pytest.raises(ConnectorDenied):
        await world.service.register(link_ref(), BOB)
    with pytest.raises(AuthorizationRequired):
        await world.service.register(link_ref(), ALICE, user_token="needs-auth")
    assert await world.service.list(ALICE) == []  # nothing was stored


async def test_register_validates_mode_kind(world):
    with pytest.raises(ValueError):
        await world.service.register(SourceRef(kind="storage", uri="s3://b/p"), ALICE)  # mirror
    with pytest.raises(ValueError):
        await world.service.register(
            SourceRef(kind="storage", uri="s3://b/p", access_mode="assigned"), ALICE)  # no principals


# ------------------------------------------------------------ mirror end to end

async def test_mirror_end_to_end_and_tenant_isolation(world):
    src, report = await registered(world)
    assert report.count("ingested") == 2 and not report.count("failed")
    assert await world.has(ALICE, "revenue grew")
    assert not await world.has(BOB, "revenue grew")
    assert not await world.has(CAROL, "revenue grew")  # same group name, other tenant
    doc = doc_id_for("t1", src.source_id, "d1:f1")
    assert acl_of(world, "t1", doc) == ["g:finance"]
    assert src.source_id not in doc  # opaque


async def test_zero_mapped_principals_is_invisible_not_tenant_wide(world):
    src, _ = await registered(world, perms=[AccessEntry(principal_type="group", principal_id="unknown")])
    doc = doc_id_for("t1", src.source_id, "d1:f1")
    assert acl_of(world, "t1", doc) == [NOBODY]
    for who in (ALICE, BOB):
        assert not await world.has(who, "revenue grew")


async def test_no_grants_at_all_is_invisible(world):
    await registered(world, perms=[])
    assert not await world.has(ALICE, "revenue grew")


async def test_anyone_link_not_widened_unless_opted_in(world):
    anyone = [AccessEntry(principal_type="anyone", principal_id="")]
    _, report = await registered(world, perms=anyone)
    assert not await world.has(BOB, "revenue grew")
    assert any(w.startswith("anyone_link_not_widened") for w in report.warnings)

    world2 = type(world)()
    await registered(world2, perms=anyone, options={"allow_anyone_links": True})
    assert await world2.has(BOB, "revenue grew")  # explicitly tenant-wide
    assert not await world2.has(CAROL, "revenue grew")  # but never other tenants


async def test_domain_maps_to_configured_principal(world):
    await registered(world, perms=[AccessEntry(principal_type="domain", principal_id="x.com")])
    assert not await world.has(ALICE, "revenue grew")  # alice lacks g:everyone
    world.resolver._mapping[("t1", "bob")] = {"g:everyone"}
    world.retrieval._principals.clear()
    assert await world.has(BOB, "revenue grew")


async def test_assigned_mode_storage(world):
    world.objects.put("docs/a.md", md("Quarterly revenue is up"))
    ref = SourceRef(kind="storage", uri="s3://b/docs/", access_mode="assigned",
                    assigned_principals=["g:finance"], collection_id="col1")
    src = await world.service.register(ref, ALICE)
    r = await world.service.ingest(src.source_id, ALICE)
    assert r.count("ingested") == 1
    assert await world.has(ALICE, "quarterly revenue")
    assert not await world.has(BOB, "quarterly revenue")
    wide = SourceRef(kind="storage", uri="s3://b/docs/", access_mode="assigned", options={"tenant_wide": True})
    s2 = await world.service.register(wide, ALICE)
    await world.service.ingest(s2.source_id, ALICE)
    assert await world.has(BOB, "quarterly revenue")


async def test_upload_and_connector_item_paths(world):
    from aiplane.core.models import DocumentBlob
    world.documents.add(DocumentBlob(tenant_id="t1", doc_id="h1", filename="u.md", media_type="text/markdown",
                                     data=md("Uploaded budget memo"), acl_principals=["g:finance"]))
    up = await world.service.register(SourceRef(kind="upload", uri="h1"), ALICE)
    await world.service.ingest(up.source_id, ALICE)
    assert await world.has(ALICE, "budget memo")
    assert not await world.has(BOB, "budget memo")

    world.harness.add("m365", "x1", "x.md", md("Connector item payload"))
    ci = await world.service.register(SourceRef(
        kind="connector", uri="connector://c-m365/download?drive_id=d1&item_id=x1",
        access_mode="assigned", assigned_principals=["u:bob"]), BOB)
    await world.service.ingest(ci.source_id, BOB)
    assert await world.has(BOB, "connector item payload")
    assert not await world.has(ALICE, "connector item payload")


# ------------------------------------------------------------ intake inside the pipeline

async def test_mislabelled_file_ingests_by_sniffed_type_and_bad_ones_are_rejected(world):
    world.folder()
    h = world.harness
    h.add("m365", "f3", "slides.pptx", b"# Notes\n\nMislabelled but plain markdown text.\n", parent="root",
          perms=[AccessEntry(principal_type="group", principal_id="grp-fin")])
    h.files["m365"]["f3"] = h.files["m365"]["f3"].model_copy(
        update={"media_type": "application/vnd.openxmlformats-officedocument.presentationml.presentation"})
    h.add("m365", "f4", "locked.pdf", b"%PDF-1.7\ntrailer<</Encrypt 1 0 R>>", parent="root")
    h.add("m365", "f5", "sheet.xlsx", b"\x00\x01\x02\xff" * 10, parent="root")
    src = await world.service.register(link_ref(), ALICE)
    report = await world.service.ingest(src.source_id, ALICE)
    by = {i.item_key: i for i in report.items}
    assert by["d1:f3"].status == "ingested"
    assert by["d1:f4"].status == "rejected" and by["d1:f4"].detail == "password_protected"
    assert by["d1:f5"].status == "rejected" and by["d1:f5"].detail == "unsupported_type"
    assert await world.has(ALICE, "mislabelled")


async def test_one_bad_item_does_not_fail_the_rest(world):
    world.folder()
    world.harness.fail_items["f1"] = RuntimeError("boom")
    src = await world.service.register(link_ref(), ALICE)
    report = await world.service.ingest(src.source_id, ALICE)
    by = {i.item_key: i for i in report.items}
    assert by["d1:f1"].status == "failed" and by["d1:f1"].detail == "RuntimeError"
    assert by["d1:f2"].status == "ingested"
    assert await world.has(ALICE, "cyber risk")
    assert "boom" not in report.model_dump_json()


async def test_unchanged_etag_skips_fetch(world):
    src, _ = await registered(world)
    downloads = world.harness.op_count("download")
    report = await world.service.ingest(src.source_id, ALICE)
    assert report.count("unchanged") == 2
    assert world.harness.op_count("download") == downloads


# ------------------------------------------------------------ sync

async def test_sync_full_diff_changed_and_deleted(world):
    src, _ = await registered(world)
    world.harness.update("f1", md("Revenue shrank in cloud"), "e-f1-2")
    world.harness.remove("m365", "f2")
    r = await world.service.sync(src.source_id, ALICE, full=True)
    by = {i.item_key: i.status for i in r.items}
    assert by == {"d1:f1": "ingested", "d1:f2": "deleted"}
    assert await world.has(ALICE, "shrank")
    assert not await world.has(ALICE, "cyber risk")


async def test_permission_removed_in_source_revokes_after_sync_though_content_unchanged(world):
    src, _ = await registered(world)
    assert await world.has(ALICE, "revenue grew")
    world.harness.perms["f1"] = []  # grant removed at the source, content and etag unchanged
    r = await world.service.sync(src.source_id, ALICE)
    assert {i.item_key: i.status for i in r.items} == {"d1:f1": "access_updated"}
    assert not await world.has(ALICE, "revenue grew")
    assert await world.has(ALICE, "cyber risk")  # the other file is untouched
    # and granting access back restores it
    world.harness.perms["f1"] = [AccessEntry(principal_type="user", principal_id="bob@x.com")]
    await world.service.sync(src.source_id, ALICE)
    assert await world.has(BOB, "revenue grew")
    assert not await world.has(ALICE, "revenue grew")


async def test_access_refresh_error_keeps_previous_acl_and_reports(world):
    src, _ = await registered(world)
    world.harness.fail_items["f1"] = RuntimeError("perm api down")
    r = await world.service.sync(src.source_id, ALICE)
    assert any(i.status == "failed" and i.item_key == "d1:f1" for i in r.items)
    assert await world.has(ALICE, "revenue grew")  # not widened, not blanked


async def test_cursor_stored_only_after_success(world):
    src, _ = await registered(world)
    assert (await world.service.get(src.source_id, ALICE)).cursor == "cur-next"  # baseline from ingest
    h = world.harness
    h.update("f1", md("Revenue changed again"), "e-f1-2")
    h.fail_items["f1"] = RuntimeError("download failed")
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    r = await world.service.sync(src.source_id, ALICE)
    assert r.count("failed") == 1 and not r.cursor_stored
    got = await world.service.get(src.source_id, ALICE)
    assert got.cursor == "cur-next" and got.status == "degraded"
    # retry succeeds and the cursor advances
    del h.fail_items["f1"]
    h.delta_script = [OperationResult(connector="m365", operation="delta",
                                      files=[h.files["m365"]["f1"]], next_cursor="cur-2")]
    r = await world.service.sync(src.source_id, ALICE)
    assert r.cursor_stored and (await world.service.get(src.source_id, ALICE)).cursor == "cur-2"
    assert await world.has(ALICE, "changed again")


async def test_delta_sync_handles_deletes_and_does_not_resolve_again(world):
    src, _ = await registered(world)
    h = world.harness
    before = h.op_count("list_children")
    h.delta_script = [OperationResult(connector="m365", operation="delta", deleted_ids=["f2"], next_cursor="c3")]
    r = await world.service.sync(src.source_id, ALICE)
    assert {i.item_key: i.status for i in r.items} == {"d1:f2": "deleted"}
    assert h.op_count("list_children") == before
    assert not await world.has(ALICE, "cyber risk")


async def test_truncated_enumeration_does_not_delete(world):
    world.folder()
    src = await world.service.register(link_ref(options={"max_items": 1}), ALICE)
    await world.service.ingest(src.source_id, ALICE)
    r = await world.service.sync(src.source_id, ALICE, full=True)
    assert r.count("deleted") == 0 and any("truncated" in w for w in r.warnings)


async def test_frozen_source_is_untouched(world):
    src, _ = await registered(world)
    await world.service.freeze(src.source_id, ALICE)
    h = world.harness
    h.perms["f1"] = []
    h.update("f2", md("Changed after freeze"), "e-f2-2")
    calls = len(h.calls)
    r = await world.service.sync(src.source_id, ALICE)
    assert r.frozen and r.items == [] and len(h.calls) == calls
    assert await world.has(ALICE, "revenue grew")  # old state intact
    assert (await world.service.get(src.source_id, ALICE)).status == "frozen"
    assert (await world.service.ingest(src.source_id, ALICE)).frozen
    frozen_at_reg = await world.service.register(link_ref(frozen=True), ALICE)
    assert frozen_at_reg.frozen_at is not None


def freeze_during(world, monkeypatch, source_id, method):
    """Freeze the source while the sync is inside the given adapter call."""
    adapter = world.adapters["link"]
    real = getattr(adapter, method)

    async def call(*args):
        result = await real(*args)
        await world.service.freeze(source_id, ALICE)
        return result

    monkeypatch.setattr(adapter, method, call)


async def assert_stayed_frozen(world, source_id, report):
    got = await world.service.get(source_id, ALICE)
    assert report.frozen and not report.cursor_stored
    assert got.status == "frozen" and got.frozen_at == world.now
    assert await world.has(ALICE, "revenue grew") and await world.has(ALICE, "cyber risk")


async def test_freeze_during_listing_stops_the_running_sync(world, monkeypatch):
    src, _ = await registered(world)
    world.harness.update("f1", md("Revenue shrank in cloud"), "e-f1-2")
    world.harness.remove("m365", "f2")
    freeze_during(world, monkeypatch, src.source_id, "resolve")
    downloads = world.harness.op_count("download")
    r = await world.service.sync(src.source_id, ALICE, full=True)
    await assert_stayed_frozen(world, src.source_id, r)
    assert world.harness.op_count("download") == downloads


@pytest.mark.parametrize("new_content", [md("Revenue shrank in cloud"), b"\x00\x01binary"])
async def test_freeze_during_a_download_neither_replaces_nor_removes_the_document(world, monkeypatch, new_content):
    src, _ = await registered(world)
    world.harness.update("f1", new_content, "e-f1-2")
    freeze_during(world, monkeypatch, src.source_id, "fetch")
    r = await world.service.sync(src.source_id, ALICE, full=True)
    await assert_stayed_frozen(world, src.source_id, r)


async def test_freeze_during_an_access_read_keeps_the_previous_access(world, monkeypatch):
    src, _ = await registered(world)
    world.harness.perms["f1"] = []
    freeze_during(world, monkeypatch, src.source_id, "access")
    r = await world.service.sync(src.source_id, ALICE)
    await assert_stayed_frozen(world, src.source_id, r)


async def test_remove_deletes_documents(world):
    src, _ = await registered(world)
    await world.service.remove(src.source_id, ALICE)
    assert not await world.has(ALICE, "revenue grew")
    with pytest.raises(KeyError):
        await world.service.get(src.source_id, ALICE)


# ------------------------------------------------------------ tenant rule

async def test_cross_tenant_source_id_is_not_found(world):
    src, _ = await registered(world)
    for call in (
        world.service.get(src.source_id, CAROL),
        world.service.ingest(src.source_id, CAROL),
        world.service.sync(src.source_id, CAROL),
        world.service.freeze(src.source_id, CAROL),
        world.service.remove(src.source_id, CAROL),
    ):
        with pytest.raises(KeyError):
            await call
    with pytest.raises(KeyError):
        await world.service.get("does-not-exist", ALICE)
    assert await world.service.list(CAROL) == []


async def test_file_over_the_parse_limits_is_rejected_and_its_old_version_removed(world):
    src, _ = await registered(world)
    doc = doc_id_for("t1", src.source_id, "d1:f1")
    world.harness.update("f1", md("Revenue shrank in cloud"), "e-f1-2")
    world.retrieval._parse_limits = ParseLimits(timeout_s=0.001)

    report = await world.service.sync(src.source_id, ALICE, full=True)

    by = {i.item_key: i for i in report.items}
    assert (by["d1:f1"].status, by["d1:f1"].detail) == ("rejected", "parse_limit_exceeded")
    assert ("t1", doc) not in world.chunks._doc_acl
    assert await world.store.get_item("t1", src.source_id, "d1:f1") is None  # fetched again next time
    assert await world.has(ALICE, "cyber risk")
    assert report.cursor_stored  # a rejection is not a failure
