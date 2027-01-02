import pytest
from src_fakes import md
from src_world import (
    ALICE,
    FOLDER_URL,
    GOOGLE_URL,
    world_fixture,  # noqa: F401
)

from aiplane.connectors.contracts import ConnectorDenied
from aiplane.retrieval.sources import ConnectorLinkAdapter, SourceRef, default_router


@pytest.mark.parametrize("url,expected", [
    ("https://contoso.sharepoint.com/sites/x", "m365"),
    ("https://contoso-my.sharepoint.com/personal/a/b", "m365"),
    ("https://onedrive.live.com/?id=1", "m365"),
    ("https://1drv.ms/f/s!abc", "m365"),
    ("https://docs.google.com/document/d/1", "google_workspace"),
    ("https://drive.google.com/drive/folders/1", "google_workspace"),
    ("https://CONTOSO.SharePoint.com./x", "m365"),
])
def test_router_accepts_known_hosts(url, expected):
    assert default_router(url) == expected


@pytest.mark.parametrize("url", [
    "https://sharepoint.com.evil.example/x",
    "https://evilsharepoint.com/x",
    "https://sharepoint.com/x",  # bare apex is not *.sharepoint.com
    "https://evil.example/sharepoint.com",
    "https://evil.example/?u=drive.google.com",
    "https://drive.google.com.evil.example/",
    "https://sub.drive.google.com/",
    "https://sharepoint.com@evil.example/",
    "https://contoso.sharepoint.com@evil.example/",
    "http://contoso.sharepoint.com/x",
    "ftp://contoso.sharepoint.com/x",
    "https://contoso.sharepoint.com:8443/x",
    "//contoso.sharepoint.com/x",
    "https://xn--80ak6aa92e.com/",
    "",
])
def test_router_refuses_lookalikes_and_non_https(url):
    assert default_router(url) is None


async def test_adapter_rejects_unroutable_and_mismatched_connection(world):
    world.folder()
    a = world.adapters["link"]
    with pytest.raises(ValueError, match="https"):
        await a.resolve(SourceRef(kind="link", uri="http://contoso.sharepoint.com/x", connection_id="c-m365"), ALICE)
    with pytest.raises(ValueError, match="not supported"):
        await a.resolve(SourceRef(kind="link", uri="https://evil.example/x", connection_id="c-m365"), ALICE)
    with pytest.raises(ValueError, match="does not belong"):
        await a.resolve(SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-goog"), ALICE)
    with pytest.raises(ValueError, match="unknown connection"):
        await a.resolve(SourceRef(kind="link", uri=FOLDER_URL, connection_id="nope"), ALICE)
    assert world.harness.op_count("resolve_link") == 0  # nothing reached the connector


def _ref(**opts):
    return SourceRef(kind="link", uri=FOLDER_URL, connection_id="c-m365", options=opts)


def _big_tree(world):
    h = world.harness
    root = h.add("m365", "root", "Report", folder=True)
    h.link(FOLDER_URL, root)
    for i in range(5):  # forces paging (page size 2)
        h.add("m365", f"f{i}", f"file{i}.md", md(f"n{i}"), parent="root")
    h.add("m365", "sub", "Sub", folder=True, parent="root")
    h.add("m365", "s1", "deep.md", md("deep"), parent="sub")
    h.add("m365", "s2", "deep.txt", md("deep"), parent="sub")


async def test_folder_expansion_follows_cursors_and_recurses(world):
    _big_tree(world)
    items = await world.adapters["link"].resolve(_ref(), ALICE)
    assert sorted(i.name for i in items) == ["deep.md", "deep.txt"] + [f"file{i}.md" for i in range(5)]
    assert all(not i.file.is_folder for i in items)
    assert items[0].item_key == "d1:f0"
    assert world.harness.op_count("list_children") >= 4  # root pages + sub


async def test_recursion_off_skips_subfolders(world):
    _big_tree(world)
    items = await world.adapters["link"].resolve(_ref(recursive=False), ALICE)
    assert sorted(i.name for i in items) == [f"file{i}.md" for i in range(5)]


async def test_max_items_stops_enumeration(world):
    _big_tree(world)
    items = await world.adapters["link"].resolve(_ref(max_items=3), ALICE)
    assert len(items) == 3


async def test_include_globs_filter_files_only(world):
    _big_tree(world)
    items = await world.adapters["link"].resolve(_ref(include_globs=["*.MD"]), ALICE)
    assert sorted(i.name for i in items) == ["deep.md"] + [f"file{i}.md" for i in range(5)]


async def test_single_file_link_and_folder_cycle(world):
    h = world.harness
    f = h.add("m365", "solo", "solo.md", md("x"))
    h.link("https://contoso.sharepoint.com/solo", f)
    a = world.adapters["link"]
    items = await a.resolve(SourceRef(kind="link", uri="https://contoso.sharepoint.com/solo", connection_id="c-m365"), ALICE)
    assert [i.name for i in items] == ["solo.md"]
    # a folder that lists itself must not loop forever
    root = h.add("m365", "root", "Report", folder=True)
    h.link(FOLDER_URL, root)
    h.tree["m365"]["root"] = ["root"]
    assert await a.resolve(_ref(), ALICE) == []


async def test_google_args_have_no_drive_id(world):
    h = world.harness
    root = h.add("google_workspace", "g-root", "Folder", folder=True)
    h.link(GOOGLE_URL, root)
    h.add("google_workspace", "g1", "a.md", md("x"), parent="g-root")
    items = await ConnectorLinkAdapter(h).resolve(
        SourceRef(kind="link", uri=GOOGLE_URL, connection_id="c-goog"), ALICE)
    assert [i.item_key for i in items] == ["g1"]
    assert all("drive_id" not in args for _, op, args in h.calls if op == "list_children")


async def test_connector_errors_propagate(world):
    world.folder()
    world.harness.denied_users.add("alice")
    with pytest.raises(ConnectorDenied):
        await world.adapters["link"].resolve(_ref(), ALICE)
