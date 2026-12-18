import httpx
import pytest
from connectors_helpers import (
    GFILE,
    IDENT,
    ITEM,
    Drive,
    Graph,
    build,
    conn,
    google_manifest,
    m365_manifest,
    share_id,
)

from aiplane.connectors.contracts import ConnectorDenied, OperationResult
from aiplane.connectors.errors import InvalidArguments, UpstreamError
from aiplane.connectors.plugins.google_workspace import parse_drive_url
from aiplane.connectors.plugins.m365 import encode_share_url, map_permissions

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def m365():
    g = Graph()
    h, audit, *_ = build(m365_manifest(), g)
    return h, g, audit


async def call(h, op, args):
    return await h.invoke(IDENT, "c1", op, args)


# ---------------------------------------------------------------- Microsoft 365

async def test_m365_search_files():
    h, g, _ = m365()
    res = await call(h, "search_files", {"query": 'budget" OR path:secret', "size": 10})
    body = g.search_bodies[0]["requests"][0]
    assert body["entityTypes"] == ["driveItem"] and body["size"] == 10
    assert body["query"]["queryString"] == '"budget  OR path:secret"'     # quote cannot be closed by user text
    assert g.requests[0].headers["authorization"] == "Bearer tok-123"
    assert [p.text for p in res.passages] == ["the budget for 2025", "plan"]       # <c0> tags stripped
    p = res.passages[0]
    assert p.citation.doc_id == "01ITEM" and p.citation.external_source == "m365" and p.citation.heading_path == ["Budget 2025.xlsx"]
    assert p.score > res.passages[1].score
    f = res.files[0]
    assert (f.item_id, f.drive_id, f.parent_id, f.size, f.media_type, f.is_folder) == ("01ITEM", "b!drive1", "01PARENT", 20480, XLSX, False)
    assert f.etag == ITEM["eTag"] and f.web_url.endswith("Budget.xlsx") and f.modified_at
    assert res.files[1].is_folder is True


async def test_m365_search_size_optional_and_validated():
    h, g, _ = m365()
    await call(h, "search_files", {"query": "q"})
    assert "size" not in g.search_bodies[0]["requests"][0]
    for bad in ({"query": ""}, {"query": "q", "size": 0}, {"query": "q", "size": 500}, {"size": 3}, {"query": "q", "x": 1}):
        with pytest.raises(InvalidArguments):
            await call(h, "search_files", bad)


async def test_m365_resolve_link_encoding_and_shapes():
    assert encode_share_url("https://contoso.sharepoint.com/:f:/s/x?e=1") == share_id("https://contoso.sharepoint.com/:f:/s/x?e=1")
    assert "=" not in encode_share_url("https://a.example.com/ab") and encode_share_url("https://a.example.com/").startswith("u!")
    with pytest.raises(InvalidArguments):
        encode_share_url("file:///etc/passwd")
    h, g, _ = m365()
    url = "https://contoso.sharepoint.com/sites/f/Shared Documents/Budget.xlsx?web=1"
    res = await call(h, "resolve_link", {"url": url})
    assert g.requests[0].url.path == f"/v1.0/shares/{share_id(url)}/driveItem"
    assert [f.item_id for f in res.files] == ["01ITEM"] and res.content is None
    res = await call(h, "resolve_link", {"url": "https://contoso.sharepoint.com/sites/f/Finance"})
    assert res.files[0].is_folder and res.files[0].name == "Finance" and res.files[0].drive_id == "b!drive1"


async def test_m365_list_children_pagination_via_cursor():
    h, _g, _ = m365()
    page1 = await call(h, "list_children", {"drive_id": "b!drive1", "item_id": "01FOLDER"})
    assert [f.item_id for f in page1.files] == ["01ITEM", "01FOLDER"] and page1.next_cursor.endswith("skiptoken=p2")
    page2 = await call(h, "list_children", {"drive_id": "b!drive1", "item_id": "01FOLDER", "cursor": page1.next_cursor})
    assert [f.name for f in page2.files] == ["b.docx"] and page2.next_cursor is None


async def test_m365_cursor_cannot_point_elsewhere():
    h, g, _ = m365()
    for evil in ("https://evil.example.net/x", "http://graph.microsoft.com/x", "https://graph.microsoft.com.evil.net/x"):
        with pytest.raises(InvalidArguments):
            await call(h, "list_children", {"drive_id": "d", "item_id": "i", "cursor": evil})
    assert g.requests == []


async def test_m365_download_follows_redirect_without_token():
    h, g, _ = m365()
    res = await call(h, "download", {"drive_id": "b!drive1", "item_id": "01ITEM"})
    assert res.content == b"PK\x03\x04bytes" and res.content_type == "application/octet-stream"
    assert res.files[0].etag == ITEM["eTag"] and res.files[0].item_id == "01ITEM"
    meta, content, cdn = g.requests
    assert meta.headers["authorization"] == "Bearer tok-123" and content.headers["authorization"] == "Bearer tok-123"
    assert cdn.url.host == "contoso-my.sharepoint.com" and "authorization" not in cdn.headers


async def test_m365_download_rejects_traversal_and_oversize_and_foreign_redirect():
    h, _g, _ = m365()
    with pytest.raises(InvalidArguments):
        await call(h, "download", {"drive_id": "d", "item_id": "../x"})

    def handler(request):
        if request.url.path.endswith("/content"):
            return httpx.Response(302, headers={"location": "https://evil.example.net/x"})
        return httpx.Response(200, json=ITEM)
    h, *_ = build(m365_manifest(), handler)
    with pytest.raises(ConnectorDenied):
        await call(h, "download", {"drive_id": "d", "item_id": "i"})

    m = m365_manifest()
    m.operation("download").max_response_bytes = 10
    h, *_ = build(m, Graph())
    from aiplane.connectors.errors import ResponseTooLarge
    with pytest.raises(ResponseTooLarge):
        await call(h, "download", {"drive_id": "b!drive1", "item_id": "01ITEM"})


async def test_m365_permissions_mapping():
    h, _g, _ = m365()
    res = await call(h, "permissions", {"drive_id": "b!drive1", "item_id": "01ITEM"})
    got = {(a.principal_type, a.principal_id, a.role) for a in res.access}
    assert got == {
        ("user", "U-1", "write"), ("anyone", "anyone", "read"), ("domain", "contoso.onmicrosoft.com", "read"),
        ("group", "G-1", "read"), ("user", "U-2", "read"),
    }
    assert res.raw is None


def test_map_permissions_ignores_unknown_shapes():
    assert map_permissions([{"roles": ["read"], "link": {"type": "view", "scope": "existingAccess"}}, {}], {}) == []


async def test_m365_delta_pages_deleted_and_final_cursor():
    h, _g, _ = m365()
    first = await call(h, "delta", {"drive_id": "b!drive1"})
    assert [f.item_id for f in first.files] == ["01ITEM"] and first.deleted_ids == ["01GONE"]
    assert first.next_cursor == "more:https://graph.microsoft.com/v1.0/drives/b!drive1/root/delta?token=T2"
    last = await call(h, "delta", {"drive_id": "b!drive1", "cursor": first.next_cursor})
    assert last.files == [] and last.next_cursor.startswith("done:") and last.next_cursor.endswith("token=T3")


async def test_m365_delta_with_item_uses_item_path():
    h, g, _ = m365()
    with pytest.raises(UpstreamError):  # the fake serves only root delta: item-scoped delta is UNVERIFIED upstream
        await call(h, "delta", {"drive_id": "b!drive1", "item_id": "01FOLDER"})
    assert g.requests[0].url.path == "/v1.0/drives/b!drive1/items/01FOLDER/delta"


# ---------------------------------------------------------------- Google Workspace

def google():
    d = Drive()
    m = google_manifest()
    h, audit, *_ = build(m, d, connections=[conn(m)])
    return h, d, audit


async def test_google_search_escapes_query():
    h, d, _ = google()
    res = await call(h, "search_files", {"query": "it's a \\ trap' or name contains '", "size": 5})
    q = d.requests[0].url.params["q"]
    assert q == "fullText contains 'it\\'s a \\\\ trap\\' or name contains \\'' and trashed = false"
    assert d.requests[0].url.params["pageSize"] == "5" and d.requests[0].url.params["supportsAllDrives"] == "true"
    assert [p.text for p in res.passages] == ["Plan", "scan.pdf"]
    assert res.files[0].drive_id is None and res.files[1].size == 5120 and res.files[1].etag == "abc123"
    assert res.files[0].etag == "12" and res.files[0].parent_id == "0FolderIdParent"


@pytest.mark.parametrize("url,expected", [
    ("https://docs.google.com/document/d/1AbCdEfGhIjKlMn/edit?usp=sharing", "1AbCdEfGhIjKlMn"),
    ("https://docs.google.com/spreadsheets/d/1AbCdEfGhIjKlMn/edit#gid=0", "1AbCdEfGhIjKlMn"),
    ("https://docs.google.com/presentation/d/1AbCdEfGhIjKlMn/edit", "1AbCdEfGhIjKlMn"),
    ("https://docs.google.com/document/u/1/d/1AbCdEfGhIjKlMn/edit", "1AbCdEfGhIjKlMn"),
    ("https://drive.google.com/file/d/1AbCdEfGhIjKlMn/view", "1AbCdEfGhIjKlMn"),
    ("https://drive.google.com/drive/folders/0FolderIdParent?resourcekey=0-x", "0FolderIdParent"),
    ("https://drive.google.com/drive/u/0/folders/0FolderIdParent", "0FolderIdParent"),
    ("https://drive.google.com/open?id=1AbCdEfGhIjKlMn", "1AbCdEfGhIjKlMn"),
    ("https://docs.google.com/uc?id=1AbCdEfGhIjKlMn&export=download", "1AbCdEfGhIjKlMn"),
])
def test_google_url_forms(url, expected):
    assert parse_drive_url(url) == expected


@pytest.mark.parametrize("url", [
    "https://evil.example.net/document/d/1AbCdEfGhIjKlMn/edit", "http://docs.google.com/document/d/1AbCdEfGhIjKlMn",
    "https://docs.google.com/", "https://drive.google.com/drive/my-drive", "https://docs.google.com/document/d/short/edit",
    "https://u:p@docs.google.com/document/d/1AbCdEfGhIjKlMn/edit", "https://docs.google.com.evil.net/document/d/1AbCdEfGhIjKlMn",
])
def test_google_url_rejects(url):
    with pytest.raises(InvalidArguments):
        parse_drive_url(url)


async def test_google_resolve_link_calls_files_get():
    h, d, _ = google()
    res = await call(h, "resolve_link", {"url": "https://docs.google.com/document/d/1AbCdEfGhIjKlMn/edit"})
    assert d.requests[0].url.path == "/drive/v3/files/1AbCdEfGhIjKlMn"
    assert res.files[0].item_id == GFILE["id"] and not res.files[0].is_folder
    res = await call(h, "resolve_link", {"url": "https://drive.google.com/drive/folders/0FolderIdParent"})
    assert res.files[0].is_folder


async def test_google_list_children_paging_and_injection_safe_ids():
    h, d, _ = google()
    p1 = await call(h, "list_children", {"item_id": "0FolderIdParent"})
    assert d.requests[0].url.params["q"] == "'0FolderIdParent' in parents and trashed = false"
    assert p1.next_cursor == "NEXT" and p1.files[1].is_folder
    p2 = await call(h, "list_children", {"item_id": "0FolderIdParent", "cursor": "NEXT"})
    assert [f.name for f in p2.files] == ["scan.pdf"] and p2.next_cursor is None
    for evil in ("x' or '1'='1", "a b", "../x", ""):
        with pytest.raises(InvalidArguments):
            await call(h, "list_children", {"item_id": evil})


async def test_google_download_exports_native_and_media_for_others():
    h, d, _ = google()
    doc = await call(h, "download", {"item_id": "1AbCdEfGhIjKlMn"})
    exp = d.requests[1]
    assert exp.url.path.endswith("/export") and exp.url.params["mimeType"].endswith("wordprocessingml.document")
    assert doc.content == b"DOCXBYTES" and doc.content_type.endswith("wordprocessingml.document")
    assert doc.files[0].name == "Plan.docx" and doc.files[0].media_type == doc.content_type
    pdf = await call(h, "download", {"item_id": "1PdfFileIdXyz"})
    assert d.requests[-1].url.params["alt"] == "media" and pdf.content == b"%PDF-1.7" and pdf.content_type == "application/pdf"
    assert pdf.files[0].etag == "abc123"


@pytest.mark.parametrize("mime,ext", [
    ("application/vnd.google-apps.spreadsheet", "spreadsheetml.sheet"),
    ("application/vnd.google-apps.presentation", "presentationml.presentation"),
])
async def test_google_export_formats(mime, ext):
    seen = []

    def handler(request):
        seen.append(request)
        if request.url.path.endswith("/export"):
            return httpx.Response(200, content=b"X")
        return httpx.Response(200, json={**GFILE, "mimeType": mime})
    h, *_ = build(google_manifest(), handler)
    await call(h, "download", {"item_id": "1AbCdEfGhIjKlMn"})
    assert seen[1].url.params["mimeType"].endswith(ext)


async def test_google_download_refuses_unexportable_native_types():
    def handler(request):
        return httpx.Response(200, json={**GFILE, "mimeType": "application/vnd.google-apps.form"})
    h, *_ = build(google_manifest(), handler)
    with pytest.raises(InvalidArguments):
        await call(h, "download", {"item_id": "1AbCdEfGhIjKlMn"})


async def test_google_permissions_mapping():
    h, _d, _ = google()
    res = await call(h, "permissions", {"item_id": "1PdfFileIdXyz"})
    assert {(a.principal_type, a.principal_id, a.role) for a in res.access} == {
        ("user", "a@x.com", "writer"), ("group", "g@x.com", "reader"), ("domain", "x.com", "reader"),
        ("anyone", "anyoneWithLink", "reader"),
    }


async def test_google_delta_bootstrap_pages_and_deletions():
    h, d, _ = google()
    boot = await call(h, "delta", {})
    assert boot.files == [] and boot.next_cursor == "done:100" and d.requests[0].url.path.endswith("startPageToken")
    page = await call(h, "delta", {"cursor": boot.next_cursor})
    assert d.requests[-1].url.params["pageToken"] == "100" and d.requests[-1].url.params["includeRemoved"] == "true"
    assert [f.item_id for f in page.files] == ["1PdfFileIdXyz"]
    assert page.deleted_ids == ["1GoneFileIdXyz", "1TrashedIdXyz"] and page.next_cursor == "more:101"
    end = await call(h, "delta", {"cursor": page.next_cursor})
    assert d.requests[-1].url.params["pageToken"] == "101"
    assert end.next_cursor == "done:102" and end.files == []


async def test_no_secret_or_token_in_any_result_or_audit():
    h, _g, audit = m365()
    out = []
    for op, args in (("search_files", {"query": "q"}), ("permissions", {"drive_id": "b!drive1", "item_id": "01ITEM"}),
                     ("download", {"drive_id": "b!drive1", "item_id": "01ITEM"})):
        r = await call(h, op, args)
        assert isinstance(r, OperationResult)
        out.append(r.model_dump_json(exclude={"content"}))
    out += [x.model_dump_json() for x in audit.records]
    assert "tok-123" not in "".join(out)
