"""Shared fixtures for connector tests: fake Graph and Drive servers shaped like the documented responses."""
from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import httpx

from aiplane.connectors.contracts import Connection
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.core.models import Identity

CONFIG = Path(__file__).parents[2] / "config" / "connectors"
TENANT = "t1"
IDENT = Identity(tenant_id=TENANT, user_id="u1", roles=["member"])


async def public(_host: str) -> list[str]:
    return ["93.184.216.34"]


class StubBroker:
    def __init__(self, token: str = "tok-123"):
        self.token, self.calls = token, []

    async def access_token(self, manifest, connection, identity, *, user_token=None) -> str:
        self.calls.append((manifest.name, identity.user_id, user_token))
        return self.token


def m365_manifest():
    return load_manifest(CONFIG / "m365.yaml")


def google_manifest():
    return load_manifest(CONFIG / "google_workspace.yaml")


def conn(manifest, cid="c1", tenant=TENANT, roles=("member",), enabled=True, **settings) -> Connection:
    return Connection(
        connection_id=cid, tenant_id=tenant, connector=manifest.name, version=manifest.version,
        enabled=enabled, allowed_roles=list(roles), secret_ref=f"s/{cid}",
        settings={"entra_tenant": "contoso.onmicrosoft.com", "redirect_uri": "https://app.example.com/cb", **settings},
    )


def build(manifest, handler=None, *, connections=None, broker=None, audit=None, clock=None, approve=True, **kw):
    registry = ManifestRegistry()
    if approve:
        registry.approve(manifest, "tester")
    store = InMemoryConnectionStore(connections if connections is not None else [conn(manifest)])
    audit = audit or InMemoryAuditSink()
    transport = httpx.MockTransport(handler) if handler else None
    extra = {"clock": clock} if clock else {}
    h = DefaultConnectorHarness(
        registry, store, broker or StubBroker(), audit, transport=transport, resolver=public, **extra, **kw
    )
    return h, audit, registry, store


# ---------------------------------------------------------------- Microsoft Graph fake

def share_id(url: str) -> str:
    return "u!" + base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")


ITEM = {
    "id": "01ITEM", "name": "Budget 2025.xlsx", "size": 20480, "webUrl": "https://contoso.sharepoint.com/sites/f/Budget.xlsx",
    "eTag": "\"{ABC},3\"", "lastModifiedDateTime": "2025-01-02T03:04:05Z",
    "file": {"mimeType": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
    "parentReference": {"driveId": "b!drive1", "id": "01PARENT"},
}
FOLDER = {
    "id": "01FOLDER", "name": "Finance", "webUrl": "https://contoso.sharepoint.com/sites/f/Finance",
    "folder": {"childCount": 3}, "parentReference": {"driveId": "b!drive1", "id": "01ROOT"},
}


class Graph:
    """Records requests; answers like Microsoft Graph v1.0 as documented."""

    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.search_bodies: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        host, path = request.url.host, request.url.path
        if host.endswith("sharepoint.com") and path == "/download":
            return httpx.Response(200, content=b"PK\x03\x04bytes", headers={"content-type": "application/octet-stream"})
        assert host == "graph.microsoft.com", host
        if path == "/v1.0/search/query":
            self.search_bodies.append(json.loads(request.content))
            hit = {"hitId": "01ITEM", "rank": 1, "summary": "the <c0>budget</c0> for 2025",
                   "resource": {**ITEM, "@odata.type": "#microsoft.graph.driveItem"}}
            hit2 = {"hitId": "01F2", "rank": 2, "summary": "plan", "resource": {**FOLDER}}
            return httpx.Response(200, json={"value": [{"searchTerms": ["budget"], "hitsContainers": [
                {"hits": [hit, hit2], "total": 2, "moreResultsAvailable": False}]}]})
        if path.startswith("/v1.0/shares/") and path.endswith("/driveItem"):
            url = base64.urlsafe_b64decode(path.split("/")[3][2:] + "==").decode()
            return httpx.Response(200, json=FOLDER if "Finance" in url else ITEM)
        if path == "/v1.0/drives/b!drive1/items/01FOLDER/children":
            if request.url.params.get("$skiptoken") == "p2":
                return httpx.Response(200, json={"value": [{**ITEM, "id": "01B", "name": "b.docx"}]})
            return httpx.Response(200, json={
                "value": [ITEM, FOLDER],
                "@odata.nextLink": "https://graph.microsoft.com/v1.0/drives/b!drive1/items/01FOLDER/children?$skiptoken=p2",
            })
        if path == "/v1.0/drives/b!drive1/items/01ITEM":
            return httpx.Response(200, json=ITEM)
        if path == "/v1.0/drives/b!drive1/items/01ITEM/content":
            return httpx.Response(302, headers={"location": "https://contoso-my.sharepoint.com/download?tempauth=abc"})
        if path == "/v1.0/drives/b!drive1/items/01ITEM/permissions":
            return httpx.Response(200, json={"value": [
                {"id": "1", "roles": ["write"], "grantedToV2": {"user": {"id": "U-1", "displayName": "Robin"}}},
                {"id": "2", "roles": ["read"], "link": {"type": "view", "scope": "anonymous", "webUrl": "https://x/y"}},
                {"id": "3", "roles": ["read"], "link": {"type": "view", "scope": "organization", "webUrl": "https://x/z"}},
                {"id": "4", "roles": ["read"], "grantedToV2": {"group": {"id": "G-1", "displayName": "Finance"}}},
                {"id": "5", "roles": ["read"], "link": {"type": "view", "scope": "users", "webUrl": "https://x/q"},
                 "grantedToIdentitiesV2": [{"user": {"id": "U-2", "displayName": "Misty"}}]},
            ]})
        if path == "/v1.0/drives/b!drive1/root/delta":
            if request.url.params.get("token") == "T2":
                return httpx.Response(200, json={"value": [], "@odata.deltaLink": "https://graph.microsoft.com/v1.0/drives/b!drive1/root/delta?token=T3"})
            return httpx.Response(200, json={
                "value": [ITEM, {"id": "01GONE", "name": "old.txt", "deleted": {}}],
                "@odata.nextLink": "https://graph.microsoft.com/v1.0/drives/b!drive1/root/delta?token=T2",
            })
        return httpx.Response(404, json={"error": {"code": "itemNotFound"}})


# ---------------------------------------------------------------- Google Drive fake

GFILE = {"id": "1AbCdEfGhIjKlMn", "name": "Plan", "mimeType": "application/vnd.google-apps.document",
         "webViewLink": "https://docs.google.com/document/d/1AbCdEfGhIjKlMn/edit", "version": "12",
         "modifiedTime": "2025-01-02T03:04:05.000Z", "parents": ["0FolderIdParent"]}
GPDF = {"id": "1PdfFileIdXyz", "name": "scan.pdf", "mimeType": "application/pdf", "size": "5120",
        "webViewLink": "https://drive.google.com/file/d/1PdfFileIdXyz/view", "md5Checksum": "abc123",
        "modifiedTime": "2025-01-03T00:00:00.000Z", "parents": ["0FolderIdParent"]}
GFOLDER = {"id": "0FolderIdParent", "name": "Team", "mimeType": "application/vnd.google-apps.folder",
           "webViewLink": "https://drive.google.com/drive/folders/0FolderIdParent"}


class Drive:
    def __init__(self):
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert request.url.host == "www.googleapis.com", request.url.host
        path, p = request.url.path, request.url.params
        if path == "/drive/v3/files":
            q = p.get("q", "")
            if "in parents" in q:
                if p.get("pageToken") == "NEXT":
                    return httpx.Response(200, json={"files": [GPDF]})
                return httpx.Response(200, json={"files": [GFILE, GFOLDER], "nextPageToken": "NEXT"})
            return httpx.Response(200, json={"files": [GFILE, GPDF]})
        if path == "/drive/v3/files/1AbCdEfGhIjKlMn":
            return httpx.Response(200, json=GFILE)
        if path == "/drive/v3/files/0FolderIdParent":
            return httpx.Response(200, json=GFOLDER)
        if path == "/drive/v3/files/1AbCdEfGhIjKlMn/export":
            return httpx.Response(200, content=b"DOCXBYTES", headers={"content-type": p.get("mimeType", "")})
        if path == "/drive/v3/files/1PdfFileIdXyz":
            if p.get("alt") == "media":
                return httpx.Response(200, content=b"%PDF-1.7", headers={"content-type": "application/pdf"})
            return httpx.Response(200, json=GPDF)
        if path == "/drive/v3/files/1PdfFileIdXyz/permissions":
            return httpx.Response(200, json={"permissions": [
                {"id": "p1", "type": "user", "emailAddress": "a@x.com", "role": "writer"},
                {"id": "p2", "type": "group", "emailAddress": "g@x.com", "role": "reader"},
                {"id": "p3", "type": "domain", "domain": "x.com", "role": "reader"},
                {"id": "anyoneWithLink", "type": "anyone", "role": "reader"},
            ]})
        if path == "/drive/v3/changes/startPageToken":
            return httpx.Response(200, json={"kind": "drive#startPageToken", "startPageToken": "100"})
        if path == "/drive/v3/changes":
            if p.get("pageToken") == "100":
                return httpx.Response(200, json={"changes": [
                    {"removed": False, "fileId": GPDF["id"], "file": GPDF},
                    {"removed": True, "fileId": "1GoneFileIdXyz"},
                    {"removed": False, "fileId": "1TrashedIdXyz", "file": {"id": "1TrashedIdXyz", "name": "t", "trashed": True}},
                ], "nextPageToken": "101"})
            return httpx.Response(200, json={"changes": [], "newStartPageToken": "102"})
        return httpx.Response(404, json={"error": {"code": 404}})
