"""Seam test: the real connector harness (m365 manifest and plugin, fake Graph responses)
feeding the real source service and retrieval. Proves a SharePoint folder link becomes
searchable content whose access mirrors the source's permissions."""
import base64
from pathlib import Path

import httpx

from aiplane.connectors.contracts import Connection
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchRequest
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.sources import (
    ConnectorLinkAdapter,
    InMemorySourceStore,
    IntakePolicy,
    NamespacedIdentityMap,
    SourceRef,
    SourceService,
    StaticIdentityMap,
)
from aiplane.retrieval.store import InMemoryChunkStore

LINK = "https://contoso.sharepoint.com/sites/board/Shared%20Documents/Q3"
FOLDER = {"id": "F1", "name": "Q3", "webUrl": LINK, "folder": {"childCount": 1},
          "parentReference": {"driveId": "d1", "id": "ROOT"}}
PAPER = {"id": "P1", "name": "liquidity.md", "size": 200, "eTag": "v1",
         "webUrl": LINK + "/liquidity.md", "file": {"mimeType": "text/markdown"},
         "parentReference": {"driveId": "d1", "id": "F1"}}
BODY = b"# Liquidity paper\n\nThe liquidity coverage ratio fell because of deposit outflows.\n"


class Graph:
    def __init__(self):
        self.grants = [{"id": "1", "roles": ["read"], "grantedToV2": {"group": {"id": "grp-board"}}}]
        self.download_auth: list[str | None] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.url.host.endswith("sharepoint.com") and path == "/dl":
            self.download_auth.append(request.headers.get("authorization"))
            return httpx.Response(200, content=BODY, headers={"content-type": "text/markdown"})
        if path.startswith("/v1.0/shares/"):
            decoded = base64.urlsafe_b64decode(path.split("/")[3][2:] + "==").decode()
            assert decoded == LINK
            return httpx.Response(200, json=FOLDER)
        if path == "/v1.0/drives/d1/items/F1/children":
            return httpx.Response(200, json={"value": [PAPER]})
        if path == "/v1.0/drives/d1/items/P1":
            return httpx.Response(200, json=PAPER)
        if path == "/v1.0/drives/d1/items/P1/content":
            return httpx.Response(302, headers={"location": "https://contoso.sharepoint.com/dl"})
        if path == "/v1.0/drives/d1/items/P1/permissions":
            return httpx.Response(200, json={"value": self.grants})
        if path.endswith("/delta"):
            return httpx.Response(200, json={"value": [], "@odata.deltaLink":
                                             "https://graph.microsoft.com/v1.0/drives/d1/root/delta?token=T1"})
        return httpx.Response(404, json={"error": {"code": "itemNotFound"}})


class Broker:
    async def access_token(self, manifest, connection, identity, *, user_token=None) -> str:
        return "delegated-token"


async def _public(_host: str) -> list[str]:
    return ["93.184.216.34"]


async def test_sharepoint_folder_link_is_indexed_with_mirrored_access():
    manifest = load_manifest(Path(__file__).parents[2] / "config" / "connectors" / "m365.yaml")
    registry = ManifestRegistry()
    registry.approve(manifest, "admin")
    connections = InMemoryConnectionStore([Connection(
        connection_id="c1", tenant_id="t1", connector=manifest.name, version=manifest.version,
        allowed_roles=["secretary"], secret_ref="s/c1", settings={"entra_tenant": "contoso"},
    )])
    graph, audit = Graph(), InMemoryAuditSink()
    harness = DefaultConnectorHarness(
        registry, connections, Broker(), audit, transport=httpx.MockTransport(graph), resolver=_public
    )
    resolver = InMemoryPrincipalResolver(
        {("t1", "director"): {"g:board"}, ("t1", "guest"): {"g:guests"}}
    )
    retrieval = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"), resolver)
    sources = SourceService(
        retrieval, {"link": ConnectorLinkAdapter(harness)}, InMemorySourceStore(),
        StaticIdentityMap(users={}, groups={"grp-board": "g:board"}, domain_principal=None),
        IntakePolicy(),
    )
    secretary = Identity(tenant_id="t1", user_id="sec", roles=["secretary"])

    source = await sources.register(
        SourceRef(kind="link", uri=LINK, connection_id="c1"), secretary, user_token="host-jwt"
    )
    report = await sources.ingest(source.source_id, secretary, user_token="host-jwt")
    assert [r.status for r in report.items] == ["ingested"], report

    async def found(user: str) -> bool:
        hits = await retrieval.search(SearchRequest(tenant_id="t1", user_id=user, query="liquidity coverage"))
        return bool(hits)

    assert await found("director")
    assert not await found("guest")

    # The download redirect to another host must not carry the Graph bearer token.
    assert graph.download_auth == [None]
    # Every external call was audited, and no audit record contains the token.
    assert audit.records and all("delegated-token" not in r.model_dump_json() for r in audit.records)

    # Access is revoked in SharePoint; content is unchanged. After a sync the director loses it.
    graph.grants = []
    await retrieval.invalidate_principals("t1", "director")
    report = await sources.sync(source.source_id, secretary, user_token="host-jwt", full=True)
    assert "access_updated" in [r.status for r in report.items]
    assert not await found("director")


async def test_synced_folder_is_found_by_principals_that_follow_the_naming_convention():
    manifest = load_manifest(Path(__file__).parents[2] / "config" / "connectors" / "m365.yaml")
    registry = ManifestRegistry()
    registry.approve(manifest, "admin")
    connections = InMemoryConnectionStore([Connection(
        connection_id="c1", tenant_id="t1", connector=manifest.name, version=manifest.version,
        allowed_roles=["secretary"], secret_ref="s/c1", settings={"entra_tenant": "contoso"},
    )])
    graph = Graph()
    harness = DefaultConnectorHarness(
        registry, connections, Broker(), InMemoryAuditSink(), transport=httpx.MockTransport(graph),
        resolver=_public,
    )
    resolver = InMemoryPrincipalResolver({
        ("t1", "member"): {"entra:user:oid-9", "entra:group:grp-board"},
        ("t1", "named"): {"entra:user:OID-1"},
        ("t1", "colleague"): {"entra:domain:contoso"},
        # the same ids without the prefix, or under the other provider, open nothing
        ("t1", "outsider"): {"grp-board", "OID-1", "google:group:grp-board", "entra:user:oid-1"},
    })
    retrieval = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"), resolver)
    sources = SourceService(
        retrieval, {"link": ConnectorLinkAdapter(harness)}, InMemorySourceStore(), NamespacedIdentityMap(),
        IntakePolicy(),
    )
    secretary = Identity(tenant_id="t1", user_id="sec", roles=["secretary"])
    source = await sources.register(
        SourceRef(kind="link", uri=LINK, connection_id="c1"), secretary, user_token="host-jwt"
    )
    graph.grants = [
        {"id": "1", "roles": ["read"], "grantedToV2": {"group": {"id": "grp-board"}}},
        {"id": "2", "roles": ["read"], "grantedToV2": {"user": {"id": "OID-1"}}},
        {"id": "3", "link": {"scope": "anonymous", "type": "view"}},
    ]
    report = await sources.sync(source.source_id, secretary, user_token="host-jwt", full=True)
    assert [r.status for r in report.items] == ["ingested"], report

    async def found(user: str) -> bool:
        await retrieval.invalidate_principals("t1", user)
        return bool(await retrieval.search(SearchRequest(tenant_id="t1", user_id=user, query="liquidity coverage")))

    assert await found("member") and await found("named")
    assert not await found("colleague") and not await found("outsider")  # an anonymous link widens nothing

    graph.grants = [{"id": "4", "link": {"scope": "organization", "type": "view"}}]
    await sources.sync(source.source_id, secretary, user_token="host-jwt", full=True)
    assert await found("colleague")
    assert not await found("member") and not await found("outsider")
