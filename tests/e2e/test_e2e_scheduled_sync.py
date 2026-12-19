"""Register with the user's access, then sync with the app identity, through the real harness,
token broker, plugins, source adapters and retrieval. Every sync request carries the app token."""
import base64
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from aiplane.connectors.contracts import Connection
from aiplane.connectors.egress import client_factory_for
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.oauth import TokenBroker
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.connectors.secrets import InMemorySecretStore
from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchRequest
from aiplane.genflow.source_sync import SyncRefused
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.sources import (
    ConnectorItemAdapter,
    ConnectorLinkAdapter,
    InMemorySourceStore,
    IntakePolicy,
    NamespacedIdentityMap,
    SourceRef,
    SourceService,
    StaticIdentityMap,
)
from aiplane.retrieval.store import InMemoryChunkStore
from aiplane.wiring import SourceServiceSyncer

CONFIG = Path(__file__).parents[2] / "config" / "connectors"
SECRETARY = Identity(tenant_id="t1", user_id="sec", roles=["secretary"])


async def _public(_host: str) -> list[str]:
    return ["93.184.216.34"]


class Cloud:
    """Token endpoint and drive API for one provider. Records the bearer token of every API call."""

    def __init__(self):
        self.body = b"# Liquidity paper\n\nThe liquidity coverage ratio fell because of deposit outflows.\n"
        self.version = 1
        self.shared = True
        self.changed = False
        self.bearers: list[str | None] = []
        self.hidden = False  # a second file in the folder that only the app identity can open

    def token(self, request: httpx.Request) -> httpx.Response | None:
        if request.method != "POST" or not request.url.path.endswith("/token"):
            return None
        form = dict(httpx.QueryParams(request.content.decode()))
        app = form["grant_type"] == "client_credentials" or (
            form["grant_type"].endswith("jwt-bearer") and "requested_token_use" not in form)
        return httpx.Response(200, json={"access_token": "app-AT" if app else "user-AT", "expires_in": 3600})


class Graph(Cloud):
    link = "https://contoso.sharepoint.com/sites/board/Shared%20Documents/Q3"

    def __call__(self, request):
        if response := self.token(request):
            return response
        path = request.url.path
        if path == "/dl":
            assert "authorization" not in request.headers
            return httpx.Response(200, content=self.body, headers={"content-type": "text/markdown"})
        self.bearers.append(request.headers.get("authorization"))
        paper = {"id": "P1", "name": "liquidity.md", "size": len(self.body), "eTag": f"v{self.version}",
                 "file": {"mimeType": "text/markdown"}, "parentReference": {"driveId": "d1", "id": "F1"}}
        if path.startswith("/v1.0/shares/"):
            assert base64.urlsafe_b64decode(path.split("/")[3][2:] + "==").decode() == self.link
            return httpx.Response(200, json={"id": "F1", "name": "Q3", "folder": {},
                                             "parentReference": {"driveId": "d1", "id": "ROOT"}})
        if path == "/v1.0/drives/d1/items/F1/children":
            app_sees_more = self.hidden and self.bearers[-1] == "Bearer app-AT"
            secret = {**paper, "id": "P2", "name": "secret.md"}
            return httpx.Response(200, json={"value": [paper, secret] if app_sees_more else [paper]})
        if path == "/v1.0/drives/d1/items/P2":
            return httpx.Response(200, json={**paper, "id": "P2", "name": "secret.md"})
        if path == "/v1.0/drives/d1/items/P2/content":
            return httpx.Response(302, headers={"location": "https://contoso.sharepoint.com/dl"})
        if path == "/v1.0/drives/d1/items/P1":
            return httpx.Response(200, json=paper)
        if path == "/v1.0/drives/d1/items/P1/content":
            return httpx.Response(302, headers={"location": "https://contoso.sharepoint.com/dl"})
        if path == "/v1.0/drives/d1/items/P1/permissions":
            grants = [{"id": "1", "roles": ["read"], "grantedToV2": {"group": {"id": "grp-board"}}}]
            return httpx.Response(200, json={"value": grants if self.shared else []})
        if path.endswith("/delta"):
            return httpx.Response(200, json={
                "value": [paper] if self.changed else [],
                "@odata.deltaLink": "https://graph.microsoft.com/v1.0/drives/d1/items/F1/delta?token=T1"})
        return httpx.Response(404, json={})


class Drive(Cloud):
    link = "https://drive.google.com/drive/folders/1FolderIdAbcdef"

    def __call__(self, request):
        if response := self.token(request):
            return response
        path = request.url.path.removeprefix("/drive/v3")
        self.bearers.append(request.headers.get("authorization"))
        paper = {"id": "1PaperIdAbcdef", "name": "liquidity.md", "mimeType": "text/markdown",
                 "md5Checksum": f"v{self.version}", "parents": ["1FolderIdAbcdef"]}
        if path == "/files/1FolderIdAbcdef":
            return httpx.Response(200, json={"id": "1FolderIdAbcdef", "name": "Q3",
                                             "mimeType": "application/vnd.google-apps.folder"})
        if path == "/files":
            return httpx.Response(200, json={"files": [paper]})
        if path == "/files/1PaperIdAbcdef":
            if request.url.params.get("alt") == "media":
                return httpx.Response(200, content=self.body, headers={"content-type": "text/markdown"})
            return httpx.Response(200, json=paper)
        if path == "/files/1PaperIdAbcdef/permissions":
            grants = [{"id": "1", "type": "group", "emailAddress": "grp-board", "role": "reader"}]
            return httpx.Response(200, json={"permissions": grants if self.shared else []})
        if path == "/changes/startPageToken":
            return httpx.Response(200, json={"startPageToken": "1"})
        if path == "/changes":
            changes = [{"fileId": paper["id"], "file": paper}] if self.changed else []
            return httpx.Response(200, json={"changes": changes, "newStartPageToken": "2"})
        return httpx.Response(404, json={})


class World:
    def __init__(self, provider: str):
        self.cloud = Graph() if provider == "m365" else Drive()
        manifests = [load_manifest(CONFIG / f"{n}.yaml") for n in (provider, f"{provider}_app")]
        registry = ManifestRegistry()
        for m in manifests:
            registry.approve(m, "admin")
        settings = {"entra_tenant": "contoso", "redirect_uri": "https://app.example.com/cb"}
        connections = InMemoryConnectionStore([
            Connection(connection_id="c1", tenant_id="t1", connector=provider, version="1",
                       allowed_roles=["secretary"], secret_ref="s/c1",
                       settings={**settings, "sync_connection_id": "app"}),
            Connection(connection_id="app", tenant_id="t1", connector=f"{provider}_app", version="1",
                       secret_ref="s/app", settings=settings),
        ])
        pem = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
        secrets = {"s/c1/client_id": "u", "s/c1/client_secret": "us", "s/app/client_id": "robot"}
        if provider == "m365":
            secrets["s/app/client_secret"] = "as"
        else:
            secrets["s/app/private_key"] = pem
            secrets[f"s/c1/users/{TokenBroker._refresh_ref('', 'sec').split('/')[2]}/refresh"] = "rt"
        transport = httpx.MockTransport(self.cloud)
        self.audit = InMemoryAuditSink()
        self.harness = DefaultConnectorHarness(
            registry, connections,
            TokenBroker(InMemorySecretStore(secrets), client_factory_for(transport, _public)),
            self.audit, transport=transport, resolver=_public,
        )
        self.retrieval = RetrievalService(
            InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"),
            InMemoryPrincipalResolver({("t1", "director"): {"g:board"}}),
        )
        self.store = InMemorySourceStore()

    def sources(self, harness, identity_map=None) -> SourceService:
        return SourceService(
            self.retrieval,
            {"link": ConnectorLinkAdapter(harness), "connector": ConnectorItemAdapter(harness)},
            self.store,
            identity_map or StaticIdentityMap(users={}, groups={"grp-board": "g:board"}, domain_principal=None),
            IntakePolicy(),
        )

    async def found(self, needle: str) -> bool:
        hits = await self.retrieval.search(SearchRequest(tenant_id="t1", user_id="director", query=needle))
        return any(needle in p.text for p in hits)

    def assert_only_the_app_identity_was_used(self):
        assert self.cloud.bearers and set(self.cloud.bearers) == {"Bearer app-AT"}
        assert {(r.connection_id, r.connector.endswith("_app"), r.user_id, r.outcome)
                for r in self.audit.records} == {("app", True, "__source_sync__", "ok")}


@pytest.mark.parametrize("provider", ["m365", "google_workspace"])
async def test_link_registered_by_a_user_is_synced_by_the_app(provider):
    world = World(provider)
    source = await world.sources(world.harness).register(
        SourceRef(kind="link", uri=world.cloud.link, connection_id="c1"), SECRETARY, user_token="host-jwt")
    assert set(world.cloud.bearers) == {"Bearer user-AT"}
    assert {(r.connection_id, r.user_id) for r in world.audit.records} == {("c1", "sec")}
    world.cloud.bearers.clear()
    world.audit.records.clear()

    syncer = SourceServiceSyncer(world.sources(world.harness.scheduled_view()), world.store)
    outcome = await syncer.sync("t1", source.source_id)
    assert outcome.counts == {"ingested": 1} and outcome.cursor_stored
    assert await world.found("deposit outflows")

    # Second run goes through the change feed, then a revocation with unchanged content.
    cloud = world.cloud
    cloud.body, cloud.version, cloud.changed = b"# Liquidity paper\n\nBuffers were rebuilt.\n", 2, True
    assert (await syncer.sync("t1", source.source_id)).counts == {"ingested": 1}
    assert await world.found("Buffers were rebuilt")
    cloud.changed, cloud.shared = False, False
    await world.retrieval.invalidate_principals("t1", "director")
    assert (await syncer.sync("t1", source.source_id)).counts == {"access_updated": 1}
    assert not await world.found("Buffers were rebuilt")
    world.assert_only_the_app_identity_was_used()


@pytest.mark.parametrize("provider,principal", [
    ("m365", "entra:group:grp-board"), ("google_workspace", "google:group:grp-board"),
])
async def test_the_app_identity_maps_grants_to_the_same_provider_principals(provider, principal):
    world = World(provider)
    source = await world.sources(world.harness).register(
        SourceRef(kind="link", uri=world.cloud.link, connection_id="c1"), SECRETARY, user_token="host-jwt")
    harness = world.harness.scheduled_view()
    await SourceServiceSyncer(world.sources(harness, NamespacedIdentityMap()), world.store).sync("t1", source.source_id)
    [item] = await world.store.list_items("t1", source.source_id)
    assert item.principals == [principal]


@pytest.mark.parametrize("kind", ["link", "connector"])
async def test_an_assigned_source_of_an_administrator_is_synced_and_keeps_its_access(kind):
    world = World("m365")
    uri = world.cloud.link if kind == "link" else "connector://c1/download?drive_id=d1&item_id=P1"
    ref = SourceRef(kind=kind, uri=uri, connection_id="c1" if kind == "link" else None,
                    access_mode="assigned", assigned_principals=["g:board"])
    source = await world.sources(world.harness).register(
        ref, SECRETARY, user_token="host-jwt", schedule_assigned=True)
    world.cloud.bearers.clear()
    world.audit.records.clear()

    syncer = SourceServiceSyncer(
        world.sources(world.harness.scheduled_view(), NamespacedIdentityMap()), world.store)
    assert (await syncer.sync("t1", source.source_id)).counts == {"ingested": 1}
    world.cloud.version, world.cloud.shared = 2, False
    await syncer.sync("t1", source.source_id)
    [item] = await world.store.list_items("t1", source.source_id)
    assert item.principals == ["g:board"]  # the source's own grants never replace it
    assert not [r for r in world.audit.records if r.operation == "permissions"]
    assert await world.found("deposit outflows")
    world.assert_only_the_app_identity_was_used()


async def test_assigned_link_is_not_synced_by_the_app():
    """The app can list files the registrar cannot open; assigned access would expose them."""
    world = World("m365")
    world.cloud.hidden = True
    ref = SourceRef(kind="link", uri=world.cloud.link, connection_id="c1",
                    access_mode="assigned", assigned_principals=["g:board"])
    source = await world.sources(world.harness).register(ref, SECRETARY, user_token="host-jwt")
    world.cloud.bearers.clear()

    syncer = SourceServiceSyncer(world.sources(world.harness.scheduled_view()), world.store)
    with pytest.raises(SyncRefused, match="assigned_source_needs_user"):
        await syncer.sync("t1", source.source_id)
    assert world.cloud.bearers == []
    assert await world.store.list_items("t1", source.source_id) == []
    assert not await world.found("deposit outflows")


async def test_assigned_connector_item_is_not_synced_by_the_app():
    world = World("m365")
    ref = SourceRef(kind="connector", uri="connector://c1/download?drive_id=d1&item_id=P1",
                    access_mode="assigned", assigned_principals=["g:board"])
    source = await world.sources(world.harness).register(ref, SECRETARY, user_token="host-jwt")
    world.cloud.bearers.clear()
    world.audit.records.clear()

    syncer = SourceServiceSyncer(world.sources(world.harness.scheduled_view()), world.store)
    with pytest.raises(SyncRefused, match="assigned_source_needs_user"):
        await syncer.sync("t1", source.source_id)
    assert world.cloud.bearers == [] and world.audit.records == []
    assert await world.store.list_items("t1", source.source_id) == []
    assert not await world.found("deposit outflows")
