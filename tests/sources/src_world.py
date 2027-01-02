"""World builder and `world` fixture shared by the source tests (imported by each test module;
there is no conftest.py because tests/retrieval already imports a module named `conftest`)."""
from __future__ import annotations

import pytest
from src_fakes import FakeHarness

from aiplane.core.adapters.memory import (
    InMemoryDocumentSource,
    InMemoryPrincipalResolver,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchRequest
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.sources import (
    ConnectorItemAdapter,
    ConnectorLinkAdapter,
    InMemoryObjectStore,
    InMemorySourceStore,
    IntakePolicy,
    ObjectStorageAdapter,
    SourceService,
    StaticIdentityMap,
    UploadSourceAdapter,
)
from aiplane.retrieval.store import InMemoryChunkStore

ALICE = Identity(tenant_id="t1", user_id="alice")
BOB = Identity(tenant_id="t1", user_id="bob")
CAROL = Identity(tenant_id="t2", user_id="carol")  # same group name, other tenant

FOLDER_URL = "https://contoso.sharepoint.com/sites/fin/Shared%20Documents/Report"
FILE_URL = "https://contoso.sharepoint.com/sites/fin/Shared%20Documents/one.md"
GOOGLE_URL = "https://drive.google.com/drive/folders/abc"


class World:
    def __init__(self) -> None:
        self.harness = FakeHarness()
        self.resolver = InMemoryPrincipalResolver({
            ("t1", "alice"): {"u:alice", "g:finance"},
            ("t1", "bob"): {"u:bob"},
            ("t2", "carol"): {"u:carol", "g:finance"},
        })
        self.chunks = InMemoryChunkStore()
        self.retrieval = RetrievalService(self.chunks, CachedEmbedder(FakeLLM(), "m"), self.resolver)
        self.documents = InMemoryDocumentSource()
        self.objects = InMemoryObjectStore()
        self.store = InMemorySourceStore()
        self.map = StaticIdentityMap(
            users={"alice@x.com": "u:alice", "bob@x.com": "u:bob"},
            groups={"grp-fin": "g:finance"},
            domain_principal="g:everyone",
        )
        self.now = 1000.0
        self.adapters = {
            "upload": UploadSourceAdapter(self.documents),
            "storage": ObjectStorageAdapter(self.objects),
            "link": ConnectorLinkAdapter(self.harness),
            "connector": ConnectorItemAdapter(self.harness),
        }
        self.service = SourceService(
            self.retrieval, self.adapters, self.store, self.map, IntakePolicy(),
            clock=lambda: self.now,
        )

    async def search(self, who: Identity, query: str) -> list:
        return await self.retrieval.search(
            SearchRequest(tenant_id=who.tenant_id, user_id=who.user_id, query=query, k=5)
        )

    async def has(self, who: Identity, needle: str) -> bool:
        """True when a search by `who` returns a passage containing `needle`. (The fake embedder
        makes every visible chunk a vector candidate, so visibility is asserted on the text.)"""
        hits = await self.retrieval.search(
            SearchRequest(tenant_id=who.tenant_id, user_id=who.user_id, query=needle, k=10))
        return any(needle.lower() in p.text.lower() for p in hits)

    def folder(self, perms=None) -> None:
        """A report folder with two files, readable by grp-fin by default."""
        from aiplane.connectors.contracts import AccessEntry
        perms = perms if perms is not None else [AccessEntry(principal_type="group", principal_id="grp-fin")]
        h = self.harness
        root = h.add("m365", "root", "Report", folder=True)
        h.link(FOLDER_URL, root)
        h.add("m365", "f1", "a.md", b"# Notes\n\nRevenue grew in cloud.\n", parent="root", perms=perms)
        h.add("m365", "f2", "b.md", b"# Notes\n\nCyber risk is the top risk.\n", parent="root", perms=perms)


@pytest.fixture(name="world")
def world_fixture() -> World:
    return World()
