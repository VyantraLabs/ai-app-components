"""End to end without external services: a quarterly report goes through the real retrieval
component and the real genflow activities. Proves the components stitch together."""
from pathlib import Path

from temporalio.testing import ActivityEnvironment

from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, SearchRequest, SearchScope
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.fakes import make_fake_stack
from aiplane.genflow.ports import Ingestor
from aiplane.genflow.recipes import recipes
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.store import InMemoryChunkStore
from aiplane.wiring import RetrievalIngestor
from aiplane_packs.meetings import CONFIG_PATH, STRUCTURE_EXTRACTORS

PACK = """# Quarterly Report Q3

## Agenda

1. Liquidity risk review - Sara Khan
2. Cyber security programme - Omar Aziz
3. Approval of the capital plan

## Liquidity risk review
<!-- page: 4 -->
The liquidity coverage ratio fell during the quarter because of deposit outflows.
Management proposes a contingency funding line.

## Cyber security programme
<!-- page: 9 -->
Phishing simulations show improved staff awareness. Two critical patches remain open.
"""


async def test_pack_to_extracted_agenda_and_acl_search():
    config = load_config(Path(__file__).parents[3] / "config" / "default.yaml", CONFIG_PATH)
    llm = FakeLLM()
    stack = make_fake_stack(config, llm)
    resolver = InMemoryPrincipalResolver(
        {("t1", "manager"): {"role:lead"}, ("t1", "guest"): {"role:guest"}}
    )
    service = RetrievalService(
        InMemoryChunkStore(), CachedEmbedder(llm, config.embed_model), resolver
    )
    ingestor = RetrievalIngestor(service)
    assert isinstance(ingestor, Ingestor)
    stack.deps.ingestor = ingestor
    stack.deps.extractors = STRUCTURE_EXTRACTORS
    stack.deps.retriever = service
    stack.deps.documents.add(
        DocumentBlob(
            tenant_id="t1", doc_id="pack1", filename="pack1.md", media_type="text/markdown",
            data=PACK.encode(), acl_principals=["role:lead"],
        )
    )
    acts, env = GenflowActivities(stack.deps), ActivityEnvironment()

    await env.run(acts.fetch_and_parse, "t1", "pack1")
    await env.run(acts.index_document, "t1", "pack1")
    chat_calls_before = sum(1 for c in llm.calls if "messages" in c and c.get("messages"))

    candidate = await env.run(acts.extract_structure, "t1", "agenda", ["pack1"])
    assert candidate is not None
    artifact = await env.run(
        acts.artifact_from_structure, "t1", "s1", "agenda", recipes(config)["agenda"], candidate, ["u1"]
    )
    titles = [i["title"] for i in artifact.content["items"]]
    assert titles[0].startswith("Liquidity risk review")
    assert len(titles) == 3 and artifact.citations

    # The agenda was taken from the pack: no model call was spent on it.
    assert sum(1 for c in llm.calls if c.get("messages")) == chat_calls_before

    scope = SearchScope(doc_ids=["pack1"])
    hits = await service.search(
        SearchRequest(tenant_id="t1", user_id="manager", query="liquidity coverage", scope=scope)
    )
    assert hits and hits[0].citation.page == 4
    # Same question, a user without access: nothing comes back.
    assert not await service.search(
        SearchRequest(tenant_id="t1", user_id="guest", query="liquidity coverage", scope=scope)
    )
    # Another tenant never sees it either.
    assert not await service.search(
        SearchRequest(tenant_id="t2", user_id="manager", query="liquidity coverage", scope=scope)
    )
