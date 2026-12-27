import pytest
from ret_helpers import blob

from aiplane.core.llm import FakeLLM
from aiplane.core.models import SearchScope
from aiplane.retrieval.chunking import chunk_tree
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.parsing import MarkdownParser
from aiplane.retrieval.store import InMemoryChunkStore, bm25_scores, cosine, rrf

llm = FakeLLM()
emb = CachedEmbedder(llm, "embed-1")


async def add(store, text, doc_id, tenant="t1", acl=None, collection=None):
    tree = MarkdownParser().parse(blob(text, doc_id=doc_id, tenant=tenant))
    cs = chunk_tree(tree, acl_principals=acl, collection_id=collection)
    cs = await emb.embed_chunks(cs, tenant, {})
    await store.upsert_document(tree, cs, collection_id=collection, acl_principals=acl)
    return cs


async def search(store, q, principals=(), tenant="t1", scope=None, limit=10):
    vec = await emb.embed_query(q, tenant)
    return await store.hybrid_search(tenant, set(principals), q, vec, scope or SearchScope(), limit)


def ids(passages):
    return {p.chunk_id for p in passages}


def test_primitives():
    assert cosine([1, 0], [1, 0]) == pytest.approx(1.0) and cosine([1, 0], [0, 1]) == 0.0
    assert cosine([0, 0], [1, 0]) == 0.0
    s = bm25_scores(["cat"], [["cat", "cat", "dog"], ["dog"], ["cat"] + ["x"] * 20])
    assert s[0] > s[2] > s[1] == 0.0
    fused = rrf([["a", "b"], ["b", "c"]], k=60)
    assert fused["b"] > fused["a"] > fused["c"]


async def test_ranking_prefers_relevant_chunk():
    store = InMemoryChunkStore()
    await add(store, "# Cats\nCats purr and sleep on sofas.\n\n# Cars\nEngines burn petrol in cylinders.\n", "d1")
    top = await search(store, "why do cats purr")
    assert top[0].text.endswith("Cats purr and sleep on sofas.")
    assert top[0].citation.section_id == "s0" and top[0].citation.block_id == "s0.b0"
    assert top[0].score >= top[-1].score


async def test_hybrid_keyword_only_match_surfaces_via_bm25():
    store = InMemoryChunkStore()
    await add(store, "# A\nzyzzyva quartz\n\n# B\nunrelated words here\n", "d1")
    # a query whose only link is the rare token still finds the chunk
    assert (await search(store, "zyzzyva"))[0].chunk_id == "d1:s0:0"


async def test_access_rule_users_tenantwide_and_tenant_isolation():
    store = InMemoryChunkStore()
    await add(store, "# W\nboard secret budget numbers\n", "wide")                       # tenant-wide
    await add(store, "# F\nboard secret budget finance only\n", "fin", acl=["g:finance"])
    await add(store, "# L\nboard secret budget legal only\n", "leg", acl=["g:legal", "u:ann"])
    await add(store, "# O\nboard secret budget other tenant\n", "oth", tenant="t2")

    q = "board secret budget"
    anon = ids(await search(store, q, []))
    assert anon == {"wide:s0:0"}
    fin = ids(await search(store, q, ["g:finance"]))
    assert fin == {"wide:s0:0", "fin:s0:0"}
    ann = ids(await search(store, q, ["u:ann", "g:finance"]))
    assert ann == {"wide:s0:0", "fin:s0:0", "leg:s0:0"}
    assert ids(await search(store, q, ["g:nobody"])) == {"wide:s0:0"}
    # tenant isolation both ways, even with every principal
    assert ids(await search(store, q, ["g:finance", "g:legal", "u:ann"], tenant="t2")) == {"oth:s0:0"}
    assert "oth:s0:0" not in ann


async def test_access_filter_applies_before_ranking_not_after():
    """The restricted chunk is the best match; with limit=1 a post-filter would return nothing."""
    store = InMemoryChunkStore()
    await add(store, "# R\nquarterly revenue forecast revenue forecast\n", "best", acl=["g:x"])
    await add(store, "# P\nquarterly lunch menu\n", "ok")
    got = await search(store, "quarterly revenue forecast", [], limit=1)
    assert [p.chunk_id for p in got] == ["ok:s0:0"]


async def test_scope_filters_on_top_of_access():
    store = InMemoryChunkStore()
    await add(store, "# A\nalpha topic text\n", "d1", collection="c1")
    await add(store, "# B\nalpha topic text\n", "d2", collection="c2")
    await add(store, "# C\nalpha topic text\n", "d3", collection="c1", acl=["g:z"])
    q = "alpha topic"
    assert ids(await search(store, q, [], scope=SearchScope(doc_ids=["d2"]))) == {"d2:s0:0"}
    assert ids(await search(store, q, [], scope=SearchScope(collection_ids=["c1"]))) == {"d1:s0:0"}
    assert ids(await search(store, q, ["g:z"], scope=SearchScope(collection_ids=["c1"]))) == {"d1:s0:0", "d3:s0:0"}
    assert await search(store, q, [], scope=SearchScope(doc_ids=["d3"])) == []
    assert await search(store, q, [], scope=SearchScope(doc_ids=[])) == []


async def test_upsert_replaces_delete_removes_and_hashes():
    store = InMemoryChunkStore()
    first = await add(store, "# A\nold text about zebras\n", "d1")
    assert set(await store.existing_hashes("t1", "d1")) == {c.content_hash for c in first}
    await add(store, "# A\nnew text about llamas\n", "d1")
    assert all("zebras" not in p.text for p in await search(store, "zebras"))
    assert (await search(store, "llamas"))[0].text.endswith("llamas")
    assert await store.existing_hashes("t2", "d1") == {}
    await store.delete_document("t1", "d1")
    assert await search(store, "llamas") == []
    assert await store.get_outline("t1", "d1") is None


async def test_set_document_acl_changes_who_sees_the_document_and_nothing_else():
    store = InMemoryChunkStore()
    await add(store, "# A\nquarterly llamas\n", "d1", acl=["__nobody__"])
    await add(store, "# B\nquarterly llamas\n", "d2")
    assert ids(await search(store, "quarterly llamas", ["g:x"])) == {"d2:s0:0"}
    await store.set_document_acl("t1", "d1", ["g:x"])
    await store.set_document_acl("t2", "d2", ["g:y"])  # other tenant: no effect
    assert set(ids(await search(store, "quarterly llamas", ["g:x"]))) == {"d1:s0:0", "d2:s0:0"}
    assert await store.get_outline("t1", "d1", {"g:x"}) is not None
    await store.set_document_acl("t1", "gone", ["g:x"])  # unknown document: nothing happens


async def test_sections_and_outline_access():
    store = InMemoryChunkStore()
    await add(store, "# A\nsecret para\n\n## B\nmore\n", "d1", acl=["g:a"])
    assert await store.get_section_text("t1", "d1", "s0") == "secret para"
    assert await store.get_section_text("t1", "d1", "s0", {"g:a"}) == "secret para"
    assert await store.get_section_text("t1", "d1", "s0", {"g:b"}) is None
    assert await store.get_section_text("t2", "d1", "s0") is None
    assert await store.get_section_text("t1", "d1", "nope") is None
    assert [o["title"] for o in await store.get_outline("t1", "d1", {"g:a"})] == ["A", "B"]
    assert await store.get_outline("t1", "d1", set()) is None
    assert await store.get_outline("t1", "d1") is not None


async def test_upsert_rejects_foreign_chunks():
    store = InMemoryChunkStore()
    tree = MarkdownParser().parse(blob("# A\nx\n", tenant="t1"))
    foreign = chunk_tree(MarkdownParser().parse(blob("# A\nx\n", tenant="t2")))
    with pytest.raises(ValueError):
        await store.upsert_document(tree, foreign)
