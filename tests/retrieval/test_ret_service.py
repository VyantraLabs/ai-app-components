import httpx
import pytest
from fastapi.testclient import TestClient
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from ret_helpers import blob

from aiplane.core import telemetry
from aiplane.core.access import common_principals
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchRequest
from aiplane.retrieval.api import create_app
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.evalset import EvalCase, run_eval, score_case
from aiplane.retrieval.rerank import HttpReranker, NoopReranker
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.store import InMemoryChunkStore

PACK = """# Pack
<!-- page: 1 -->
## Finance
<!-- page: 2 -->
Revenue grew twelve percent on strong cloud demand.

## Risk
<!-- page: 3 -->
Cyber risk remains the top enterprise risk.
"""


class CountingResolver(InMemoryPrincipalResolver):
    def __init__(self, mapping):
        super().__init__(mapping)
        self.mapping = mapping  # live view: tests mutate it to simulate host changes
        self.calls = 0

    async def principals(self, tenant_id, user_id):
        self.calls += 1
        return set(self.mapping.get((tenant_id, user_id), set()))


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


def make(reranker=None, mapping=None, **extra):
    llm = FakeLLM()
    resolver = CountingResolver(mapping or {("t1", "ann"): {"g:a"}, ("t1", "bob"): set()})
    clock = Clock()
    svc = RetrievalService(
        InMemoryChunkStore(), CachedEmbedder(llm, "embed-1"), resolver,
        reranker=reranker, principal_ttl_s=60, clock=clock, **extra,
    )
    return svc, llm, resolver, clock


class CountingLLM(FakeLLM):
    def __init__(self):
        super().__init__()
        self.embed_batches: list[list[str]] = []

    async def embed(self, texts, model, *, headers=None):
        self.embed_batches.append(list(texts))
        return await super().embed(texts, model, headers=headers)


def make_counting(**kw):
    svc, _, resolver, clock = make(**kw)
    llm = CountingLLM()
    svc._embedder = CachedEmbedder(llm, "embed-1")
    return svc, llm, resolver, clock


async def test_ingest_and_search_with_parent_text_and_citation():
    svc, *_ = make_counting()
    res = await svc.ingest(blob(PACK))
    assert res.n_chunks == 2 and res.n_embedded == 2 and res.n_reused == 0
    assert [o["title"] for o in res.outline] == ["Pack", "Finance", "Risk"]
    hits = await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="cyber risk", k=1))
    assert len(hits) == 1
    assert hits[0].citation.page == 3 and hits[0].citation.section_id == "s2"
    assert hits[0].parent_text == "Cyber risk remains the top enterprise risk."


async def test_reingest_reuses_embeddings_by_content_hash():
    svc, llm, *_ = make_counting()
    await svc.ingest(blob(PACK))
    assert sum(len(b) for b in llm.embed_batches) == 2
    again = await svc.ingest(blob(PACK))
    assert (again.n_embedded, again.n_reused) == (0, 2)
    assert sum(len(b) for b in llm.embed_batches) == 2  # no new embed call at all
    edited = await svc.ingest(blob(PACK.replace("twelve", "fifteen")))
    assert (edited.n_embedded, edited.n_reused) == (1, 1)
    assert sum(len(b) for b in llm.embed_batches) == 3
    forced = await svc.ingest(blob(PACK), force=True)
    assert forced.n_reused == 0 and sum(len(b) for b in llm.embed_batches) == 5


async def test_two_halves_exposed_separately():
    svc, llm, *_ = make_counting()
    tree, outline = await svc.parse_and_outline(blob(PACK))
    assert llm.embed_batches == [] and len(outline) == 3
    stats = await svc.index_tree(tree, acl_principals=["g:a"])
    assert stats.n_chunks == 2
    assert await svc.search(SearchRequest(tenant_id="t1", user_id="bob", query="revenue")) == []
    assert await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue"))


async def test_query_embedding_is_cached_and_single_call():
    svc, llm, *_ = make_counting()
    await svc.ingest(blob(PACK))
    llm.embed_batches.clear()
    for _ in range(3):
        await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue growth"))
    assert llm.embed_batches == [["revenue growth"]]
    await svc.search(SearchRequest(tenant_id="t2", user_id="ann", query="revenue growth"))
    assert len(llm.embed_batches) == 2  # cache key includes the tenant


async def test_principal_cache_ttl_and_invalidation():
    mapping = {("t1", "ann"): {"g:a"}}
    svc, _, resolver, clock = make(mapping=mapping)
    await svc.ingest(blob(PACK, acl_principals=["g:a"]))
    req = SearchRequest(tenant_id="t1", user_id="ann", query="revenue")
    assert await svc.search(req)
    assert await svc.search(req)
    assert resolver.calls == 1
    mapping[("t1", "ann")] = set()  # membership revoked in the host
    assert await svc.search(req)  # still cached: stale until TTL
    clock.now = 61
    assert await svc.search(req) == [] and resolver.calls == 2
    mapping[("t1", "ann")] = {"g:a"}
    assert await svc.search(req) == []  # cached empty set
    await svc.invalidate_principals("t1", "ann")
    assert await svc.search(req) and resolver.calls == 3
    await svc.search(SearchRequest(tenant_id="t1", user_id="bob", query="revenue"))
    assert resolver.calls == 4  # keyed per user


async def test_outline_respects_access():
    svc, *_ = make()
    await svc.ingest(blob(PACK, acl_principals=["g:a"]))
    assert await svc.get_outline("t1", "ann", "d1")
    assert await svc.get_outline("t1", "bob", "d1") is None


def _reranker(scores_fn):
    def handler(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content)
        assert set(body) == {"query", "documents"}
        return httpx.Response(200, json={"scores": scores_fn(body["documents"])})

    return HttpReranker("http://rerank/score", transport=httpx.MockTransport(handler))


async def test_http_reranker_reorders_and_truncates():
    svc, *_ = make(reranker=_reranker(lambda docs: [1.0 if "Cyber" in d else 0.1 for d in docs]))
    await svc.ingest(blob(PACK))
    hits = await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue risk", k=1))
    assert len(hits) == 1 and "Cyber" in hits[0].text and hits[0].score == 1.0


async def test_reranker_failure_degrades_to_fused_order():
    def boom(request):
        return httpx.Response(500)

    bad = HttpReranker("http://rerank", transport=httpx.MockTransport(boom))
    svc, *_ = make(reranker=bad)
    await svc.ingest(blob(PACK))
    assert await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue"))


async def test_rerank_scores_below_threshold_are_dropped():
    svc, *_ = make(reranker=_reranker(lambda docs: [0.1] * len(docs)), min_rerank_score=0.2)
    await svc.ingest(blob(PACK))
    assert await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue risk")) == []
    ok, *_ = make(reranker=_reranker(lambda docs: [0.9] * len(docs)), min_rerank_score=0.2)
    await ok.ingest(blob(PACK))
    assert await ok.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue risk"))


async def test_reranker_failure_skips_threshold_and_counts_fallback(reader):
    bad = HttpReranker("http://rerank", transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    svc, *_ = make(reranker=bad, min_rerank_score=0.2)
    await svc.ingest(blob(PACK))
    hits = await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue"))
    assert hits and all(p.score < 0.2 for p in hits)  # fused scores, kept
    pts = [p for rm in reader.get_metrics_data().resource_metrics for sm in rm.scope_metrics
           for m in sm.metrics if m.name == "aiplane.retrieval.rerank_fallback" for p in m.data.data_points]
    assert len(pts) == 1 and pts[0].value == 1 and not dict(pts[0].attributes)
    assert hits.degraded is True


async def test_normal_and_unranked_searches_are_not_degraded():
    svc, *_ = make(reranker=_reranker(lambda docs: [0.9] * len(docs)))
    await svc.ingest(blob(PACK))
    assert (await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue"))).degraded is False
    plain, *_ = make()
    await plain.ingest(blob(PACK))
    assert (await plain.search(SearchRequest(tenant_id="t1", user_id="ann", query="revenue"))).degraded is False


async def test_reranker_wrong_score_count_and_noop():
    bad = _reranker(lambda docs: [1.0])
    from aiplane.core.models import Citation, Passage

    ps = [Passage(chunk_id=str(i), text="t", score=0, citation=Citation(doc_id="d")) for i in range(3)]
    with pytest.raises(ValueError):
        await bad.rerank("q", ps, 2)
    assert [p.chunk_id for p in await NoopReranker().rerank("q", ps, 2)] == ["0", "1"]
    assert await bad.rerank("q", [], 2) == []


async def test_blank_query_returns_nothing():
    svc, *_ = make()
    assert await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="  ")) == []


# ---------------------------------------------------------------- api

def make_client():
    svc, *_ = make()
    verifier = InMemoryTokenVerifier({
        "tok-ann": Identity(tenant_id="t1", user_id="ann"),
        "tok-bob": Identity(tenant_id="t1", user_id="bob"),
        "tok-t2": Identity(tenant_id="t2", user_id="ann"),
    })
    return svc, TestClient(create_app(svc, verifier))


async def test_api_auth_and_identity_from_token_only():
    svc, client = make_client()
    await svc.ingest(blob(PACK, acl_principals=["g:a"]))
    await svc.ingest(blob("# X\nrevenue in tenant two\n", doc_id="x", tenant="t2"))

    assert client.post("/v1/search", json={"query": "revenue"}).status_code == 401
    assert client.post("/v1/search", json={"query": "revenue"}, headers={"Authorization": "Bearer nope"}).status_code == 401
    assert client.get("/v1/documents/d1/outline").status_code == 401

    ann = {"Authorization": "Bearer tok-ann"}
    r = client.post("/v1/search", json={"query": "revenue", "k": 3}, headers=ann)
    assert r.status_code == 200 and r.json()[0]["chunk_id"] == "d1:s1:0"

    # body-supplied tenant and user are ignored: bob (no principals) stays locked out of g:a docs,
    # and a t1 token cannot read t2 by naming it
    bob = {"Authorization": "Bearer tok-bob"}
    r = client.post("/v1/search", json={"query": "revenue", "tenant_id": "t2", "user_id": "ann"}, headers=bob)
    assert r.status_code == 200 and r.json() == []
    r = client.post("/v1/search", json={"query": "revenue", "tenant_id": "t2"}, headers=ann)
    assert all(p["chunk_id"].startswith("d1:") for p in r.json())
    r = client.post("/v1/search", json={"query": "revenue"}, headers={"Authorization": "Bearer tok-t2"})
    assert [p["chunk_id"] for p in r.json()] == ["x:s0:0"]

    assert client.post("/v1/search", json={"query": "x", "k": 0}, headers=ann).status_code == 422


async def test_api_outline_endpoint():
    svc, client = make_client()
    await svc.ingest(blob(PACK, acl_principals=["g:a"]))
    ann = {"Authorization": "Bearer tok-ann"}
    r = client.get("/v1/documents/d1/outline", headers=ann)
    assert r.status_code == 200 and [o["title"] for o in r.json()] == ["Pack", "Finance", "Risk"]
    assert client.get("/v1/documents/d1/outline", headers={"Authorization": "Bearer tok-bob"}).status_code == 404
    assert client.get("/v1/documents/d1/outline", headers={"Authorization": "Bearer tok-t2"}).status_code == 404
    assert client.get("/v1/documents/zz/outline", headers=ann).status_code == 404


# ---------------------------------------------------------------- eval

async def test_eval_harness_maths():
    svc, *_ = make()
    await svc.ingest(blob(PACK))
    cases = [
        EvalCase(query="cyber risk enterprise", user_id="ann", expected_chunk_ids=["d1:s2:0"]),
        EvalCase(query="revenue cloud demand", user_id="ann", expected_doc_pages=[("d1", 2)]),
        EvalCase(query="revenue cloud demand", user_id="ann", expected_chunk_ids=["nope", "d1:s1:0"]),
        EvalCase(query="completely different", user_id="ann", expected_chunk_ids=["nope"]),
    ]
    out = await run_eval(svc, "t1", cases, k=5)
    assert out["n"] == 4 and out["k"] == 5
    assert out["hit_rate"] == pytest.approx(0.75)
    assert out["cases"][2]["recall"] == pytest.approx(0.5)
    assert out["recall_at_k"] == pytest.approx((1 + 1 + 0.5 + 0) / 4)
    assert 0.5 < out["mrr"] <= 0.75
    assert out["cases"][0]["reciprocal_rank"] == 1.0


def test_score_case_rank_maths():
    from aiplane.core.models import Citation, Passage

    ps = [Passage(chunk_id=c, text="", score=0, citation=Citation(doc_id="d", page=1)) for c in "abc"]
    case = EvalCase(query="q", user_id="u", expected_chunk_ids=["c"])
    assert score_case(case, ps)["reciprocal_rank"] == pytest.approx(1 / 3)
    assert score_case(case, ps[:2])["reciprocal_rank"] == 0.0
    with pytest.raises(ValueError):
        score_case(EvalCase(query="q", user_id="u"), ps)


async def test_embedder_batches_dedupes_and_skips_known():
    from aiplane.core.models import Chunk

    llm = CountingLLM()
    emb = CachedEmbedder(llm, "m", batch_size=2)
    mk = lambda i, h: Chunk(chunk_id=str(i), tenant_id="t", doc_id="d", section_id="s", text=f"text {h}", content_hash=h)
    chunks = [mk(0, "a"), mk(1, "b"), mk(2, "c"), mk(3, "a"), mk(4, "k")]
    out = await emb.embed_chunks(chunks, "t", {"k": [9.0]})
    assert [len(b) for b in llm.embed_batches] == [2, 1]
    assert out[4].embedding == [9.0] and out[0].embedding == out[3].embedding
    assert all(c.embed_model == "m" for c in out)
    assert await emb.embed_chunks([], "t", {}) == []


# ------------------------------------------------------------------ audience access


async def audience_service():
    svc, *_ = make(mapping={
        ("t1", "ann"): {"g:shared", "u:ann", "__nobody__"},
        ("t1", "bob"): {"g:shared", "u:bob", "__nobody__"},
    })
    for doc_id, acl in (("shared", ["g:shared"]), ("wide", []), ("ann", ["u:ann"]), ("gone", ["__nobody__"])):
        await svc.ingest(blob(f"# H\n\nbudget {doc_id}\n", doc_id=doc_id, acl_principals=acl))
    return svc


async def found(svc, audience, user_id="ann"):
    hits = await svc.search(SearchRequest(
        tenant_id="t1", user_id=user_id, query="budget", audience=audience, k=8))
    return {p.citation.doc_id for p in hits}


async def test_audience_search_returns_only_what_every_member_may_read():
    svc = await audience_service()
    assert await found(svc, ["ann", "bob"]) == {"shared", "wide"}
    assert await found(svc, ["ann", "stranger"]) == {"wide"}  # a member without principals
    assert await found(svc, ["ann"]) == {"shared", "wide", "ann"}
    assert await found(svc, ["bob"], user_id="ann") == {"shared", "wide"}  # the caller's access is not used


async def test_audience_search_removes_parent_text_the_audience_may_not_read():
    svc = await audience_service()
    hits = await svc.search(SearchRequest(tenant_id="t1", user_id="ann", query="budget", audience=["ann", "bob"], k=8))
    assert all(p.parent_text for p in hits)


def test_an_empty_audience_is_rejected():
    with pytest.raises(ValueError):
        SearchRequest(tenant_id="t1", user_id="ann", query="q", audience=[])


def test_common_principals():
    assert common_principals([{"a", "b", "__nobody__"}, {"b", "__nobody__"}]) == {"b"}
    assert common_principals([{"a"}, set()]) == set()
    with pytest.raises(ValueError):
        common_principals([])


async def test_the_search_api_ignores_an_audience_sent_by_a_caller():
    seen = []

    class Recording:
        async def search(self, request):
            seen.append(request)
            return []

    app = create_app(Recording(), InMemoryTokenVerifier({"tok": Identity(tenant_id="t1", user_id="ann")}))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        res = await http.post("/v1/search", json={"query": "q", "audience": ["bob"]},
                              headers={"authorization": "Bearer tok"})
    assert res.status_code == 200 and seen[0].audience is None
