"""Retrieval telemetry: the search route audits ids and counts (never the query); the library and the
sources service emit metrics and per-state-change audit events."""
import httpx
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from aiplane.core import correlation, telemetry
from aiplane.core.adapters.memory import (
    InMemoryDocumentSource,
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, SearchRequest
from aiplane.retrieval.api import create_app
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.sources import (
    InMemorySourceStore,
    IntakePolicy,
    SourceService,
    StaticIdentityMap,
    UploadSourceAdapter,
)
from aiplane.retrieval.sources.models import SourceRef
from aiplane.retrieval.store import InMemoryChunkStore

SECRET_QUERY = "secret merger plan"
ALICE = Identity(tenant_id="t1", user_id="alice")


class Sink:
    def __init__(self):
        self.events = []

    async def record(self, event):
        self.events.append(event)


@pytest.fixture
def sink():
    s = Sink()
    telemetry.install(telemetry.AuditEmitter([s]), "retrieval")
    token = correlation.current.set("corr-1")
    yield s
    correlation.current.reset(token)
    telemetry.install(None)


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


def points(reader, name):
    data = reader.get_metrics_data()
    return [p for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points]


async def drain(emitter_owner=None):
    await telemetry._emitter.aclose()


def service():
    resolver = InMemoryPrincipalResolver({("t1", "alice"): {"u:alice"}})
    return RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"), resolver)


async def post(app, body):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        return await http.post("/v1/search", json=body, headers={"authorization": "Bearer tok"})


def verifier():
    return InMemoryTokenVerifier({"tok": ALICE})


async def test_search_route_audits_counts_not_query(sink):
    app = create_app(service(), verifier())
    r = await post(app, {"query": SECRET_QUERY, "k": 3})
    assert r.status_code == 200
    await drain()
    [e] = sink.events
    assert (e.action, e.outcome, e.tenant_id, e.user_id, e.correlation_id) == ("retrieval.search", "success", "t1", "alice", "corr-1")
    assert e.attributes == {"result_count": 0, "empty": True, "k": 3}
    assert "secret" not in e.model_dump_json()


async def test_search_route_denied_is_audited(sink):
    class Denying:
        async def search(self, request):
            raise PermissionError("not a member of the audience, secret merger plan")

    r = await post(create_app(Denying(), verifier()), {"query": SECRET_QUERY})
    assert r.status_code == 403
    await drain()
    [e] = sink.events
    assert (e.outcome, e.reason) == ("denied", "forbidden")
    assert "secret" not in e.model_dump_json()


async def test_search_route_rejected_token_emits_no_audit(sink):
    app = create_app(service(), InMemoryTokenVerifier({}))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        r = await http.post("/v1/search", json={"query": "q"}, headers={"authorization": "Bearer nope"})
    assert r.status_code == 401
    await drain()
    assert sink.events == []


async def test_service_search_metrics_only(sink, reader):
    svc = service()
    await svc.ingest(DocumentBlob(tenant_id="t1", doc_id="d", filename="a.md", media_type="text/markdown",
                                  data=b"# A\n\nrevenue grew\n", acl_principals=[]))
    hits = await svc.search(SearchRequest(tenant_id="t1", user_id="alice", query=SECRET_QUERY, k=5))
    await svc.search(SearchRequest(tenant_id="t1", user_id="alice", query="  ", k=5))
    assert hits
    dur = points(reader, "aiplane.retrieval.search.duration")
    assert dur[0].count == 2 and dict(dur[0].attributes) == {"outcome": "ok"}
    assert points(reader, "aiplane.retrieval.results")[0].count == 2
    assert points(reader, "aiplane.retrieval.empty")[0].value == 1  # the blank query
    await drain()
    assert sink.events == []  # a library call is never audited: chat would double count


async def test_service_search_error_outcome(reader):
    svc = service()

    async def boom(*a, **k):
        raise PermissionError("x")

    svc._store.hybrid_search = boom
    with pytest.raises(PermissionError):
        await svc.search(SearchRequest(tenant_id="t1", user_id="alice", query="q", k=5))
    assert dict(points(reader, "aiplane.retrieval.search.duration")[0].attributes) == {"outcome": "denied"}


def sources():
    docs = InMemoryDocumentSource()
    docs.add(DocumentBlob(tenant_id="t1", doc_id="h1", filename="secret-name.md", media_type="text/markdown",
                          data=b"# T\n\nbody\n", acl_principals=["u:alice"]))
    return SourceService(
        service(), {"upload": UploadSourceAdapter(docs)}, InMemorySourceStore(), StaticIdentityMap(users={}, groups={}),
        IntakePolicy(),
    )


async def test_source_lifecycle_events(sink):
    svc = sources()
    src = await svc.register(SourceRef(kind="upload", uri="h1"), ALICE)
    await svc.ingest(src.source_id, ALICE)
    await svc.sync(src.source_id, ALICE)
    await svc.freeze(src.source_id, ALICE)
    await svc.remove(src.source_id, ALICE)
    await drain()
    assert [e.action for e in sink.events] == [
        "source.registered", "source.sync_requested", "source.synced", "source.sync_requested", "source.synced",
        "source.frozen", "source.removed",
    ]
    for e in sink.events:
        assert e.tenant_id == "t1" and e.user_id == "alice" and e.outcome == "success"
        assert e.target == {"source_id": src.source_id} and e.attributes == {"kind": "upload"}
        assert "secret-name" not in e.model_dump_json() and "h1" not in e.model_dump_json()
