import traceback

import httpx
import pytest
from ret_helpers import blob

from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchRequest, SearchScope
from aiplane.core.ports import Retriever
from aiplane.retrieval.api import create_app
from aiplane.retrieval.client import HttpRetriever, RetrievalUnavailable
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.store import InMemoryChunkStore

PACK = """# Pack
## Finance
Revenue grew twelve percent on strong cloud demand.

## Risk
Cyber risk remains the top enterprise risk.
"""


class Harness:
    """The real API app served in-process, with a token provider that records its calls."""

    def __init__(self):
        self.service = RetrievalService(
            InMemoryChunkStore(),
            CachedEmbedder(FakeLLM(), "embed-1"),
            InMemoryPrincipalResolver({("t1", "ann"): {"g:a"}, ("t1", "bob"): set()}),
        )
        self.tokens = {
            "tok-ann": Identity(tenant_id="t1", user_id="ann"),
            "tok-bob": Identity(tenant_id="t1", user_id="bob"),
        }
        self.app = create_app(self.service, InMemoryTokenVerifier(self.tokens))
        self.provider_calls: list[tuple[str, str]] = []

    async def token_for(self, tenant_id: str, user_id: str) -> str:
        self.provider_calls.append((tenant_id, user_id))
        return {"ann": "tok-ann", "bob": "tok-bob"}.get(user_id, "tok-unknown")

    def retriever(self, transport: httpx.AsyncBaseTransport | None = None, **kw) -> HttpRetriever:
        return HttpRetriever(
            "http://retrieval",
            self.token_for,
            transport=transport or httpx.ASGITransport(app=self.app),
            sleep=kw.pop("sleep", _no_sleep),
            **kw,
        )


async def _no_sleep(_: float) -> None:
    return None


def search_request(user: str = "ann", query: str = "revenue growth") -> SearchRequest:
    return SearchRequest(tenant_id="t1", user_id=user, query=query)


@pytest.fixture
async def harness() -> Harness:
    h = Harness()
    await h.service.ingest(blob(PACK, acl_principals=["g:a"]))
    return h


async def test_results_equal_the_service_called_directly(harness):
    retriever = harness.retriever()
    assert isinstance(retriever, Retriever)
    request = search_request()

    via_http = await retriever.search(request)

    assert via_http and via_http == await harness.service.search(request)
    assert via_http[0].parent_text


async def test_scope_and_k_reach_the_api(harness):
    retriever = harness.retriever()
    request = search_request().model_copy(update={"k": 1, "scope": SearchScope(doc_ids=["d1"])})

    assert await retriever.search(request) == await harness.service.search(request)
    miss = request.model_copy(update={"scope": SearchScope(doc_ids=["other"])})
    assert await retriever.search(miss) == []


async def test_user_without_access_gets_nothing(harness):
    assert await harness.retriever().search(search_request(user="bob")) == []


async def test_token_provider_receives_the_request_tenant_and_user(harness):
    retriever = harness.retriever()

    await retriever.search(search_request(user="ann"))
    await retriever.search(search_request(user="bob"))

    assert harness.provider_calls == [("t1", "ann"), ("t1", "bob")]


async def test_unknown_token_raises_permission_error(harness):
    with pytest.raises(PermissionError):
        await harness.retriever().search(search_request(user="mallory"))


async def test_forbidden_raises_permission_error(harness):
    transport = httpx.MockTransport(lambda request: httpx.Response(403, text="secret detail"))
    with pytest.raises(PermissionError):
        await harness.retriever(transport).search(search_request())


async def test_other_client_error_reports_status_only(harness):
    transport = httpx.MockTransport(lambda request: httpx.Response(422, text="secret detail"))
    with pytest.raises(ValueError) as caught:
        await harness.retriever(transport).search(search_request())
    assert "422" in str(caught.value) and "secret detail" not in str(caught.value)


@pytest.mark.parametrize("status", [301, 302, 304])
async def test_redirects_are_errors_not_bodies(harness, status):
    transport = httpx.MockTransport(lambda request: httpx.Response(status, text="secret detail"))
    with pytest.raises(ValueError) as caught:
        await harness.retriever(transport).search(search_request())
    assert str(status) in str(caught.value) and "secret detail" not in str(caught.value)


async def test_body_that_fails_validation_never_puts_document_text_in_the_error(harness):
    body = [{"chunk_id": "c1", "text": "TENANT-DOCUMENT-TEXT", "score": "not-a-number"}]
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=body))

    with pytest.raises(ValueError) as caught:
        await harness.retriever(transport).search(search_request())

    assert str(caught.value) == "retrieval API returned an unexpected body"
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    assert "TENANT-DOCUMENT-TEXT" not in "".join(traceback.format_exception(caught.value))


async def test_body_that_is_not_json_is_the_same_error(harness):
    transport = httpx.MockTransport(lambda request: httpx.Response(200, text="<html>TENANT-DOCUMENT-TEXT"))
    with pytest.raises(ValueError, match="^retrieval API returned an unexpected body$"):
        await harness.retriever(transport).search(search_request())


class FlakyThenApi(httpx.AsyncBaseTransport):
    def __init__(self, app, failures: list[httpx.Response | Exception]):
        self._real = httpx.ASGITransport(app=app)
        self._failures = failures
        self.attempts = 0

    async def handle_async_request(self, request):
        self.attempts += 1
        if self._failures:
            failure = self._failures.pop(0)
            if isinstance(failure, Exception):
                raise failure
            return failure
        return await self._real.handle_async_request(request)


async def test_one_5xx_is_retried_after_backoff(harness):
    transport = FlakyThenApi(harness.app, [httpx.Response(500)])
    slept: list[float] = []

    async def record_sleep(seconds: float) -> None:
        slept.append(seconds)

    retriever = harness.retriever(transport, sleep=record_sleep, retry_backoff_s=0.2)

    assert await retriever.search(search_request()) == await harness.service.search(search_request())
    assert transport.attempts == 2 and slept == [0.2]


async def test_429_is_retried_like_a_5xx(harness):
    transport = FlakyThenApi(harness.app, [httpx.Response(429, headers={"Retry-After": "1"})])
    slept: list[float] = []

    async def record_sleep(seconds: float) -> None:
        slept.append(seconds)

    retriever = harness.retriever(transport, sleep=record_sleep, retry_backoff_s=0.2)

    assert await retriever.search(search_request()) == await harness.service.search(search_request())
    assert transport.attempts == 2 and slept == [0.2]


async def test_two_429_raise_unavailable_after_one_retry(harness):
    transport = FlakyThenApi(harness.app, [httpx.Response(429), httpx.Response(429, text="secret detail")])

    with pytest.raises(RetrievalUnavailable) as caught:
        await harness.retriever(transport).search(search_request())

    assert transport.attempts == 2 and "secret detail" not in str(caught.value)


async def test_two_5xx_raise_unavailable_after_one_retry(harness):
    transport = FlakyThenApi(harness.app, [httpx.Response(500), httpx.Response(503, text="secret detail")])

    with pytest.raises(RetrievalUnavailable) as caught:
        await harness.retriever(transport).search(search_request())

    assert transport.attempts == 2 and "secret detail" not in str(caught.value)


async def test_timeout_is_retried_then_raises_unavailable(harness):
    timeouts = [httpx.ReadTimeout("slow"), httpx.ReadTimeout("slow")]
    transport = FlakyThenApi(harness.app, timeouts)

    with pytest.raises(RetrievalUnavailable):
        await harness.retriever(transport).search(search_request())
    assert transport.attempts == 2


async def test_timeout_then_success_returns_results(harness):
    transport = FlakyThenApi(harness.app, [httpx.ConnectTimeout("slow")])
    assert await harness.retriever(transport).search(search_request())


async def test_an_audience_request_is_refused_before_anything_is_sent(harness):
    request = search_request().model_copy(update={"audience": ["ann"]})
    with pytest.raises(ValueError, match="audience"):
        await harness.retriever().search(request)
    assert harness.provider_calls == []


def _bad_reranker():
    from aiplane.retrieval.rerank import HttpReranker

    return HttpReranker("http://rerank", transport=httpx.MockTransport(lambda r: httpx.Response(500)))


async def _ingested(reranker=None) -> Harness:
    h = Harness()
    if reranker:
        h.service._reranker = reranker
    await h.service.ingest(blob(PACK, acl_principals=["g:a"]))
    return h


async def _post(h: Harness) -> httpx.Response:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=h.app), base_url="http://r") as c:
        return await c.post("/v1/search", json={"query": "revenue growth"}, headers={"Authorization": "Bearer tok-ann"})


async def test_server_sets_the_degraded_header_only_on_rerank_fallback(harness):
    ok = await _post(harness)
    assert isinstance(ok.json(), list) and "x-aiplane-degraded" not in ok.headers  # body stays a bare list
    bad = await _post(await _ingested(_bad_reranker()))
    assert bad.headers["x-aiplane-degraded"] == "true" and isinstance(bad.json(), list) and bad.json()


async def test_client_round_trips_the_degraded_flag():
    h = await _ingested(_bad_reranker())
    got = await h.retriever().search(search_request())
    assert got and got.degraded is True


async def test_normal_search_is_not_degraded_through_the_client(harness):
    got = await harness.retriever().search(search_request())
    assert got and got.degraded is False


async def test_old_server_without_the_header_reads_as_not_degraded(harness):
    body = [p.model_dump(mode="json") for p in await harness.service.search(search_request())]
    old = httpx.MockTransport(lambda r: httpx.Response(200, json=body))
    got = await harness.retriever(old).search(search_request())
    assert got and got.degraded is False
