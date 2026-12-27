"""First token: the router and the query search run together, and a rule-decided route waits for nothing."""

import asyncio
import time

from conftest import FakeRetriever
from test_agents_runtime import ALICE, make, responder, turn

from aiplane.agents import realtime_publish
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, SearchScope
from aiplane.limiter import InMemoryTokenLimiter
from aiplane.realtime import InMemoryPublisher

D = 0.2


class Delayed(FakeLLM):
    """Every model call takes D, and the order of starts and ends is kept."""

    def __init__(self, fn):
        super().__init__(fn)
        self.log: list[tuple[str, str]] = []

    async def chat(self, messages, model, **kw):
        kind = "route" if kw.get("response_schema") else "answer"
        self.log.append((kind, "start"))
        await asyncio.sleep(D)
        self.log.append((kind, "end"))
        return await super().chat(messages, model, **kw)


class SlowSearch(FakeRetriever):
    def __init__(self, delay, tenants=None):
        super().__init__()
        self.delay, self.tenants = delay, tenants if tenants is not None else []

    async def search(self, request):
        self.tenants.append(request.tenant_id)
        await asyncio.sleep(self.delay)
        return await super().search(request)


class Recording(InMemoryTokenLimiter):
    def __init__(self):
        super().__init__()
        self.acquired, self.refunded = [], []

    async def acquire(self, tenant_id, model, tokens, timeout_s=None):
        self.acquired.append((tenant_id, model))
        await super().acquire(tenant_id, model, tokens, timeout_s)

    async def refund(self, tenant_id, model, tokens):
        self.refunded.append((tenant_id, model))
        await super().refund(tenant_id, model, tokens)


async def first_partial_seconds(rt, publisher, t, who=ALICE):
    started = time.monotonic()
    task = asyncio.create_task(rt.handle_turn(t, who))
    while not any(m.type == "chat.partial" for m in publisher.messages):
        await asyncio.sleep(0.005)
    seen = time.monotonic() - started
    await task
    return seen


def build(cfg, llm, retriever, limiter=None):
    publisher = InMemoryPublisher()
    rt, _, _ = make(cfg, llm=llm, retriever=retriever, publish=realtime_publish(publisher), partial_interval_s=0)
    if limiter is not None:
        rt.caller.limiter = limiter
    return rt, publisher, None


async def test_a_route_decided_by_rule_streams_after_one_model_delay(cfg):
    llm = Delayed(responder())
    rt, publisher, _ = build(cfg, llm, FakeRetriever())
    seen = await first_partial_seconds(rt, publisher, turn(scope=SearchScope(doc_ids=["d1"])))
    assert D <= seen < D * 1.5
    assert llm.log == [("answer", "start"), ("answer", "end")]  # no router call at all


async def test_the_search_runs_during_the_router_call_and_the_router_is_over_before_the_answer(cfg):
    llm = Delayed(responder())
    rt, publisher, _ = build(cfg, llm, SlowSearch(D))
    seen = await first_partial_seconds(rt, publisher, turn())
    assert 2 * D <= seen < 2.6 * D  # router and search together, then the answer; one after the other is 3 * D
    assert llm.log == [("route", "start"), ("route", "end"), ("answer", "start"), ("answer", "end")]


async def test_each_call_is_reserved_and_settled_for_its_own_tenant_and_model(cfg):
    limiter = Recording()
    llm = Delayed(responder())
    rt, _, _ = build(cfg, llm, SlowSearch(0), limiter=limiter)
    await rt.handle_turn(turn(), ALICE)
    assert limiter.acquired == [("t1", "gpt-4o-mini"), ("t1", "gpt-4o")]
    assert {t for t, _ in limiter.refunded} == {"t1"}


async def test_a_route_other_than_documents_drops_the_search_and_never_shows_its_passages(cfg):
    llm = Delayed(responder(route="external"))
    searches = []
    rt, _, _ = build(cfg, llm, SlowSearch(10, searches))  # would outlast the turn if it were awaited
    answer = await asyncio.wait_for(rt.handle_turn(turn(), ALICE), 3)
    assert answer.route == "external" and answer.citations == [] and searches == ["t1"]


async def test_concurrent_turns_of_two_tenants_search_only_their_own_tenant(cfg):
    searches = []
    rt, _, _ = build(cfg, Delayed(responder()), SlowSearch(0.05, searches))
    other = Identity(tenant_id="t2", user_id="bob", session_id="s1")
    await asyncio.gather(rt.handle_turn(turn(), ALICE), rt.handle_turn(turn(), other))
    assert sorted(searches) == ["t1", "t2"]
