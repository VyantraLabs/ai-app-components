from conftest import FakeRetriever, passage

from aiplane.agents import (
    LiveContext,
    LiveInsightGenerator,
    LiveInsightTrigger,
    SessionBudget,
)
from aiplane.agents.llmcall import ModelCaller
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, Segment, Usage
from aiplane.limiter import InMemoryTokenLimiter

ID = Identity(tenant_id="t1", user_id="u1", session_id="s1")


def seg(text, source="primary", n=None):
    if n is None:
        n = [0]
    n[0] += 1
    return Segment(segment_id=f"x{n[0]}", tenant_id="t1", session_id="s1", start_ms=n[0], end_ms=n[0] + 1,
                   text=text, source=source)


class Clock:
    t = 100.0

    def __call__(self):
        return self.t


def trig(cfg, **kw):
    clock = Clock()
    kw.setdefault("window", 2)
    t = LiveInsightTrigger(FakeLLM(), cfg, clock=clock, **kw)
    return t, clock


async def test_fires_on_a_change_of_a_trigger_fact(cfg):
    t, clock = trig(cfg, min_interval_s=10)
    first = await t.on_context_change("t1", "s1", {"slide": "1", "agenda_item_id": "a1"})
    assert first and first.reason == "context_change" and first.context["agenda_item_id"] == "a1"
    assert await t.on_context_change("t1", "s1", {"slide": "1", "agenda_item_id": "a1"}) is None  # nothing changed
    t.finished("t1", "s1")
    clock.t += 11
    nxt = await t.on_context_change("t1", "s1", {"slide": "2"})
    assert nxt and nxt.reason == "context_change" and nxt.context["slide"] == "2"


async def test_topic_shift_fires_and_same_topic_does_not(cfg):
    t, _clock = trig(cfg, min_interval_s=0)
    assert await t.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")]) is None
    assert await t.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")]) is None
    fired = await t.on_segments("t1", "s1", [seg("cyber incident phishing"), seg("cyber breach response")])
    assert fired and fired.reason == "topic_shift"


async def test_embeds_at_most_once_per_batch(cfg):
    t, _ = trig(cfg, window=3)
    calls = []
    orig = t.llm.embed

    async def counting(texts, model, **kw):
        calls.append(texts)
        return await orig(texts, model, **kw)

    t.llm.embed = counting
    await t.on_segments("t1", "s1", [seg(f"other{i} beta") for i in range(10)])
    assert len(calls) == 1 and len(calls[0]) == 1


async def test_debounce_in_flight_budget_and_assistant(cfg):
    t, clock = trig(cfg, min_interval_s=30)
    assert await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})  # fires, now in flight
    clock.t += 100
    assert await t.on_context_change("t1", "s1", {"agenda_item_id": "a2"}) is None  # in flight
    t.finished("t1", "s1")
    # a2 was swallowed by in-flight gate; a3 now fires after the interval
    assert await t.on_context_change("t1", "s1", {"agenda_item_id": "a3"})
    t.finished("t1", "s1")
    clock.t += 5
    assert await t.on_context_change("t1", "s1", {"agenda_item_id": "a4"}) is None  # debounced
    clock.t += 30
    pending = await t.on_segments("t1", "s1", [seg("hello there")])  # pending item change fires now
    assert pending and pending.context["agenda_item_id"] == "a4"

    paused_budget = SessionBudget(100)
    paused_budget.record("t1", "s1", Usage(prompt_tokens=85))
    t2, _ = trig(cfg, budget=paused_budget, min_interval_s=0)
    assert await t2.on_context_change("t1", "s1", {"agenda_item_id": "a1"}) is None

    t3, _ = trig(cfg, min_interval_s=0)
    await t3.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")])
    shifted = await t3.on_segments(
        "t1", "s1", [seg("hey assistant cyber", "excluded"), seg("assistant breach", "excluded")]
    )
    assert shifted is None and t3._state[("t1", "s1")].buffer == []


async def test_live_insight_one_retrieval_one_small_call_and_cached_per_topic(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": [
        {"title": "T", "body": "B", "severity": "low", "citation_ids": ["E1", "E7"]}]})
    retriever = FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    sent = []

    async def publish(suffix, type, payload):
        sent.append((suffix, type))

    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    art = await gen.run(ev, ID, LiveContext("Capital plan", doc_ids=["d1"]))
    assert art and len(llm.calls) == 1 and len(retriever.requests) == 1
    assert llm.calls[0]["model"] == "gpt-4o-mini"
    assert retriever.requests[0].scope.doc_ids == ["d1"] and retriever.requests[0].scope.session_id == "s1"
    assert art.content["insights"][0]["citation_ids"] == ["E1"] and len(art.citations) == 1

    ev2 = await t.on_context_change("t1", "s1", {"agenda_item_id": "a2"})
    await gen.run(ev2, ID, LiveContext("Risk"))
    assert len(llm.calls) == 2
    ev3 = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})  # back to the first topic
    again = await gen.run(ev3, ID, LiveContext("Capital plan"))
    assert again and len(llm.calls) == 2 and len(retriever.requests) == 2  # served from cache
    assert sent.count(("insights", "insight.live")) == 3
    assert t._state[("t1", "s1")].in_flight is False


async def test_no_evidence_means_no_generation(cfg):
    llm = FakeLLM()
    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([]), t)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    assert await gen.run(ev, ID, LiveContext("x")) is None and llm.calls == []


async def test_a_fact_that_is_not_a_trigger_does_not_fire_and_the_title_fact_names_the_topic(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    retriever = FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    assert await t.on_context_change("t1", "s1", {"presenter": "Dana"}) is None
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1", "agenda_item_title": "Capital plan"})
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t)
    art = await gen.run(ev, ID, LiveContext())
    assert retriever.requests[0].query == "Capital plan" and art.type == "insights"


async def test_returning_to_an_item_hits_the_cache_even_if_other_facts_changed(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([passage(1)]), t)
    for item, presenter in (("a1", "Dana"), ("a2", "Dana"), ("a1", "Lee")):
        ev = await t.on_context_change("t1", "s1", {"agenda_item_id": item, "presenter": presenter})
        assert await gen.run(ev, ID, LiveContext("x"))
    assert len(llm.calls) == 2


async def test_cached_insight_is_not_served_to_another_user_or_after_a_title_change(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([passage(1)]), t)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1", "agenda_item_title": "Capital plan"})
    await gen.run(ev, ID, LiveContext())
    await gen.run(ev, ID.model_copy(update={"user_id": "u2"}), LiveContext())
    assert len(llm.calls) == 2
    ev.context["agenda_item_title"] = "Revised capital plan"
    await gen.run(ev, ID, LiveContext())
    assert len(llm.calls) == 3
