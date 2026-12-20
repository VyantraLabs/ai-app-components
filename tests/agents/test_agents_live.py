import logging

import pytest
from conftest import FakeRetriever, passage

from aiplane.agents import (
    LiveContext,
    LiveInsightGenerator,
    LiveInsightTrigger,
    SessionBudget,
    StaticSessionContext,
)
from aiplane.agents.llmcall import ModelCaller
from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, Segment, Usage
from aiplane.limiter import InMemoryTokenLimiter
from aiplane.retrieval.client import HttpRetriever
from aiplane.retrieval.embedder import CachedEmbedder
from aiplane.retrieval.service import RetrievalService
from aiplane.retrieval.store import InMemoryChunkStore

ID = Identity(tenant_id="t1", user_id="u1", session_id="s1")


def room(*members):
    return StaticSessionContext(None, audience=list(members))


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


async def test_a_retraction_empties_the_buffer_so_the_text_is_never_embedded(cfg):
    t, _ = trig(cfg, window=2, min_interval_s=0)
    embedded = []
    orig = t.llm.embed

    async def recording(texts, model, **kw):
        embedded.extend(texts)
        return await orig(texts, model, **kw)

    t.llm.embed = recording
    await t.on_segments("t1", "s1", [seg("SECRET words")])
    await t.on_segments("t1", "s1", [seg("", "excluded")])
    await t.on_segments("t1", "s1", [seg("capital ratio"), seg("capital buffer")])
    assert embedded == ["capital ratio capital buffer"]


async def test_a_retraction_forgets_the_topic_it_compared_against(cfg):
    t, _ = trig(cfg, window=2, min_interval_s=0)
    await t.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")])
    await t.on_segments("t1", "s1", [seg("", "excluded")])
    assert await t.on_segments("t1", "s1", [seg("cyber incident phishing"), seg("cyber breach response")]) is None


async def test_a_retraction_during_the_embedding_call_drops_the_trigger(cfg):
    t, _ = trig(cfg, window=2, min_interval_s=0)
    await t.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")])
    orig = t.llm.embed

    async def retracting(texts, model, **kw):
        await t.on_segments("t1", "s1", [seg("", "excluded")])
        return await orig(texts, model, **kw)

    t.llm.embed = retracting
    assert await t.on_segments("t1", "s1", [seg("cyber incident phishing"), seg("cyber breach response")]) is None


@pytest.mark.parametrize("during_call", [False, True])
async def test_an_insight_built_from_retracted_speech_is_not_sent(cfg, during_call):
    t, _ = trig(cfg, window=2, min_interval_s=0)
    await t.on_segments("t1", "s1", [seg("capital ratio buffer"), seg("capital ratio stress")])
    fired = await t.on_segments("t1", "s1", [seg("cyber incident phishing"), seg("cyber breach response")])
    sent = []

    class Retracting(FakeRetriever):
        async def search(self, request):
            if during_call:
                await t.on_segments("t1", "s1", [seg("", "excluded")])
            return await super().search(request)

    async def publish(suffix, type, payload):
        sent.append((type, payload.get("reason")))

    retriever = Retracting([passage(1)])
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish, sessions=room("u1"))
    if not during_call:
        await t.on_segments("t1", "s1", [seg("", "excluded")])
    assert await gen.run(fired, ID, LiveContext()) is None
    assert sent == [("insight.skipped", "speech_retracted")]
    if not during_call:
        assert retriever.requests == [] and llm.calls == []


async def test_live_insight_one_retrieval_one_small_call_and_cached_per_topic(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": [
        {"title": "T", "body": "B", "severity": "low", "citation_ids": ["E1", "E7"]}]})
    retriever = FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    sent = []

    async def publish(suffix, type, payload):
        sent.append((suffix, type))

    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish, sessions=room("u1"))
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
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([]), t, sessions=room("u1"))
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    assert await gen.run(ev, ID, LiveContext("x")) is None and llm.calls == []


async def test_a_fact_that_is_not_a_trigger_does_not_fire_and_the_title_fact_names_the_topic(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    retriever = FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    assert await t.on_context_change("t1", "s1", {"presenter": "Dana"}) is None
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1", "agenda_item_title": "Capital plan"})
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, sessions=room("u1"))
    art = await gen.run(ev, ID, LiveContext())
    assert retriever.requests[0].query == "Capital plan" and art.type == "insights"


async def test_returning_to_an_item_hits_the_cache_even_if_other_facts_changed(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([passage(1)]), t, sessions=room("u1"))
    for item, presenter in (("a1", "Dana"), ("a2", "Dana"), ("a1", "Lee")):
        ev = await t.on_context_change("t1", "s1", {"agenda_item_id": item, "presenter": presenter})
        assert await gen.run(ev, ID, LiveContext("x"))
    assert len(llm.calls) == 2


async def test_cached_insight_is_shared_by_the_audience_and_rebuilt_after_a_change(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": []})
    t, _ = trig(cfg, min_interval_s=0)
    sessions = room("u1", "u2")
    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), FakeRetriever([passage(1)]), t, sessions=sessions)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1", "agenda_item_title": "Capital plan"})
    first = await gen.run(ev, ID, LiveContext())
    second = await gen.run(ev, ID.model_copy(update={"user_id": "u2"}), LiveContext())
    assert len(llm.calls) == 1 and first.artifact_id == second.artifact_id
    sessions.members = ["u1", "u2", "u3"]
    third = await gen.run(ev, ID, LiveContext())
    assert len(llm.calls) == 2 and third.artifact_id != first.artifact_id
    ev.context["agenda_item_title"] = "Revised capital plan"
    await gen.run(ev, ID, LiveContext())
    assert len(llm.calls) == 3


# ------------------------------------------------------------------ audience access

async def test_live_insight_never_contains_what_only_the_triggering_user_may_read(cfg):
    llm = FakeLLM(lambda m, model, schema: {"insights": [{"title": "T", "body": "B", "citation_ids": ["E1", "E2"]}]})
    retrieval = RetrievalService(
        InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"),
        InMemoryPrincipalResolver({("t1", "A"): {"g1"}, ("t1", "B"): set()}),
    )
    for doc_id, text, acl in (("open", "capital plan overview", []), ("secret", "capital plan SECRETMERGER", ["g1"])):
        await retrieval.ingest(DocumentBlob(
            tenant_id="t1", doc_id=doc_id, filename="d.md", media_type="text/markdown",
            data=f"# H\n\n{text}\n".encode(), acl_principals=acl))
    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), retrieval, t, sessions=room("A", "B"))
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    art = await gen.run(ev, ID.model_copy(update={"user_id": "A"}), LiveContext("capital plan"))
    assert art and "SECRETMERGER" not in llm.calls[0]["messages"][-1].content
    assert {c.doc_id for c in art.citations} == {"open"}
    assert "SECRETMERGER" not in art.model_dump_json()


@pytest.mark.parametrize("sessions", [None, StaticSessionContext(None), StaticSessionContext(None, audience=[])])
async def test_no_audience_means_no_search_no_model_call_and_a_reported_skip(cfg, sessions, caplog):
    llm, retriever = FakeLLM(), FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    sent = []

    async def publish(suffix, type, payload):
        sent.append((suffix, type, payload))

    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish, sessions=sessions)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    with caplog.at_level(logging.INFO):
        assert await gen.run(ev, ID, LiveContext("Capital plan")) is None
    assert retriever.requests == [] and llm.calls == []
    assert sent == [("insights", "insight.skipped", {"tenant_id": "t1", "session_id": "s1", "reason": "no_audience"})]
    assert "s1" in caplog.text and "Capital plan" not in caplog.text
    assert t._state[("t1", "s1")].in_flight is False


async def test_an_audience_that_grows_during_the_model_call_gets_nothing(cfg):
    sessions = room("u1")

    def reply(messages, model, schema):
        sessions.members = ["u1", "newcomer"]
        return {"insights": []}

    llm, retriever, sent = FakeLLM(reply), FakeRetriever([passage(1)]), []
    t, _ = trig(cfg, min_interval_s=0)

    async def publish(suffix, type, payload):
        sent.append((type, payload.get("reason"), "artifact" in payload))

    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish, sessions=sessions)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    assert await gen.run(ev, ID, LiveContext("x")) is None
    assert retriever.requests[0].audience == ["u1"]
    assert sent == [("insight.skipped", "audience_changed", False)]


async def test_a_retriever_that_refuses_audiences_is_a_reported_skip(cfg):
    async def token(tenant_id, user_id):
        raise AssertionError("nothing may be sent")

    llm, sent = FakeLLM(), []
    t, _ = trig(cfg, min_interval_s=0)

    async def publish(suffix, type, payload):
        sent.append((type, payload["reason"]))

    gen = LiveInsightGenerator(
        ModelCaller(llm, InMemoryTokenLimiter(), cfg), HttpRetriever("http://retrieval", token), t, publish,
        sessions=room("u1"))
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    assert await gen.run(ev, ID, LiveContext("x")) is None
    assert sent == [("insight.skipped", "retriever_refuses_audience")] and llm.calls == []


async def test_any_other_search_error_is_not_reported_as_a_skip(cfg):
    class Broken:
        async def search(self, request):
            raise ValueError("retrieval API returned an unexpected body")

    t, _ = trig(cfg, min_interval_s=0)
    gen = LiveInsightGenerator(
        ModelCaller(FakeLLM(), InMemoryTokenLimiter(), cfg), Broken(), t, sessions=room("u1"))
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    with pytest.raises(ValueError, match="unexpected body"):
        await gen.run(ev, ID, LiveContext("x"))


def test_live_insights_take_no_tools_and_offer_no_web_search(cfg):
    t, _ = trig(cfg)
    caller = ModelCaller(FakeLLM(), InMemoryTokenLimiter(), cfg)
    with pytest.raises(TypeError):
        LiveInsightGenerator(caller, FakeRetriever([]), t, tools=None)
    with pytest.raises(TypeError):
        LiveContext(web_search=True)


@pytest.mark.parametrize(("leaves", "delivered"), [("u1", False), ("u2", True)])
async def test_an_insight_is_not_delivered_once_the_identity_that_triggered_it_left(cfg, leaves, delivered):
    sessions = room("u1", "u2")

    def reply(messages, model, schema):
        sessions.members = [m for m in ("u1", "u2") if m != leaves]
        return {"insights": []}

    sent = []
    t, _ = trig(cfg, min_interval_s=0)

    async def publish(suffix, type, payload):
        sent.append((type, payload.get("reason")))

    gen = LiveInsightGenerator(
        ModelCaller(FakeLLM(reply), InMemoryTokenLimiter(), cfg), FakeRetriever([passage(1)]), t, publish,
        sessions=sessions)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    await gen.run(ev, ID, LiveContext("x"))
    assert sent == ([("insight.live", "context_change")] if delivered else [("insight.skipped", "audience_changed")])


async def test_an_insight_for_an_identity_already_outside_the_session_is_skipped_before_any_work(cfg):
    sessions = room("u2")  # ID is u1
    llm, retriever = FakeLLM(), FakeRetriever([passage(1)])
    t, _ = trig(cfg, min_interval_s=0)
    sent = []

    async def publish(suffix, type, payload):
        sent.append((type, payload.get("reason")))

    gen = LiveInsightGenerator(ModelCaller(llm, InMemoryTokenLimiter(), cfg), retriever, t, publish, sessions=sessions)
    ev = await t.on_context_change("t1", "s1", {"agenda_item_id": "a1"})
    assert await gen.run(ev, ID, LiveContext("x")) is None
    assert sent == [("insight.skipped", "audience_changed")] and retriever.requests == [] and llm.calls == []
