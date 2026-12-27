import asyncio

import pytest
from conftest import FakeRetriever, passage

from aiplane.agents import (
    AgentDeps,
    AgentRuntime,
    ChatTurn,
    SessionBudget,
    StaticSessionContext,
    realtime_publish,
)
from aiplane.agents.ports import ConversationTurn
from aiplane.agents.runtime import MembershipUnavailable
from aiplane.core import correlation
from aiplane.core.access import NotSessionMember
from aiplane.core.adapters.memory import InMemoryPrincipalResolver, InMemoryToolProvider
from aiplane.core.config import AgentsConfig
from aiplane.core.events import user_channel
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Identity, Persona, SearchScope
from aiplane.core.ports import Tool
from aiplane.limiter import InMemoryTokenLimiter
from aiplane.realtime import ChannelPolicy, InMemoryPublisher, RealtimeTokenIssuer
from aiplane_packs.meetings.context import meeting_context

ALICE = Identity(tenant_id="t1", user_id="alice", session_id="s1")
BOB = Identity(tenant_id="t1", user_id="bob", session_id="s1")


def responder(route="documents", answer="Capital is adequate [E1]."):
    def fn(messages, model, schema):
        if schema and "route" in schema.get("properties", {}):
            return {"route": route, "reason": "test"}
        return answer

    return fn


MEMBERS = ["alice", "bob", "carol", "ann@example.com"]


def sessions(context=None, audience=MEMBERS):
    return StaticSessionContext(context, audience=audience)


def make(cfg, *, llm=None, retriever=None, tools=None, state=None, principals=None, **kw):
    llm = llm or FakeLLM(responder())
    deps = AgentDeps(
        llm=llm,
        limiter=InMemoryTokenLimiter(),
        config=cfg,
        retriever=retriever or FakeRetriever(),
        principals=InMemoryPrincipalResolver(principals or {}),
        tools=tools,
        session_context=state if state is not None else sessions(),
        **kw,
    )
    return AgentRuntime(deps), llm, deps


def turn(msg="what is the capital position?", **kw):
    return ChatTurn(conversation_id="c1", session_id="s1", message=msg, **kw)


@pytest.mark.parametrize(
    ("msg", "route"),
    [
        ("What slide are we on?", "session_context"),
        ("which agenda item is this", "session_context"),
        ("who is presenting now", "session_context"),
        ("Please regenerate the insights", "long_task"),
        ("rebuild minutes for this meeting", "long_task"),
    ],
)
async def test_keyword_rules_use_zero_model_calls(cfg, msg, route):
    rt, llm, _ = make(cfg, state=sessions(meeting_context(slide=4, presenter="Dana")))
    ans = await rt.handle_turn(turn(msg), ALICE)
    assert ans.route == route and ans.model_calls == 0 and llm.calls == []


async def test_ui_scope_or_persona_routes_to_documents_without_routing_call(cfg):
    rt, llm, _ = make(cfg)
    ans = await rt.handle_turn(turn(scope=SearchScope(doc_ids=["d1"])), ALICE)
    assert ans.route == "documents" and ans.model_calls == 1 and len(llm.calls) == 1
    rt2, llm2, _ = make(cfg)
    ans2 = await rt2.handle_turn(turn(persona_id="risk"), ALICE)
    assert ans2.model_calls == 1 and llm2.calls[0]["model"] == "gpt-4o"  # large tier


async def test_model_routing_costs_one_extra_small_call(cfg):
    rt, llm, _ = make(cfg)
    ans = await rt.handle_turn(turn(), ALICE)
    assert ans.route == "documents" and ans.model_calls == 2 and len(llm.calls) == 2
    assert llm.calls[0]["model"] == "gpt-4o-mini" and llm.calls[0]["response_schema"]
    assert llm.calls[1]["headers"]["x-feature"] == "chat_documents"
    assert ans.grounded and len(ans.citations) == 1 and ans.citations[0].doc_id == "d1"


async def test_ungrounded_question_makes_no_answer_call(cfg):
    rt, llm, _ = make(cfg, retriever=FakeRetriever([]))
    ans = await rt.handle_turn(turn(scope=SearchScope(doc_ids=["d1"])), ALICE)
    assert ans.grounded is False and ans.model_calls == 0 and llm.calls == []
    assert "do not cover" in ans.text


async def test_low_scores_are_not_the_runtime_s_business(cfg):
    # the threshold lives in retrieval; fused scores (about 0.03) must not refuse an answer
    rt, llm, _ = make(cfg, retriever=FakeRetriever([passage(1, score=0.03)]))
    ans = await rt.handle_turn(turn(scope=SearchScope(doc_ids=["d1"])), ALICE)
    assert ans.route == "documents" and llm.calls


async def test_invalid_citation_ids_are_dropped_from_citations_and_text(cfg):
    llm = FakeLLM(responder(answer="Yes [E1] and also [E9]."))
    rt, _, _ = make(cfg, llm=llm)
    ans = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert len(ans.citations) == 1 and "[E9]" not in ans.text and "[E1]" in ans.text


async def test_answer_without_valid_citation_is_not_grounded_or_cached(cfg):
    llm = FakeLLM(responder(answer="Probably fine."))
    rt, _, _deps = make(cfg, llm=llm)
    t = turn(persona_id="risk")
    assert (await rt.handle_turn(t, ALICE)).grounded is False
    assert (await rt.handle_turn(t, ALICE)).cached is False


async def test_cache_hit_has_zero_calls_and_is_not_shared_across_principals(cfg):
    principals = {("t1", "alice"): {"board"}, ("t1", "bob"): {"staff"}, ("t1", "carol"): {"board"}}
    rt, llm, _ = make(cfg, principals=principals)
    t = turn(persona_id="risk")
    first = await rt.handle_turn(t, ALICE)
    assert first.cached is False and len(llm.calls) == 1
    again = await rt.handle_turn(turn("What is the capital position??", persona_id="risk"), ALICE)
    assert again.cached and again.model_calls == 0 and len(llm.calls) == 1
    other = await rt.handle_turn(t, BOB)  # different principals: must recompute
    assert other.cached is False and len(llm.calls) == 2
    same = await rt.handle_turn(t, Identity(tenant_id="t1", user_id="carol", session_id="s1"))
    assert same.cached is False  # access can differ between users with the same principals


class OwnDocuments(FakeRetriever):
    """Each user finds only their own documents, as with per-user checks at query time."""

    async def search(self, request):
        self.requests.append(request)
        return [passage(1, doc=f"{request.user_id}-private")]


@pytest.mark.parametrize("sid", ["s1", None])
@pytest.mark.parametrize("principals", [{}, {("t1", "alice"): {"board"}, ("t1", "bob"): {"staff"}}])
async def test_a_cached_answer_never_reaches_another_user_or_a_session_channel(cfg, sid, principals):
    publisher = InMemoryPublisher()
    rt, llm, _ = make(cfg, retriever=OwnDocuments(), principals=principals, publish=realtime_publish(publisher))
    t = turn(persona_id="risk").model_copy(update={"session_id": sid})
    first = await rt.handle_turn(t, ALICE)
    second = await rt.handle_turn(t, BOB)
    assert first.citations[0].doc_id == "alice-private"
    assert second.cached is False and second.citations[0].doc_id == "bob-private" and len(llm.calls) == 2
    finals = [m for m in publisher.messages if m.type == "chat.message"]
    assert all(".user." in m.channel for m in finals)
    assert len(finals) == (2 if sid else 0)


@pytest.mark.parametrize("change", [{"session_id": "s2"}, {"session_id": None}, {"conversation_id": "c2"}])
async def test_a_cached_answer_stays_in_its_session_and_conversation(cfg, change):
    """The prompt held that session's facts and that conversation's history."""
    rt, llm, _ = make(cfg, state=sessions(meeting_context(recent_transcript="only for s1")))
    t = turn(persona_id="risk")
    await rt.handle_turn(t, ALICE)
    assert (await rt.handle_turn(t, ALICE)).cached
    assert (await rt.handle_turn(t.model_copy(update=change), ALICE)).cached is False
    assert len(llm.calls) == 2


async def test_without_a_session_two_users_get_their_own_job_keys(cfg):
    rt, _, _ = make(cfg)
    t = turn("regenerate insights please").model_copy(update={"session_id": None})
    a, b = [(await rt.handle_turn(t, who)).job_request.idempotency_key for who in (ALICE, BOB)]
    assert a != b


async def test_cache_expires(cfg):
    now = [0.0]
    from aiplane.agents import AnswerCache

    rt, _llm, _ = make(cfg, cache=AnswerCache(ttl_s=10, clock=lambda: now[0]))
    t = turn(persona_id="risk")
    await rt.handle_turn(t, ALICE)
    now[0] = 11
    assert (await rt.handle_turn(t, ALICE)).cached is False


async def test_session_context_template_answer(cfg):
    state = sessions(meeting_context(slide=7, slide_title="Capital plan", agenda_item_title="Item 3", presenter="Dana"))
    rt, llm, _ = make(cfg, state=state)
    ans = await rt.handle_turn(turn("what slide are we on and who is presenting"), ALICE)
    assert "slide 7" in ans.text and "Dana" in ans.text and llm.calls == []


async def test_long_task_returns_job_request_with_idempotency_key(cfg):
    rt, llm, _ = make(cfg)
    ans = await rt.handle_turn(turn("regenerate insights please"), ALICE)
    jr = ans.job_request
    assert jr and jr.type == "insights" and jr.tenant_id == "t1" and jr.session_id == "s1"
    assert jr.idempotency_key and llm.calls == []
    unclear = await rt.handle_turn(turn("redo the summaries and agenda"), ALICE)
    assert unclear.job_request is not None


def tool(name, run, timeout_s=0.05):
    return Tool(name, name, run, timeout_s)


async def test_external_tool_timeout_is_reported_and_answer_still_produced(cfg):
    async def good(args):
        return [passage(1, doc="ext1")]

    async def slow(args):
        await asyncio.sleep(1)
        return []

    async def broken(args):
        raise RuntimeError("boom")

    provider = InMemoryToolProvider([tool("news", good), tool("slow", slow), tool("bad", broken)])
    llm = FakeLLM(responder(route="external"))
    rt, _, _ = make(cfg, llm=llm, tools=provider)
    ans = await rt.handle_turn(turn("what is the latest news on the regulator"), ALICE)
    assert ans.route == "external" and ans.grounded
    assert any(e.startswith("slow") and "timed out" in e for e in ans.tool_errors)
    assert any(e.startswith("bad") and "boom" in e for e in ans.tool_errors)
    assert ans.citations[0].external_source == "news"


async def test_persona_allowed_tools_filter_and_routing(cfg):
    called = []

    async def news(args):
        called.append("news")
        return [passage(1)]

    async def other(args):
        called.append("other")
        return [passage(2)]

    cfg2 = cfg.model_copy(deep=True)
    cfg2.personas.append(
        Persona(persona_id="ext", name="Ext", system_prompt="Cite [E1].", allowed_tools=["news"],
                status="published")
    )
    provider = InMemoryToolProvider([tool("news", news), tool("other", other)])
    llm = FakeLLM(responder(route="external"))
    rt, _, _ = make(cfg2, llm=llm, tools=provider)
    ans = await rt.handle_turn(turn("latest on the regulator", persona_id="ext"), ALICE)
    assert ans.route == "external" and called == ["news"] and ans.model_calls == 2


async def test_streaming_callback_called_once_with_full_text(cfg):
    got = []

    async def on_token(t):
        got.append(t)

    rt, _, _ = make(cfg)
    ans = await rt.handle_turn(turn(persona_id="risk"), ALICE, on_token)
    assert got == [ans.text]


async def test_final_message_published_with_tenant_and_session(cfg):
    sent = []

    async def publish(suffix, type, payload):
        sent.append((suffix, type, payload))

    rt, _, _ = make(cfg, publish=publish)
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    final = next(m for m in sent if m[1] == "chat.message")
    assert final[0] == "user"
    assert final[2]["tenant_id"] == "t1" and final[2]["session_id"] == "s1"


async def test_a_chat_answer_reaches_only_the_asker_never_the_session_chat_channel(cfg):
    publisher = InMemoryPublisher()
    rt, _, _ = make(cfg, publish=realtime_publish(publisher))
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert [m.channel for m in publisher.messages if m.type == "chat.message"] == ["durable:t1.user.alice"]
    issuer = RealtimeTokenIssuer(
        "s" * 32, policy=ChannelPolicy(role_suffixes=cfg.realtime.role_suffixes), sessions=sessions()
    )
    for message in publisher.messages:  # the answer and its interim text: Alice may join each, Bob neither
        assert await issuer.subscription_token(ALICE, message.channel, "s1")
        with pytest.raises(PermissionError):
            await issuer.subscription_token(BOB, message.channel, "s1")


async def test_old_turns_are_summarised_only_past_the_token_threshold(cfg):
    def fn(messages, model, schema):
        if schema and "route" in schema.get("properties", {}):
            return {"route": "documents", "reason": "x"}
        if "Condense" in messages[0].content:
            return "SUMMARY"
        return "ok [E1]"

    llm = FakeLLM(fn)
    long = "word " * 120
    rt, _, deps = make(cfg, llm=llm, keep_recent_turns=2)
    # One long turn stays under, two go over, with tiktoken or with the estimate.
    deps.recent_token_threshold = rt.counter.count(long) * 3 // 2
    a1 = await rt.handle_turn(turn(long, persona_id="risk"), ALICE)
    assert a1.model_calls == 1  # below threshold: no summary call
    a2 = await rt.handle_turn(turn(long + "again", persona_id="risk"), ALICE)
    assert a2.model_calls == 2  # answer + the single summary call
    state = await deps.conversations.load("t1", "alice", "c1")
    assert state.summary == "SUMMARY" and state.summarised_turns == 2
    a3 = await rt.handle_turn(turn("short question", persona_id="risk"), ALICE)
    assert a3.model_calls == 1
    prompt = llm.calls[-1]["messages"][1].content
    assert "Summary of earlier turns: SUMMARY" in prompt


async def test_conversations_are_private_per_user(cfg):
    rt, _llm, deps = make(cfg)
    await rt.handle_turn(turn("secret question", persona_id="risk"), ALICE)
    assert (await deps.conversations.load("t1", "bob", "c1")).turns == []


async def test_budget_records_usage(cfg):
    budget = SessionBudget(1_000_000)
    rt, _, _ = make(cfg, budget=budget)
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert budget.used("t1", "s1") > 0


async def test_long_task_job_request_passes_the_correlation_id_through(cfg):
    rt, _, _ = make(cfg)
    token = correlation.current.set("req-3")
    try:
        ans = await rt.handle_turn(turn("regenerate insights please"), ALICE)
    finally:
        correlation.current.reset(token)
    assert ans.job_request.correlation_id == "req-3"


async def test_session_context_answers_only_what_was_asked_and_says_what_is_missing(cfg):
    rt, _, _ = make(cfg, state=sessions(meeting_context(slide=7, slide_title="Capital plan")))
    ans = await rt.handle_turn(turn("who is presenting"), ALICE)
    assert ans.text == "No presenter is set." and ans.grounded


async def test_session_context_and_recent_text_reach_the_answer_prompt(cfg):
    state = sessions(meeting_context(agenda_item_title="Item 3", recent_transcript="we were saying"))
    rt, llm, _ = make(cfg, state=state)
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    prompt = llm.calls[0]["messages"][1].content
    assert "Agenda item title: Item 3" in prompt and "we were saying" in prompt


async def test_without_agent_configuration_no_rule_is_built_in(cfg):
    bare = cfg.model_copy(update={"agents": AgentsConfig()})
    rt, llm, _ = make(bare)
    for msg in ("What slide are we on?", "Please regenerate the insights"):
        assert (await rt.handle_turn(turn(msg), ALICE)).route == "documents"
    assert len(llm.calls) == 4  # routed by the model both times


async def test_an_email_style_user_id_gets_and_keeps_the_answer(cfg, caplog):
    publisher = InMemoryPublisher()
    rt, _, deps = make(cfg, publish=realtime_publish(publisher))
    who = ALICE.model_copy(update={"user_id": "ann@example.com"})
    answer = await rt.handle_turn(turn(persona_id="risk"), who)
    assert answer.text == "Capital is adequate [E1]."
    assert [m.channel for m in publisher.messages if m.type == "chat.message"] == [user_channel("t1", "ann@example.com")]
    state = await deps.conversations.load("t1", "ann@example.com", "c1")
    assert [t.role for t in state.turns] == ["user", "assistant"]
    assert "Capital" not in caplog.text and "ann@example.com" not in caplog.text


async def test_a_non_member_is_refused_before_anything_happens(cfg):
    class Recording(StaticSessionContext):
        reads = 0

        async def current(self, tenant_id, session_id):
            self.reads += 1
            return self.context

    state = Recording(meeting_context(slide=4), audience=["alice"])
    published = []

    async def publish(suffix, type, payload):
        published.append(type)

    budget = SessionBudget(1_000_000)
    rt, llm, deps = make(cfg, state=state, publish=publish, budget=budget)
    question = turn(persona_id="risk")
    await rt.handle_turn(question, ALICE)  # primes the answer cache
    before = (len(llm.calls), budget.used("t1", "s1"), state.reads, len(published), len(deps.retriever.requests))
    for t in (question, turn("who is presenting"), turn("regenerate insights please")):
        with pytest.raises(NotSessionMember):
            await rt.handle_turn(t, BOB)  # same principals as alice, so the cache would hit
    assert (len(llm.calls), budget.used("t1", "s1"), state.reads, len(published), len(deps.retriever.requests)) == before
    assert (await deps.conversations.load("t1", "bob", "c1")).turns == []


class Roster:
    """An audience port whose answer the test changes while a model call is running."""

    def __init__(self, members):
        self.members, self.broken = list(members), False

    async def current(self, tenant_id, session_id):
        return None

    async def audience(self, tenant_id, session_id):
        if self.broken:
            raise ConnectionError("postgres://user:password@host is down")
        return list(self.members)


@pytest.mark.parametrize("change", ["removed", "unreadable"])
async def test_a_member_removed_while_the_answer_is_built_gets_nothing(cfg, change):
    roster = Roster(["alice", "bob"])

    def leave(messages, model, schema):
        if change == "removed":
            roster.members.remove("alice")
        else:
            roster.broken = True
        return "Capital is adequate [E1]."

    published, streamed = [], []

    async def publish(suffix, type, payload):
        published.append(type)

    async def on_token(text):
        streamed.append(text)

    rt, _, deps = make(cfg, llm=FakeLLM(leave), state=roster, publish=publish)
    with pytest.raises(NotSessionMember if change == "removed" else MembershipUnavailable) as err:
        await rt.handle_turn(turn(persona_id="risk"), ALICE, on_token)
    assert "password" not in str(err.value)
    assert published == [] and streamed == []
    assert (await deps.conversations.load("t1", "alice", "c1")).turns == []


async def test_a_session_turn_without_a_session_context_is_refused_and_others_are_unchanged(cfg):
    rt, llm, deps = make(cfg)
    deps.session_context = None
    with pytest.raises(NotSessionMember):
        await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert llm.calls == []
    answer = await rt.handle_turn(ChatTurn(conversation_id="c1", message="capital?", persona_id="risk"), ALICE)
    assert answer.grounded


async def test_callers_without_a_user_id_share_no_cached_answer(cfg):
    rt, llm, _ = make(cfg)
    nameless = Identity(tenant_id="t1", user_id="")
    t = turn(persona_id="risk").model_copy(update={"session_id": None})
    await rt.handle_turn(t, nameless)
    assert (await rt.handle_turn(t, nameless)).cached is False and len(llm.calls) == 2


async def test_callers_without_a_user_id_keep_no_conversation_history(cfg):
    rt, llm, _ = make(cfg)
    rt.deps.recent_token_threshold, rt.deps.keep_recent_turns = 0, 0  # would summarise at once
    nameless = Identity(tenant_id="t1", user_id="")
    t = turn(persona_id="risk").model_copy(update={"session_id": None})
    await rt.deps.conversations.append("t1", "", t.conversation_id, [ConversationTurn(role="user", content="SECRET")])
    await rt.handle_turn(t, nameless)
    state = await rt.deps.conversations.load("t1", "", t.conversation_id)
    assert [x.content for x in state.turns] == ["SECRET"] and not state.summary
    assert len(llm.calls) == 1 and "SECRET" not in str(llm.calls)
