"""Interim chat text: the model streams, the asker's ephemeral channel gets ordered deltas, the answer is unchanged."""

import asyncio
import time

import pytest
from conftest import FakeRetriever
from test_agents_runtime import ALICE, BOB, make, responder, turn

from aiplane.agents import SessionBudget, realtime_publish
from aiplane.agents.partials import PartialSender
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Citation, Passage
from aiplane.realtime import InMemoryPublisher

ANSWER = "Capital is adequate [E1] and stable overall."


def partials(publisher):
    return [m for m in publisher.messages if m.type == "chat.partial"]


@pytest.fixture
def run(cfg):
    async def go(*, llm=None, who=ALICE, retriever=None, publish=None, **kw):
        publisher = InMemoryPublisher()
        rt, llm, deps = make(cfg, llm=llm or FakeLLM(responder(answer=ANSWER)), retriever=retriever,
                             publish=publish or realtime_publish(publisher), partial_interval_s=0, **kw)
        return rt, llm, deps, publisher
    return go


async def test_ordered_numbered_done_and_the_http_answer_is_unchanged(run):
    rt, _, _, publisher = await run()
    answer = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    got = [m.payload for m in partials(publisher)]
    assert [p["seq"] for p in got] == list(range(len(got))) and len(got) > 2
    assert got[-1]["done"] is True and got[-1]["text"] == "" and all(not p["done"] for p in got[:-1])
    assert "".join(p["text"] for p in got) == ANSWER == answer.text
    final = next(m for m in publisher.messages if m.type == "chat.message")
    assert {p["turn_id"] for p in got} == {final.payload["turn_id"]} and final.payload["answer"]["text"] == answer.text
    assert all(p["tenant_id"] == "t1" and p["user_id"] == "alice" for p in got)
    assert all(m.channel.startswith("ephemeral:t1.session.s1.") for m in partials(publisher))
    assert final.channel == "durable:t1.user.alice"


async def test_the_model_call_still_goes_through_the_context_builder_and_the_limiter(run):
    rt, llm, deps, _ = await run(budget=SessionBudget(100000))
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    call = llm.calls[-1]
    assert call["headers"]["x-tenant-id"] == "t1" and call["headers"]["x-feature"].startswith("chat_")
    assert "fact number 1" in call["messages"][-1].content  # the evidence slot of the built prompt
    assert deps.budget.used("t1", "s1") > 0  # usage from the stream is recorded


async def test_a_cached_answer_and_a_turn_without_a_session_send_no_partials(run):
    rt, _, _, publisher = await run()
    t = turn(persona_id="risk")
    await rt.handle_turn(t, ALICE)
    before = len(partials(publisher))
    await rt.handle_turn(t, ALICE)
    assert len(partials(publisher)) == before
    await rt.handle_turn(t.model_copy(update={"session_id": None, "conversation_id": "c9"}), ALICE)
    assert len(partials(publisher)) == before


class Breaks(FakeLLM):
    async def chat_stream(self, messages, model, **kw):
        yield "partial "
        raise RuntimeError("stream broke sekret")


async def test_a_midstream_failure_ends_with_a_failed_done_and_no_final_answer(run):
    llm = Breaks(responder())
    rt, _, _, publisher = await run(llm=llm)
    with pytest.raises(RuntimeError):
        await rt.handle_turn(turn(persona_id="risk"), ALICE)
    got = [m.payload for m in partials(publisher)]
    assert got[-1]["done"] is True and got[-1]["failed"] is True and got[0]["text"] == "partial "
    assert not [m for m in publisher.messages if m.type == "chat.message"]


async def test_a_failing_publisher_does_not_fail_the_turn_and_logs_only_the_class(run, caplog):
    sent = []

    async def publish(suffix, type, payload):
        if type == "chat.partial":
            raise ConnectionError("http://centrifugo/?key=sekret " + payload["text"])
        sent.append(type)

    rt, _, _, _ = await run(publish=publish)
    answer = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert answer.text == ANSWER and sent == ["chat.message"]
    assert "ConnectionError" in caplog.text and "sekret" not in caplog.text and "Capital" not in caplog.text


class PerUser(FakeRetriever):
    async def search(self, request):
        return [Passage(chunk_id="c1", text=f"secret of {request.user_id}", score=0.9,
                        citation=Citation(doc_id=f"{request.user_id}-doc", page=1, block_id="b1"))]


def echo(messages, model, schema):
    if schema and "route" in schema.get("properties", {}):
        return {"route": "documents", "reason": "t"}
    return "Saw " + " ".join(w for m in messages for w in m.content.split() if w in {"alice", "bob"}) + " [E1]"


async def test_a_user_gets_partials_built_only_from_their_own_evidence(run):
    texts = {}
    for who in (ALICE, BOB):
        rt, _, _, publisher = await run(llm=FakeLLM(echo), retriever=PerUser())
        await rt.handle_turn(turn(persona_id="risk"), who)
        texts[who.user_id] = "".join(m.payload["text"] for m in partials(publisher))
        assert {m.payload["user_id"] for m in partials(publisher)} == {who.user_id}
    assert "alice" in texts["alice"] and "bob" not in texts["alice"]
    assert "bob" in texts["bob"] and "alice" not in texts["bob"]


async def test_the_partial_channel_is_the_one_the_member_may_subscribe_to(run):
    from aiplane.agents import StaticSessionContext
    from aiplane.realtime import RealtimeTokenIssuer

    rt, _, _, publisher = await run()
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    issuer = RealtimeTokenIssuer("s" * 32, sessions=StaticSessionContext(None, audience=["alice", "bob"]))
    channels = {m.channel for m in partials(publisher)}
    assert len(channels) == 1
    assert await issuer.subscription_token(ALICE, channels.pop(), "s1")


# ---- batching, on the sender with a fake clock

class Tick:
    now = 0.0

    def __call__(self):
        return self.now


async def test_batching_sends_the_first_delta_at_once_then_at_most_one_per_interval_and_loses_nothing():
    sent, clock = [], Tick()

    async def publish(suffix, type, payload):
        sent.append(payload)

    async def admit():
        pass

    sender = PartialSender(publish, {"tenant_id": "t"}, 0.05, admit, clock=clock)
    for i in range(10):
        await sender.add(f"{i} ")
        clock.now += 0.02
    await sender.finish()
    assert sent[0]["text"] == "0 "
    assert len(sent) < 10 and [p["seq"] for p in sent] == list(range(len(sent)))
    assert "".join(p["text"] for p in sent) == "".join(f"{i} " for i in range(10)) and sent[-1]["done"]


async def test_a_membership_failure_stops_the_partials(caplog):
    sent = []

    async def publish(suffix, type, payload):
        sent.append(payload)

    async def admit():
        raise PermissionError("left the session")

    sender = PartialSender(publish, {}, 0, admit)
    await sender.add("x")
    await sender.finish()
    assert sent == []


async def test_the_membership_recheck_runs_every_2_seconds_and_a_failure_stops_later_partials():
    sent, checks, clock = [], [], Tick()
    removed = False

    async def publish(suffix, type, payload):
        sent.append(payload["text"])

    async def admit():
        checks.append(clock.now)
        if removed:
            raise PermissionError("left")

    async def settle():
        for _ in range(5):
            await asyncio.sleep(0)

    sender = PartialSender(publish, {}, 0, admit, clock=clock)
    await sender.add("a")
    await settle()
    assert sent == ["a"] and len(checks) == 1
    clock.now += 1.0
    await sender.add("b")
    await settle()
    assert sent == ["a", "b"] and len(checks) == 1  # within 2 s: no new check
    removed, clock.now = True, clock.now + 2.1
    await sender.add("c")
    await settle()
    await sender.add("d")
    await sender.finish()
    assert sent == ["a", "b"] and len(checks) == 2


async def test_finish_does_not_wait_for_a_publisher_that_hangs():
    async def publish(suffix, type, payload):
        await asyncio.sleep(60)

    async def admit():
        pass

    sender = PartialSender(publish, {}, 0, admit)
    await sender.add("a")
    await asyncio.sleep(0.01)
    started = time.monotonic()
    await sender.finish(timeout_s=0.1)
    assert time.monotonic() - started < 1 and sender._task.done()


async def test_a_cancelled_turn_with_a_hanging_publisher_ends_without_hanging(run):
    gate = asyncio.Event()

    async def publish(suffix, type, payload):
        if type == "chat.partial":
            await asyncio.sleep(60)

    class Slow(FakeLLM):
        async def chat_stream(self, messages, model, **kw):
            yield "one "
            gate.set()
            await asyncio.sleep(60)
            yield "two"

    rt, _, _, _ = await run(llm=Slow(responder()), publish=publish)
    task = asyncio.create_task(rt.handle_turn(turn(persona_id="risk"), ALICE))
    await gate.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 10)
