"""One `chat.turn` audit event per turn, ids and counts only; failed partials are counted without ids."""
import pytest
from conftest import FakeRetriever, passage
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from test_agents_runtime import ALICE, BOB, make, responder, sessions, turn
from test_agents_streaming import Breaks, partials

from aiplane.agents import realtime_publish
from aiplane.agents.runtime import MembershipUnavailable
from aiplane.core import correlation, telemetry
from aiplane.core.access import NotSessionMember
from aiplane.core.llm import FakeLLM
from aiplane.realtime import InMemoryPublisher

ANSWER = "Capital is adequate [E1] and stable overall."
QUESTION = "what is the SECRETWORD capital position?"


class Collect:
    def __init__(self):
        self.got = []

    async def record(self, event):
        self.got.append(event)


@pytest.fixture
def sink():
    s = Collect()
    telemetry.install(telemetry.AuditEmitter([s]), service="t")
    yield s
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


async def events(sink, action="chat.turn"):
    await telemetry._emitter.aclose()
    return [e for e in sink.got if e.action == action]


async def test_a_turn_is_one_event_with_counts_and_no_text(cfg, sink):
    correlation.current.set("corr-1")
    publisher = InMemoryPublisher()
    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)), publish=realtime_publish(publisher), partial_interval_s=0)
    answer = await rt.handle_turn(turn(QUESTION, persona_id="risk"), ALICE)
    assert answer.text == ANSWER
    (e,) = await events(sink)
    assert (e.outcome, e.tenant_id, e.user_id, e.correlation_id) == ("success", "t1", "alice", "corr-1")
    assert e.target == {"session_id": "s1", "conversation_id": "c1"}
    sent = [m for m in partials(publisher) if not m.payload["done"]]
    assert e.attributes == {"persona": "risk", "model_calls": answer.model_calls, "partial_count": len(sent), "cache_hit": False}
    assert len(sent) > 1
    assert "SECRETWORD" not in e.model_dump_json() and "Capital" not in e.model_dump_json()


async def test_a_cached_answer_is_flagged_and_still_one_event_per_turn(cfg, sink):
    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)))
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    first, second = await events(sink)
    assert (first.attributes["cache_hit"], second.attributes["cache_hit"], second.attributes["model_calls"]) == (False, True, 0)


async def test_a_non_member_is_denied_with_a_reason_code(cfg, sink):
    rt, _, _ = make(cfg, state=sessions(audience=["alice"]))
    with pytest.raises(NotSessionMember):
        await rt.handle_turn(turn(QUESTION), BOB)
    (e,) = await events(sink)
    assert (e.outcome, e.reason, e.user_id) == ("denied", "not_a_session_member", "bob")
    assert "SECRETWORD" not in e.model_dump_json()


async def test_failures_are_errors_with_the_class_name_only(cfg, sink):
    rt, _, _ = make(cfg, llm=Breaks(responder()), publish=realtime_publish(InMemoryPublisher()), partial_interval_s=0)
    with pytest.raises(RuntimeError):
        await rt.handle_turn(turn(QUESTION, persona_id="risk"), ALICE)

    class Down:
        async def current(self, *a):
            return None

        async def audience(self, *a):
            raise ConnectionError("postgres://u:pw@h")

    rt, _, _ = make(cfg, state=Down())
    with pytest.raises(MembershipUnavailable):
        await rt.handle_turn(turn(QUESTION), ALICE)
    got = await events(sink)
    assert [(e.outcome, e.reason) for e in got] == [("error", "RuntimeError"), ("error", "MembershipUnavailable")]
    assert "pw" not in "".join(e.model_dump_json() for e in got)


async def test_model_calls_audit_usage_with_the_asker(cfg, sink):
    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)))
    await rt.handle_turn(turn(QUESTION, persona_id="risk"), ALICE)
    usage = await events(sink, "usage.model")
    assert usage and {e.user_id for e in usage} == {"alice"}


async def test_a_failing_partial_publisher_is_counted_once_without_ids(cfg, sink, reader):
    async def publish(suffix, type, payload):
        if type == "chat.partial":
            raise ConnectionError("down")

    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)), publish=publish, partial_interval_s=0)
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    (p,) = points(reader, "aiplane.chat.partial_failures")
    assert (p.value, dict(p.attributes)) == (1, {})
    (e,) = await events(sink)
    assert e.attributes["partial_count"] == 0


class Degraded(list):
    degraded = True


async def test_a_reranker_fallback_marks_the_answer_degraded_and_counts_it(cfg, reader):
    class R(FakeRetriever):
        async def search(self, request):
            return Degraded(await super().search(request))

    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)), retriever=R([passage(1)]))
    ans = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert ans.degraded is True and ans.grounded
    (p,) = points(reader, "aiplane.agents.degraded_answers")
    assert (p.value, dict(p.attributes)) == (1, {})
    # a degraded answer is not cached, so the next turn re-searches once the reranker is back
    await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert points(reader, "aiplane.agents.degraded_answers")[0].value == 2


async def test_a_normal_answer_is_not_degraded_and_old_clients_can_ignore_the_field(cfg, reader):
    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)))
    ans = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert ans.degraded is False and not points(reader, "aiplane.agents.degraded_answers")
    from aiplane.agents.models import ChatAnswer

    assert ChatAnswer.model_validate({"text": "x", "route": "documents"}).degraded is False


async def test_a_client_backed_retriever_carries_degraded_to_the_answer(cfg):
    import httpx

    from aiplane.retrieval.client import HttpRetriever

    body = [passage(1).model_dump(mode="json")]

    async def tokens(tenant_id, user_id):
        return "tok"

    def handler(request):
        return httpx.Response(200, json=body, headers={"X-Aiplane-Degraded": "true"})

    client = HttpRetriever("http://r", tokens, transport=httpx.MockTransport(handler))
    rt, _, _ = make(cfg, llm=FakeLLM(responder(answer=ANSWER)), retriever=client)
    ans = await rt.handle_turn(turn(persona_id="risk"), ALICE)
    assert ans.degraded is True and ans.grounded
