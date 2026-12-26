"""The guard measures every model call, audits its usage once, and counts refusals; no ids in metrics."""
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from aiplane.core import telemetry
from aiplane.core.llm import FakeLLM
from aiplane.core.models import LLMResponse, Message, ModelSpec, Usage
from aiplane.ctxbuild import BuiltPrompt
from aiplane.limiter import (
    InMemoryTokenLimiter,
    RateConfig,
    guarded_chat,
    guarded_chat_stream,
)

MODEL = ModelSpec(name="m-1", context_window=1000, max_output_tokens=100)
BUILT = BuiltPrompt(messages=[Message(role="user", content="SECRET question")], prompt_tokens=40, budget=900, max_output_tokens=100)


@pytest.fixture
def reader(monkeypatch):
    r = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[r])
    monkeypatch.setattr(telemetry, "meter", lambda: provider.get_meter("aiplane"))
    monkeypatch.setattr(telemetry, "_instruments", {})
    return r


class Collect:
    def __init__(self):
        self.got = []

    async def record(self, event):
        self.got.append(event)


@pytest.fixture
def sink():
    s = Collect()
    emitter = telemetry.AuditEmitter([s])
    telemetry.install(emitter, service="t")
    yield s
    telemetry.install(None)


def points(reader, name):
    data = reader.get_metrics_data()
    return [p for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics if m.name == name for p in m.data.data_points]


class UsageLLM(FakeLLM):
    async def chat(self, messages, model, **kw):
        return LLMResponse(text="SECRET answer", usage=Usage(prompt_tokens=40, completion_tokens=10), model=model)

    async def chat_stream(self, messages, model, **kw):
        yield "SECRET "
        yield Usage(prompt_tokens=40, completion_tokens=10)


class Boom(FakeLLM):
    async def chat(self, messages, model, **kw):
        raise RuntimeError("SECRET detail")


def lim():
    return InMemoryTokenLimiter(RateConfig(default_tpm=6000))


async def drain():
    await telemetry._emitter.aclose()


async def test_chat_call_emits_metrics_and_one_usage_event(reader, sink):
    await guarded_chat(UsageLLM(), lim(), tenant_id="t1", user_id="u1", model=MODEL, built=BUILT, feature="chat_documents", session_id="s1")
    await drain()
    (e,) = sink.got
    assert (e.action, e.outcome, e.tenant_id, e.user_id, e.target) == ("usage.model", "success", "t1", "u1", {"session_id": "s1"})
    assert e.attributes == {"model": "m-1", "tokens_in": 40, "tokens_out": 10, "feature": "chat_documents"}
    assert "SECRET" not in e.model_dump_json()
    assert {tuple(p.attributes.items()): p.value for p in points(reader, "aiplane.model.tokens")} == {
        (("model", "m-1"), ("direction", "in")): 40, (("model", "m-1"), ("direction", "out")): 10}
    (d,) = points(reader, "aiplane.model.call.duration")
    assert dict(d.attributes) == {"model": "m-1", "outcome": "success"}


async def test_stream_call_emits_one_usage_event(reader, sink):
    async def on_delta(_):
        pass

    await guarded_chat_stream(UsageLLM(), lim(), tenant_id="t1", model=MODEL, built=BUILT, feature="f", on_delta=on_delta)
    await drain()
    (e,) = sink.got
    assert e.action == "usage.model" and e.user_id is None and e.attributes["tokens_out"] == 10


async def test_failed_call_is_an_error_metric_and_no_usage_event(reader, sink):
    with pytest.raises(RuntimeError):
        await guarded_chat(Boom(), lim(), tenant_id="t1", model=MODEL, built=BUILT, feature="f")
    await drain()
    assert sink.got == []
    (d,) = points(reader, "aiplane.model.call.duration")
    assert dict(d.attributes) == {"model": "m-1", "outcome": "error"}


async def test_rate_limit_timeout_is_counted_by_reason_only(reader):
    limiter = InMemoryTokenLimiter(RateConfig(default_tpm=60))
    await limiter.acquire("t1", "m-1", 60)
    with pytest.raises(TimeoutError):
        await limiter.acquire("t1", "m-1", 60, timeout_s=1)
    (p,) = points(reader, "aiplane.limiter.rejections")
    assert (dict(p.attributes), p.value) == ({"reason": "timeout"}, 1)
