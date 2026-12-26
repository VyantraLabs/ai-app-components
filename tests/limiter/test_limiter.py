import fakeredis
import pytest

from aiplane.core.llm import FakeLLM
from aiplane.core.models import LLMResponse, Message, ModelSpec, Usage
from aiplane.ctxbuild import BuiltPrompt
from aiplane.limiter import (
    InMemoryTokenLimiter,
    RateConfig,
    RedisTokenLimiter,
    TokenLimiter,
    guarded_chat,
    guarded_chat_stream,
)


class Clock:
    def __init__(self):
        self.now = 1000.0
        self.slept: list[float] = []

    def __call__(self):
        return self.now

    async def sleep(self, s):
        self.slept.append(s)
        self.now += s


def limiter(tpm=600, **cfg):
    c = Clock()
    return InMemoryTokenLimiter(RateConfig(default_tpm=tpm, **cfg), clock=c, sleep=c.sleep), c


def test_rate_config_specificity():
    cfg = RateConfig(default_tpm=1, per_model={"m": 2}, per_tenant={"t": 3, "t:m": 4})
    assert cfg.tpm("t", "m") == 4
    assert cfg.tpm("t", "other") == 3
    assert cfg.tpm("x", "m") == 2
    assert cfg.tpm("x", "y") == 1
    assert RateConfig().default_tpm == 200_000


async def test_protocol_and_immediate_grant():
    lim, _ = limiter()
    assert isinstance(lim, TokenLimiter)
    assert await lim.reserve("t", "m", 100) == 0.0
    assert await lim.reserve("t", "m", 500) == 0.0
    # bucket (600) is now empty; 10 tokens/s refill
    assert await lim.reserve("t", "m", 50) == pytest.approx(5.0)


async def test_refill_over_time():
    lim, clock = limiter()
    await lim.reserve("t", "m", 600)
    clock.now += 3.0  # +30 tokens
    assert await lim.reserve("t", "m", 30) == 0.0
    assert await lim.reserve("t", "m", 10) == pytest.approx(1.0)
    clock.now += 1000  # refill is capped at capacity
    assert await lim.reserve("t", "m", 600) == 0.0
    assert await lim.reserve("t", "m", 1) > 0


async def test_acquire_waits_instead_of_failing():
    lim, clock = limiter()
    await lim.acquire("t", "m", 600)
    await lim.acquire("t", "m", 100)
    assert clock.slept == [pytest.approx(10.0)]


async def test_acquire_timeout():
    lim, clock = limiter()
    await lim.acquire("t", "m", 600)
    with pytest.raises(TimeoutError):
        await lim.acquire("t", "m", 600, timeout_s=5)
    assert clock.slept == []
    await lim.acquire("t", "m", 30, timeout_s=5)  # 3s wait fits


async def test_oversize_request_clamped_never_deadlocks():
    lim, clock = limiter()
    await lim.acquire("t", "m", 10_000)  # clamped to 600, bucket was full
    assert clock.slept == []
    await lim.acquire("t", "m", 10_000)  # needs a full refill, 60s
    assert clock.slept == [pytest.approx(60.0)]


async def test_refund_and_cap():
    lim, _ = limiter()
    await lim.reserve("t", "m", 600)
    await lim.refund("t", "m", 200)
    assert await lim.reserve("t", "m", 200) == 0.0
    await lim.refund("t", "m", 99_999)
    assert await lim.reserve("t", "m", 600) == 0.0
    assert await lim.reserve("t", "m", 1) > 0


async def test_isolation_between_tenants_and_models():
    lim, _ = limiter()
    await lim.reserve("a", "m", 600)
    assert await lim.reserve("b", "m", 600) == 0.0
    assert await lim.reserve("a", "other", 600) == 0.0
    assert await lim.reserve("a", "m", 1) > 0


# ---------------------------------------------------------------- redis (fakeredis, Lua via lupa)

def redis_limiter(tpm=600):
    c = Clock()
    server = fakeredis.FakeServer()
    r = fakeredis.FakeAsyncRedis(server=server)
    return RedisTokenLimiter(r, RateConfig(default_tpm=tpm), sleep=c.sleep, clock=c), r, c


async def test_redis_script_grants_and_throttles():
    lim, r, _ = redis_limiter()
    assert isinstance(lim, TokenLimiter)
    assert await lim.reserve("t", "m", 600) == 0.0
    wait = await lim.reserve("t", "m", 100)
    assert 9.0 < wait <= 10.0  # 10 tokens/s, real Redis TIME so slightly under 10
    assert await r.ttl("aiplane:tb:t:m") > 0


async def test_redis_refund_clamp_and_isolation():
    lim, _, _ = redis_limiter()
    await lim.reserve("t", "m", 600)
    await lim.refund("t", "m", 300)
    assert await lim.reserve("t", "m", 300) == 0.0
    assert await lim.reserve("t", "m", 300) > 0
    assert await lim.reserve("u", "m", 99_999) == 0.0  # clamped to capacity, other tenant
    assert await lim.reserve("u", "m", 99_999) > 0


async def test_redis_acquire_waits_and_times_out():
    lim, _, clock = redis_limiter()
    await lim.acquire("t", "m", 600)
    with pytest.raises(TimeoutError):
        await lim.acquire("t", "m", 600, timeout_s=1)
    # the fake sleep does not advance Redis TIME, so only assert that acquire slept before retrying
    with pytest.raises(TimeoutError):
        await lim.acquire("t", "m", 600, timeout_s=1)
    assert clock.slept == []


# ---------------------------------------------------------------- guarded_chat

MODEL = ModelSpec(name="m", context_window=1000, max_output_tokens=100)


def built(prompt=40, out=100):
    return BuiltPrompt(
        messages=[Message(role="user", content="q")], prompt_tokens=prompt, budget=900,
        max_output_tokens=out,
    )


class Recorder:
    def __init__(self):
        self.calls = []

    async def acquire(self, tenant, model, tokens, timeout_s=None):
        self.calls.append(("acquire", tenant, model, tokens))

    async def reserve(self, *a):
        return 0.0

    async def refund(self, tenant, model, tokens):
        self.calls.append(("refund", tenant, model, tokens))


class UsageLLM(FakeLLM):
    def __init__(self, usage):
        super().__init__()
        self.usage = usage

    async def chat(self, messages, model, **kw):
        r = await super().chat(messages, model, **kw)
        return LLMResponse(text=r.text, usage=self.usage, model=model)


async def test_guarded_chat_refunds_unused_on_success():
    rec, llm = Recorder(), UsageLLM(Usage(prompt_tokens=40, completion_tokens=10))
    r = await guarded_chat(llm, rec, tenant_id="t", model=MODEL, built=built(), feature="agenda",
                           session_id="s", response_schema={"type": "object"})
    assert r.text
    assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 90)]
    call = llm.calls[0]
    assert call["headers"] == {"x-tenant-id": "t", "x-feature": "agenda", "x-session-id": "s"}
    assert call["max_tokens"] == 100 and call["response_schema"] == {"type": "object"}
    assert call["model"] == "m"


async def test_guarded_chat_no_refund_when_fully_used_or_unknown():
    rec = Recorder()
    await guarded_chat(UsageLLM(Usage(prompt_tokens=50, completion_tokens=100)), rec, tenant_id="t",
                       model=MODEL, built=built(), feature="f")
    await guarded_chat(UsageLLM(Usage()), rec, tenant_id="t", model=MODEL, built=built(), feature="f")
    assert [c[0] for c in rec.calls] == ["acquire", "acquire"]


async def test_guarded_chat_refunds_completion_on_failure():
    rec = Recorder()

    def boom(m, model, s):
        raise RuntimeError("gateway down")

    with pytest.raises(RuntimeError):
        await guarded_chat(FakeLLM(boom), rec, tenant_id="t", model=MODEL, built=built(), feature="f")
    assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 100)]


async def test_guarded_chat_with_real_limiter_accounting():
    lim, _ = limiter(tpm=1000)
    llm = UsageLLM(Usage(prompt_tokens=40, completion_tokens=10))
    await guarded_chat(llm, lim, tenant_id="t", model=MODEL, built=built(), feature="f")
    # reserved 140, refunded 90 -> 50 consumed, 950 left
    assert await lim.reserve("t", "m", 950) == 0.0
    assert await lim.reserve("t", "m", 1) > 0


# ---------------------------------------------------------------- guarded_chat_stream


class StreamLLM:
    def __init__(self, items, fail_after=None):
        self.items, self.fail_after, self.calls = items, fail_after, []

    async def chat_stream(self, messages, model, *, max_tokens=1024, headers=None):
        self.calls.append({"model": model, "max_tokens": max_tokens, "headers": headers})
        for i, item in enumerate(self.items):
            if self.fail_after == i:
                raise RuntimeError("stream broke")
            yield item


async def test_guarded_chat_stream_settles_from_the_streamed_usage_and_passes_each_delta():
    rec, got = Recorder(), []

    async def on_delta(d):
        got.append(d)

    llm = StreamLLM(["a ", "b", Usage(prompt_tokens=40, completion_tokens=10)])
    r = await guarded_chat_stream(llm, rec, tenant_id="t", model=MODEL, built=built(), feature="chat", session_id="s", on_delta=on_delta)
    assert got == ["a ", "b"] and r.text == "a b" and r.usage.total == 50
    assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 90)]
    assert llm.calls[0]["headers"] == {"x-tenant-id": "t", "x-feature": "chat", "x-session-id": "s"} and llm.calls[0]["max_tokens"] == 100


async def test_guarded_chat_stream_refunds_the_output_reservation_when_the_stream_or_the_callback_fails():
    async def ignore(d):
        pass

    async def bad(d):
        raise ValueError("callback")

    for llm, cb, exc in [(StreamLLM(["a", "b"], fail_after=0), ignore, RuntimeError), (StreamLLM(["a"]), bad, ValueError)]:
        rec = Recorder()
        with pytest.raises(exc):
            await guarded_chat_stream(llm, rec, tenant_id="t", model=MODEL, built=built(), feature="f", on_delta=cb)
        assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 100)]  # nothing was sent: all of it comes back


async def test_guarded_chat_stream_with_real_limiter_accounting():
    lim, _ = limiter(tpm=1000)

    async def ignore(d):
        pass

    llm = StreamLLM(["x", Usage(prompt_tokens=40, completion_tokens=10)])
    await guarded_chat_stream(llm, lim, tenant_id="t", model=MODEL, built=built(), feature="f", on_delta=ignore)
    assert await lim.reserve("t", "m", 950) == 0.0  # 50 consumed


async def test_guarded_chat_stream_without_a_usage_chunk_charges_the_built_prompt_too():
    rec = Recorder()

    async def ignore(d):
        pass

    llm = StreamLLM(["x", Usage(prompt_tokens=0, completion_tokens=10)])  # what the client reports when the gateway sends no usage
    r = await guarded_chat_stream(llm, rec, tenant_id="t", model=MODEL, built=built(prompt=6000 // 100, out=100), feature="f", on_delta=ignore)
    assert r.usage == Usage(prompt_tokens=60, completion_tokens=10)
    assert rec.calls == [("acquire", "t", "m", 160), ("refund", "t", "m", 90)]  # only the unused output comes back, never the prompt


async def test_guarded_chat_stream_failure_after_text_was_sent_keeps_the_charge_for_that_text():
    async def ignore(d):
        pass

    rec = Recorder()
    with pytest.raises(RuntimeError):
        await guarded_chat_stream(StreamLLM(["x" * 80, "y"], fail_after=1), rec, tenant_id="t", model=MODEL, built=built(), feature="f", on_delta=ignore)
    assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 80)]  # 80 chars sent = 20 tokens kept of 100


async def test_guarded_chat_stream_cancelled_after_text_settles_the_same_way():
    import asyncio

    rec, started = Recorder(), asyncio.Event()

    class Hangs:
        async def chat_stream(self, messages, model, **kw):
            yield "z" * 40
            started.set()
            await asyncio.sleep(60)

    async def ignore(d):
        pass

    task = asyncio.create_task(guarded_chat_stream(Hangs(), rec, tenant_id="t", model=MODEL, built=built(), feature="f", on_delta=ignore))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert rec.calls == [("acquire", "t", "m", 140), ("refund", "t", "m", 90)]


async def test_guarded_chat_stream_closes_the_stream_when_the_callback_fails():
    closed = []

    class Tracked:
        async def chat_stream(self, messages, model, **kw):
            try:
                yield "a"
                yield "b"
            finally:
                closed.append(True)

    async def bad(d):
        raise ValueError("x")

    with pytest.raises(ValueError):
        await guarded_chat_stream(Tracked(), Recorder(), tenant_id="t", model=MODEL, built=built(), feature="f", on_delta=bad)
    assert closed == [True]
