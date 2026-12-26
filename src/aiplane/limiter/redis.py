"""Fleet-wide token bucket in Redis: one atomic Lua script, time taken from Redis TIME.

Key `aiplane:tb:{tenant}:{model}` is a hash of tokens and timestamp. It expires once a
full refill would have elapsed, since an idle bucket is indistinguishable from a full one.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from ..core.telemetry import counter
from .config import RateConfig

_SCRIPT = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local need = tonumber(ARGV[3])
local mode = ARGV[4]
local s = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(s[1])
local ts = tonumber(s[2])
if tokens == nil then tokens = cap; ts = now end
tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
local wait = 0
if mode == 'refund' then
  tokens = math.min(cap, tokens + need)
elseif tokens >= need then
  tokens = tokens - need
else
  wait = (need - tokens) / rate
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], math.ceil(cap / rate) + 1)
return tostring(wait)
"""


class RedisTokenLimiter:
    def __init__(
        self,
        redis: Any,
        config: RateConfig | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._redis = redis
        self.config = config or RateConfig()
        self._sleep = sleep
        self._clock = clock
        self._script = redis.register_script(_SCRIPT)

    async def _run(self, tenant_id: str, model: str, tokens: int, mode: str) -> float:
        tpm = self.config.tpm(tenant_id, model)
        need = min(max(tokens, 0), tpm)
        key = f"aiplane:tb:{tenant_id}:{model}"
        result = await self._script(keys=[key], args=[tpm, tpm / 60.0, need, mode])
        if isinstance(result, bytes):
            result = result.decode()
        return float(result)

    async def reserve(self, tenant_id: str, model: str, tokens: int) -> float:
        return await self._run(tenant_id, model, tokens, "reserve")

    async def acquire(
        self, tenant_id: str, model: str, tokens: int, timeout_s: float | None = None
    ) -> None:
        deadline = None if timeout_s is None else self._clock() + timeout_s
        while True:
            wait = await self.reserve(tenant_id, model, tokens)
            if wait <= 0:
                return
            if deadline is not None and self._clock() + wait > deadline:
                counter("aiplane.limiter.rejections").add(1, {"reason": "timeout"})
                raise TimeoutError(f"rate limit wait of {wait:.1f}s exceeds timeout")
            await self._sleep(wait)

    async def refund(self, tenant_id: str, model: str, tokens: int) -> None:
        await self._run(tenant_id, model, tokens, "refund")
