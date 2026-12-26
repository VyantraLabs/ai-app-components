"""In-process token bucket per (tenant, model). Single process only; use Redis for fleets."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable

from ..core.telemetry import counter
from .config import RateConfig


class InMemoryTokenLimiter:
    def __init__(
        self,
        config: RateConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self.config = config or RateConfig()
        self._clock = clock
        self._sleep = sleep
        self._buckets: dict[tuple[str, str], tuple[float, float]] = {}  # (tokens, last_ts)

    def _refilled(self, tenant_id: str, model: str) -> tuple[float, float, float]:
        tpm = self.config.tpm(tenant_id, model)
        now = self._clock()
        tokens, ts = self._buckets.get((tenant_id, model), (float(tpm), now))
        tokens = min(float(tpm), tokens + max(0.0, now - ts) * tpm / 60.0)
        return tokens, now, float(tpm)

    async def reserve(self, tenant_id: str, model: str, tokens: int) -> float:
        tokens_avail, now, capacity = self._refilled(tenant_id, model)
        need = float(min(tokens, capacity))
        key = (tenant_id, model)
        if tokens_avail >= need:
            self._buckets[key] = (tokens_avail - need, now)
            return 0.0
        self._buckets[key] = (tokens_avail, now)
        return (need - tokens_avail) / (capacity / 60.0)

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
        tokens_avail, now, capacity = self._refilled(tenant_id, model)
        self._buckets[(tenant_id, model)] = (min(capacity, tokens_avail + max(tokens, 0)), now)
