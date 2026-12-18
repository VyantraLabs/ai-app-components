"""The TokenLimiter port."""
from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class TokenLimiter(Protocol):
    async def reserve(self, tenant_id: str, model: str, tokens: int) -> float:
        """Seconds to wait; 0 means granted now and already deducted."""
        ...

    async def acquire(
        self, tenant_id: str, model: str, tokens: int, timeout_s: float | None = None
    ) -> None:
        """Wait until granted. Raises TimeoutError if the wait would exceed timeout_s."""
        ...

    async def refund(self, tenant_id: str, model: str, tokens: int) -> None: ...
