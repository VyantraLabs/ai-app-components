"""Rate configuration: tokens-per-minute budgets, most specific key wins."""
from __future__ import annotations

from pydantic import BaseModel, Field


class RateConfig(BaseModel):
    default_tpm: int = 200_000
    per_tenant: dict[str, int] = Field(default_factory=dict)  # keys: "tenant" or "tenant:model"
    per_model: dict[str, int] = Field(default_factory=dict)

    def tpm(self, tenant_id: str, model: str) -> int:
        for table, key in (
            (self.per_tenant, f"{tenant_id}:{model}"),
            (self.per_tenant, tenant_id),
            (self.per_model, model),
        ):
            if key in table:
                return table[key]
        return self.default_tpm
