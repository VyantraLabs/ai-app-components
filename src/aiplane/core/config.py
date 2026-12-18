"""Platform configuration: models, tiers, artifact types, personas and prompts, loaded from YAML.

Why: everything a deployment may want to change (model names, output schemas, prompts)
lives in data, validated once at load time rather than failing mid-job.
"""
from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, Field

from .models import ArtifactType, ModelSpec, Persona


class PlatformConfig(BaseModel):
    models: dict[str, ModelSpec]
    tiers: dict[str, str]
    embed_model: str
    artifact_types: dict[str, ArtifactType] = Field(default_factory=dict)
    personas: list[Persona] = Field(default_factory=list)
    prompts: dict[str, str] = Field(default_factory=dict)

    def model_for(self, tier: str) -> ModelSpec:
        try:
            return self.models[self.tiers[tier]]
        except KeyError as exc:
            raise KeyError(f"no model configured for tier {tier!r}; tiers: {sorted(self.tiers)}") from exc

    def artifact_type(self, name: str) -> ArtifactType:
        try:
            return self.artifact_types[name]
        except KeyError:
            raise KeyError(
                f"unknown artifact type {name!r}; configured: {sorted(self.artifact_types)}"
            ) from None

    def persona(
        self, persona_id: str, tenant_id: str | None = None, *, include_drafts: bool = False
    ) -> Persona:
        """Tenant-specific persona wins over the built-in one with the same id."""
        candidates = [
            p
            for p in self.personas
            if p.persona_id == persona_id
            and (include_drafts or p.status == "published")
            and p.tenant_id in (None, tenant_id)
        ]
        if not candidates:
            raise KeyError(f"no usable persona {persona_id!r} for tenant {tenant_id!r}")
        candidates.sort(key=lambda p: p.tenant_id is None)  # tenant-specific first
        return candidates[0]

    def prompt(self, ref: str) -> str:
        try:
            return self.prompts[ref]
        except KeyError:
            raise KeyError(f"unknown prompt {ref!r}; configured: {sorted(self.prompts)}") from None


def _validate(cfg: PlatformConfig) -> None:
    for tier, model in cfg.tiers.items():
        if model not in cfg.models:
            raise ValueError(f"tier {tier!r} maps to unknown model {model!r}")
    for name, art in cfg.artifact_types.items():
        if art.prompt_ref not in cfg.prompts:
            raise ValueError(f"artifact type {name!r} references missing prompt {art.prompt_ref!r}")


def load_config(path: str | Path) -> PlatformConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    cfg = PlatformConfig.model_validate(raw)
    _validate(cfg)
    return cfg
