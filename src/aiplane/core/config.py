"""Platform configuration: models, tiers, artifact types, personas and prompts, loaded from YAML.

Why: everything a deployment may want to change (model names, output schemas, prompts)
lives in data, validated once at load time rather than failing mid-job.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from .models import ArtifactType, ModelSpec, Persona


class FactAnswer(BaseModel):
    """The fixed reply for one session fact, used when a message matching `match` asks about the session."""

    fact: str
    match: str
    answer: str  # "{value}" is the fact
    missing: str = ""


class LiveInsightConfig(BaseModel):
    job_type: str
    items_key: str  # the list in the job type's output that holds the insights
    title_fact: str  # the fact naming the current topic
    trigger_facts: list[str]  # a change in any of these starts a generation


class AgentsConfig(BaseModel):
    """What an application adds to the generic agents; empty means no rule of its own."""

    context_patterns: list[str] = Field(default_factory=list)  # messages answered from the session context
    regenerate: dict[str, str] = Field(default_factory=dict)  # word pattern -> job type, first match wins
    fact_answers: list[FactAnswer] = Field(default_factory=list)
    live_insight: LiveInsightConfig | None = None


class RealtimeConfig(BaseModel):
    role_suffixes: dict[str, list[str]] = Field(default_factory=dict)  # role -> session channels; empty denies


class PlatformConfig(BaseModel):
    models: dict[str, ModelSpec]
    tiers: dict[str, str]
    embed_model: str
    artifact_types: dict[str, ArtifactType] = Field(default_factory=dict)
    personas: list[Persona] = Field(default_factory=list)
    prompts: dict[str, str] = Field(default_factory=dict)
    recipe_config: dict[str, dict[str, Any]] = Field(default_factory=dict)  # validated by genflow.recipes

    agents: AgentsConfig = Field(default_factory=AgentsConfig)

    realtime: RealtimeConfig = Field(default_factory=RealtimeConfig)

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


    _validate_agents(cfg)


def _validate_agents(cfg: PlatformConfig) -> None:
    agents = cfg.agents
    types = list(agents.regenerate.values())
    if agents.live_insight:
        types.append(agents.live_insight.job_type)
    if unknown := sorted(set(types) - cfg.artifact_types.keys()):
        raise ValueError(f"agents names unknown artifact types: {', '.join(unknown)}")
    if live := agents.live_insight:
        properties = cfg.artifact_types[live.job_type].output_schema.get("properties")
        if properties is not None and live.items_key not in properties:
            raise ValueError("agents.live_insight.items_key is not a property of the job type's output_schema")
        if not live.trigger_facts:
            raise ValueError("agents.live_insight.trigger_facts must not be empty")
    patterns = [*agents.context_patterns, *agents.regenerate, *(f.match for f in agents.fact_answers)]
    try:
        for pattern in patterns:
            re.compile(pattern)
        for fact in agents.fact_answers:
            fact.answer.format(value="")
    except (re.error, KeyError, IndexError, ValueError) as exc:
        raise ValueError(f"agents holds an invalid pattern or answer template ({type(exc).__name__})") from None


class DuplicateName(ValueError):
    """Two configuration files define the same name; neither silently wins."""


def _read(path: str | Path) -> dict[str, Any]:
    return yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}


def _merge(base: dict[str, Any], extra: dict[str, Any]) -> None:
    for key, value in extra.items():
        if base.get(key) is None:
            base[key] = value
            continue
        if key == "personas":
            taken = {(p.get("persona_id"), p.get("tenant_id")) for p in base[key]}
            clash = [p.get("persona_id") for p in value if (p.get("persona_id"), p.get("tenant_id")) in taken]
            base[key] = [*base[key], *value]
        elif isinstance(value, dict):
            clash = sorted(base[key].keys() & value.keys())
            base[key] = {**base[key], **value}
        else:
            clash = [key]
        if clash:
            raise DuplicateName(f"duplicate names in {key!r}: {', '.join(map(str, clash))}")


def load_config(path: str | Path, *fragments: str | Path) -> PlatformConfig:
    """The base configuration with each pack's fragment merged into it."""
    raw = _read(path)
    for fragment in fragments:
        _merge(raw, _read(fragment))
    cfg = PlatformConfig.model_validate(raw)
    _validate(cfg)
    return cfg
