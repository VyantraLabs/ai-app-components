"""Plain data carried through Temporal: workflow inputs, results and small activity references.

Why: payloads stay small. Trees and summaries live in TreeStore and ActivityCache; workflows
pass ids and cache keys only.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from ..core.models import Artifact
from .recipes import RecipeSpec


class ParsedRef(BaseModel):
    doc_id: str
    title: str = ""
    outline: list[dict[str, Any]] = Field(default_factory=list)
    section_ids: list[str] = Field(default_factory=list)
    sizes: dict[str, int] = Field(default_factory=dict)  # section_id -> characters


class SectionSummaryRef(BaseModel):
    doc_id: str
    section_id: str
    key: str  # ActivityCache key; the entry holds {"parsed": {"long", "short"}, ...}
    long_tokens: int = 0
    short_tokens: int = 0
    cached: bool = False


# ------------------------------------------------------------- workflow inputs

class _Base(BaseModel):
    tenant_id: str
    session_id: str | None = None
    user_id: str = ""  # forwarded to the retriever for ACL filtering; opaque
    correlation_id: str | None = Field(None, pattern=r"^[A-Za-z0-9._:-]{1,128}$")  # from the request header; copied to every JobEvent


class PackIngestInput(_Base):
    doc_ids: list[str]


class RecipeInput(_Base):
    """`artifact_type` and `spec` come from configuration, never from the request body."""

    artifact_type: str
    spec: RecipeSpec
    roles: list[str] = Field(default_factory=list)  # from the verified token; connector policy needs them
    max_parallel: int = 8


class ExtractOrGenerateInput(RecipeInput):
    doc_ids: list[str]


class MapReduceInput(RecipeInput):
    doc_ids: list[str]
    persona_ids: list[str]
    items: list[dict[str, Any]]
    languages: list[str] = Field(default_factory=list)
    retry_window_s: int = 900  # how long to keep accepting retry_item after finishing with gaps


class PerItemInput(RecipeInput):
    items: list[dict[str, Any]]
    doc_ids: list[str] = Field(default_factory=list)  # scope of retrieval evidence


class TranslateInput(_Base):
    artifacts: list[Artifact]
    language: str
    artifact_type: str = "translation"
    max_parallel: int = 4
    audience: list[str] | None = None  # set by a parent job only, never from a request


# ------------------------------------------------------------- workflow results

FinalState = Literal["completed", "completed_with_gaps", "failed", "cancelled"]


class PackIngestResult(BaseModel):
    state: FinalState
    refs: list[ParsedRef] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class ExtractOrGenerateResult(BaseModel):
    state: FinalState
    artifact_id: str | None = None
    source: Literal["extracted", "generated"] | None = None
    failed: list[str] = Field(default_factory=list)


class MapReduceResult(BaseModel):
    state: FinalState
    artifact_ids: list[str] = Field(default_factory=list)
    translated_ids: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class TranslateResult(BaseModel):
    state: FinalState
    artifact_ids: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class PerItemResult(BaseModel):
    state: FinalState
    artifact_id: str | None = None
    missing_items: list[str] = Field(default_factory=list)
