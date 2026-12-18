"""Plain data carried through Temporal: workflow inputs, results and small activity references.

Why: payloads stay small. Trees and summaries live in TreeStore and ActivityCache; workflows
pass ids and cache keys only.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from ..core.models import Artifact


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


class PackIngestInput(_Base):
    doc_ids: list[str]


class AgendaInput(_Base):
    doc_ids: list[str]
    max_parallel: int = 8


class InsightsInput(_Base):
    doc_ids: list[str]
    persona_ids: list[str]
    agenda_items: list[dict[str, Any]]
    roles: list[str] = Field(default_factory=list)  # from the verified token; connector policy needs them
    languages: list[str] = Field(default_factory=list)
    max_parallel: int = 8
    retry_window_s: int = 900  # how long to keep accepting retry_item after finishing with gaps


class TranslateInput(_Base):
    artifacts: list[Artifact]
    language: str
    max_parallel: int = 4


class MinutesInput(_Base):
    agenda_items: list[dict[str, Any]]  # optional start_ms / end_ms bound each item's transcript
    corrected_wait_s: int = 3600
    max_parallel: int = 8


# ------------------------------------------------------------- workflow results

FinalState = Literal["completed", "completed_with_gaps", "failed", "cancelled"]


class PackIngestResult(BaseModel):
    state: FinalState
    refs: list[ParsedRef] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class AgendaResult(BaseModel):
    state: FinalState
    artifact_id: str | None = None
    source: Literal["extracted", "generated"] | None = None
    failed: list[str] = Field(default_factory=list)


class InsightsResult(BaseModel):
    state: FinalState
    artifact_ids: list[str] = Field(default_factory=list)
    translated_ids: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class TranslateResult(BaseModel):
    state: FinalState
    artifact_ids: list[str] = Field(default_factory=list)
    failed: list[str] = Field(default_factory=list)


class MinutesResult(BaseModel):
    state: FinalState
    artifact_id: str | None = None
    missing_items: list[str] = Field(default_factory=list)
