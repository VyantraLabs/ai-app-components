"""Shared data contracts for every aiplane component.

Rules that hold across the whole package:
- Host ids (tenant, user, session, document) are opaque strings. Never parse them.
- Every record that leaves a component carries tenant_id.
- Generated content carries citations back to document, page and block.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Literal

from pydantic import BaseModel, Field


def content_hash(*parts: Any) -> str:
    """Stable hash used for idempotency keys and caches."""
    blob = json.dumps(parts, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- identity

class Identity(BaseModel):
    tenant_id: str
    user_id: str
    session_id: str | None = None
    roles: list[str] = Field(default_factory=list)
    channels: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------- documents

class DocumentBlob(BaseModel):
    tenant_id: str
    doc_id: str
    filename: str
    media_type: str
    data: bytes
    collection_id: str | None = None
    acl_principals: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)


BlockKind = Literal["heading", "paragraph", "list", "table", "slide", "other"]


class Block(BaseModel):
    block_id: str
    kind: BlockKind = "paragraph"
    text: str
    page: int | None = None
    heading_path: list[str] = Field(default_factory=list)


class Section(BaseModel):
    section_id: str
    title: str
    level: int = 1
    page_start: int | None = None
    page_end: int | None = None
    heading_path: list[str] = Field(default_factory=list)
    blocks: list[Block] = Field(default_factory=list)

    @property
    def text(self) -> str:
        return "\n".join(b.text for b in self.blocks)


class DocumentTree(BaseModel):
    tenant_id: str
    doc_id: str
    title: str = ""
    sections: list[Section] = Field(default_factory=list)


class Citation(BaseModel):
    doc_id: str
    page: int | None = None
    block_id: str | None = None
    section_id: str | None = None
    heading_path: list[str] = Field(default_factory=list)
    external_source: str | None = None  # set for connector or web results


class Chunk(BaseModel):
    chunk_id: str
    tenant_id: str
    doc_id: str
    section_id: str
    text: str
    page: int | None = None
    heading_path: list[str] = Field(default_factory=list)
    block_ids: list[str] = Field(default_factory=list)
    collection_id: str | None = None
    acl_principals: list[str] = Field(default_factory=list)
    content_hash: str = ""
    embedding: list[float] | None = None
    embed_model: str | None = None


class SearchScope(BaseModel):
    doc_ids: list[str] | None = None
    collection_ids: list[str] | None = None
    session_id: str | None = None


class SearchRequest(BaseModel):
    tenant_id: str
    user_id: str
    query: str
    scope: SearchScope = Field(default_factory=SearchScope)
    k: int = 8
    # opaque user ids of everyone who will see the result; when set, user_id is not used to filter
    audience: list[str] | None = Field(None, min_length=1)


class Passage(BaseModel):
    chunk_id: str
    text: str
    score: float
    citation: Citation
    parent_text: str | None = None


# ---------------------------------------------------------------- artifacts

Recipe = Literal["extract_or_generate", "map_reduce", "per_item", "translate"]
ModelTier = Literal["small", "large"]


class ArtifactType(BaseModel):
    """A kind of generated output, declared in configuration."""
    name: str
    recipe: Recipe
    output_schema: dict[str, Any] = Field(default_factory=dict)
    prompt_ref: str
    prompt_version: str = "1"
    retrieval_profile: dict[str, Any] = Field(default_factory=dict)
    model_tier: ModelTier = "large"


class Persona(BaseModel):
    persona_id: str
    name: str
    tenant_id: str | None = None  # None means built-in, visible to all tenants
    version: str = "1"
    system_prompt: str
    retrieval_profile: dict[str, Any] = Field(default_factory=dict)
    allowed_tools: list[str] = Field(default_factory=list)
    model_tier: ModelTier = "large"
    status: Literal["draft", "published"] = "draft"


class Artifact(BaseModel):
    artifact_id: str
    tenant_id: str
    session_id: str | None = None
    type: str
    language: str = "en"
    content: dict[str, Any]
    citations: list[Citation] = Field(default_factory=list)
    status: Literal["draft", "final", "partial"] = "draft"
    input_hash: str = ""
    prompt_version: str = ""
    model: str = ""
    persona_id: str | None = None


# ---------------------------------------------------------------- jobs

JobState = Literal["queued", "running", "completed", "completed_with_gaps", "failed", "cancelled"]


class JobRequest(BaseModel):
    type: str  # an ArtifactType name, or "pack_ingest"
    tenant_id: str
    session_id: str | None = None
    inputs: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str
    correlation_id: str | None = None


class ItemStatus(BaseModel):
    item_id: str
    state: Literal["pending", "running", "done", "failed"] = "pending"
    error: str | None = None


class JobStatus(BaseModel):
    job_id: str
    type: str
    tenant_id: str
    state: JobState = "queued"
    percent: int = 0
    items: list[ItemStatus] = Field(default_factory=list)
    result_refs: list[str] = Field(default_factory=list)


class JobEvent(BaseModel):
    tenant_id: str
    job_id: str
    kind: Literal["progress", "completed", "failed"]
    percent: int = 0
    detail: dict[str, Any] = Field(default_factory=dict)
    correlation_id: str | None = None
    seq: int | None = Field(default=None, ge=1)  # per job, strictly increasing; clients keep the highest (docs/REALTIME.md)


# ---------------------------------------------------------------- speech

class Segment(BaseModel):
    segment_id: str
    tenant_id: str
    session_id: str
    start_ms: int
    end_ms: int
    text: str
    language: str = "en"
    voice_group_id: str | None = None
    speaker_id: str | None = None
    confidence: float = 0.0
    is_final: bool = True
    pass_: Literal["live", "corrected"] = Field(default="live", alias="pass")
    source: Literal["primary", "excluded"] = "primary"

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------- models and messages

class ModelSpec(BaseModel):
    name: str
    context_window: int
    max_output_tokens: int = 2048
    tier: ModelTier = "large"
    tokenizer: str | None = None  # tiktoken encoding name; None means estimate


class Message(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str


class Usage(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0

    @property
    def total(self) -> int:
        return self.prompt_tokens + self.completion_tokens


class LLMResponse(BaseModel):
    text: str
    parsed: dict[str, Any] | None = None
    usage: Usage = Field(default_factory=Usage)
    model: str = ""


class Envelope(BaseModel):
    """Message shape delivered to clients on a real-time channel."""
    channel: str
    type: str
    payload: dict[str, Any]
    ts: float
