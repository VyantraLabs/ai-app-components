"""Ports owned by genflow: what the workflows need from ingestion, caching, transcripts and tree storage.

Why: the retrieval engine and the host application plug in behind these small protocols,
so genflow never imports either. Adapters are wired in worker.py.
"""
from __future__ import annotations

from typing import Protocol, runtime_checkable

from pydantic import BaseModel, Field

from ..core.models import Citation, DocumentBlob, DocumentTree, Segment


class AgendaCandidateItem(BaseModel):
    title: str
    page: int | None = None
    presenter: str | None = None
    citation: Citation


class AgendaCandidate(BaseModel):
    """An agenda found verbatim in a document: mapped without any model call."""

    items: list[AgendaCandidateItem] = Field(default_factory=list)


@runtime_checkable
class Ingestor(Protocol):
    async def parse_and_outline(self, blob: DocumentBlob) -> tuple[DocumentTree, list[dict]]: ...

    async def index_tree(self, blob: DocumentBlob, tree: DocumentTree) -> dict: ...

    def detect_agenda(self, tree: DocumentTree) -> AgendaCandidate | None: ...


@runtime_checkable
class ActivityCache(Protocol):
    """Content-addressed store of finished activity results. Keys already contain the tenant."""

    async def get(self, key: str) -> dict | None: ...

    async def put(self, key: str, value: dict) -> None: ...


@runtime_checkable
class TranscriptSource(Protocol):
    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]: ...


@runtime_checkable
class TreeStore(Protocol):
    """Parsed document trees live here, not in Temporal payloads."""

    async def put(self, tenant_id: str, doc_id: str, tree: DocumentTree) -> None: ...

    async def get(self, tenant_id: str, doc_id: str) -> DocumentTree | None: ...
