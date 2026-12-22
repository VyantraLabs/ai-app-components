"""Ports owned by genflow: what the workflows need from ingestion, caching, transcripts, tree storage and packs.

Why: the retrieval engine and the host application plug in behind these small protocols,
so genflow never imports either. Adapters are wired in worker.py.
"""
from __future__ import annotations

from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from ..core.models import (
    Citation,
    DocumentBlob,
    DocumentTree,
    Passage,
    Segment,
)


class StructureItem(BaseModel):
    """One entry of a structure found verbatim in a document: mapped without any model call."""

    title: str
    page: int | None = None
    fields: dict[str, Any] = Field(default_factory=dict)  # copied into the artifact item as they are
    citation: Citation


class WorkItem(BaseModel):
    """One thing a recipe iterates over. The time window bounds transcript evidence."""

    model_config = ConfigDict(coerce_numbers_to_str=True)

    id: str | None = None
    title: str = ""
    description: str = ""
    start_ms: int | None = None
    end_ms: int | None = None


class EvidenceRequest(BaseModel):
    tenant_id: str
    user_id: str = ""  # access filtering happens inside the search query
    audience: list[str] | None = None  # set for shared output: filter for all of them, not user_id
    session_id: str | None = None
    doc_ids: list[str] = Field(default_factory=list)
    query: str = ""
    k: int = 8
    item: WorkItem


@runtime_checkable
class StructureExtractor(Protocol):
    def extract(self, tree: DocumentTree) -> list[StructureItem] | None: ...


@runtime_checkable
class ItemSource(Protocol):
    async def items(
        self, tenant_id: str, session_id: str | None, request_items: list[dict[str, Any]]
    ) -> list[WorkItem]: ...


class RequestItems:
    """The built-in item source `request`: the items are the ones sent with the job."""

    async def items(
        self, tenant_id: str, session_id: str | None, request_items: list[dict[str, Any]]
    ) -> list[WorkItem]:
        return [WorkItem.model_validate(i) for i in request_items]


@runtime_checkable
class EvidenceSource(Protocol):
    async def evidence(self, request: EvidenceRequest) -> list[Passage]: ...


@runtime_checkable
class Ingestor(Protocol):
    async def parse_and_outline(self, blob: DocumentBlob) -> tuple[DocumentTree, list[dict]]: ...

    async def index_tree(self, blob: DocumentBlob, tree: DocumentTree) -> dict: ...


@runtime_checkable
class ActivityCache(Protocol):
    """Content-addressed store of finished activity results. Keys already contain the tenant."""

    async def get(self, key: str) -> dict | None: ...

    async def put(self, key: str, value: dict) -> None: ...


@runtime_checkable
class TranscriptSource(Protocol):
    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]: ...


WAITER_TTL_S = 120  # a queued job not seen for this long loses its place


@runtime_checkable
class JobSlotStore(Protocol):
    """Which of a tenant's jobs hold one of its `cap` slots, and which wait for one."""

    async def acquire(self, tenant_id: str, workflow_id: str, cap: int) -> bool:
        """Join the queue (or stay in it) and take a slot if it is this job's turn. Repeatable."""
        ...

    async def running(self, tenant_id: str, head: str | None = None) -> list[str]:
        """The holders. With `head`, none unless that job is the tenant's oldest waiter."""
        ...

    async def release(self, tenant_id: str, workflow_id: str) -> None: ...


@runtime_checkable
class TreeStore(Protocol):
    """Parsed document trees live here, not in Temporal payloads."""

    async def put(
        self, tenant_id: str, doc_id: str, tree: DocumentTree, parse_key: str = "", parsed_ref: dict | None = None
    ) -> None: ...

    async def get(self, tenant_id: str, doc_id: str) -> DocumentTree | None: ...

    async def parsed_ref(self, tenant_id: str, doc_id: str, parse_key: str) -> dict | None:
        """The outline stored with the tree when it was parsed from bytes hashing to `parse_key`, else None."""
        ...


@runtime_checkable
class SyncStaging(Protocol):
    """Bytes and parsed trees of one source-sync run, kept in rows between its steps. `owner` is the
    run's workflow id; a run that was taken over reads and writes nothing."""

    async def blob(self, tenant_id: str, source_id: str, item_key: str, owner: str) -> DocumentBlob | None:
        """The staged bytes, or None when the item has no bytes waiting for a parse (done already, or superseded)."""
        ...

    async def put_tree(
        self, tenant_id: str, source_id: str, item_key: str, owner: str, tree: DocumentTree | None,
        reject_reason: str,
    ) -> bool: ...
