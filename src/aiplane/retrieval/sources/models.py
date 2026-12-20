"""Data models of the source layer.

A source is a reference to content that lives somewhere else (an upload, a SharePoint or
Drive link, an object-storage prefix, a connector item). Whatever the origin, items follow the
same path afterwards, and the access rules travel with the content. Document ids of sourced
items are deterministic and opaque so that re-ingesting an item replaces its previous version.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from aiplane.connectors.contracts import AccessEntry, FileRef
from aiplane.core.models import content_hash

SourceKind = Literal["upload", "link", "storage", "connector"]
AccessMode = Literal["mirror", "verify_at_query", "assigned"]

DEFAULT_MAX_ITEMS = 500


def doc_id_for(tenant_id: str, source_id: str, item_key: str) -> str:
    return "src_" + content_hash(tenant_id, source_id, item_key)[:32]


class SourceRef(BaseModel):
    kind: SourceKind
    uri: str
    connection_id: str | None = None
    # recursive: bool = True, max_items: int, include_globs: list[str],
    # allow_anyone_links: bool = False, tenant_wide: bool = False
    options: dict[str, Any] = Field(default_factory=dict)
    access_mode: AccessMode = "mirror"
    assigned_principals: list[str] = Field(default_factory=list)
    collection_id: str | None = None
    frozen: bool = False


class SourceItem(BaseModel):
    source_id: str
    item_key: str
    name: str
    media_type: str | None = None
    size: int | None = None
    etag: str | None = None
    web_url: str | None = None
    file: FileRef | None = None


class AccessInfo(BaseModel):
    """Who may read an item. `entries` are raw grants in the source system's terms, to be
    mapped to platform principals by the IdentityMap; `principals` are already platform
    principals (uploads, where the host assigned them)."""
    principals: list[str] = Field(default_factory=list)
    public_in_tenant: bool = False
    unmapped: list[AccessEntry] = Field(default_factory=list)
    entries: list[AccessEntry] = Field(default_factory=list)
    provider: str | None = None  # connector that reported `entries`


class ChangeSet(BaseModel):
    changed: list[SourceItem] = Field(default_factory=list)
    deleted_keys: list[str] = Field(default_factory=list)
    cursor: str | None = None


class RegisteredSource(BaseModel):
    source_id: str
    tenant_id: str
    ref: SourceRef
    registered_by: str
    cursor: str | None = None
    frozen_at: float | None = None
    last_sync_at: float | None = None
    status: Literal["active", "degraded", "frozen", "removing"] = "active"
    # An assigned source may be synced without its user: set by server code from verified roles.
    schedule_assigned: bool = False


class ItemResult(BaseModel):
    item_key: str
    name: str = ""
    # "staged" is only returned by SourceService.stage: the item waits for its parse and commit
    status: Literal["staged", "ingested", "unchanged", "rejected", "failed", "deleted", "access_updated"]
    detail: str = ""  # rejection reason, or the error class name


class SourceIngestReport(BaseModel):
    source_id: str
    items: list[ItemResult] = Field(default_factory=list)
    frozen: bool = False
    cursor_stored: bool = False
    warnings: list[str] = Field(default_factory=list)

    def count(self, status: str) -> int:
        return sum(1 for i in self.items if i.status == status)


class PlannedItem(BaseModel):
    item_key: str
    action: Literal["index", "access", "delete"]


class SyncPlan(BaseModel):
    """Outcome of `SourceService.plan`: only counts, so it is safe to carry in a workflow."""
    status: Literal["planned", "frozen", "removed"]
    count: int = 0  # rows that still need work
    warnings: list[str] = Field(default_factory=list)


class SyncFinish(BaseModel):
    """Outcome of `SourceService.finish`. "superseded": another run took the source over (or it was
    removed), nothing was changed."""
    status: Literal["done", "superseded"]
    counts: dict[str, int] = Field(default_factory=dict)
    cursor_stored: bool = False
    frozen: bool = False
    warnings: list[str] = Field(default_factory=list)
