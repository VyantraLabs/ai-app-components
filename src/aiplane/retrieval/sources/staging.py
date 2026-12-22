"""Staging of one sync run: the plan, and per item the fetched bytes and parsed tree until commit.

Why a store of its own: a sync is split into plan, stage, parse and commit steps that may run in
different processes and be retried. The rows carry the state between them. Every write after the
plan is conditional on the caller still owning the source's run (`owner`, a workflow id), so a
run that was taken over, or whose source is being removed, changes nothing. The in-memory store
serves library use and tests; `PostgresStagingStore` (pgstore.py) serves the services.
"""
from __future__ import annotations

import time
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field

from aiplane.core.models import DocumentBlob

from .intake import sniff_media_type
from .models import PlannedItem, SourceItem

Action = Literal["index", "access", "delete"]
Status = Literal["planned", "staged", "parsed", "indexing", "done", "rejected", "held", "failed"]
# done, rejected and held are the end states that do not block the cursor
SETTLED = ("done", "rejected", "held")
UNFINISHED = ("planned", "staged", "parsed", "indexing")
STALE_AFTER = 7 * 24 * 3600.0


class StagingRow(BaseModel):
    item_key: str
    action: Action
    status: Status = "planned"
    item: SourceItem | None = None
    doc_id: str = ""
    acl: list[str] | None = None
    filename: str = ""
    collection_id: str | None = None
    data: bytes | None = None
    data_key: str = ""  # object key of the staged bytes; "" for rows without one (inline `data`, written before T62)
    tree: dict[str, Any] | None = None
    reject_reason: str = ""
    # done: the ItemResult status; held: "frozen" or "removed"; failed: an error class name
    result: str = ""
    warnings: list[str] = Field(default_factory=list)
    updated_at: float = 0.0


class StagingBlobStore(Protocol):
    """Object storage for staged document bytes (a new port: `ObjectStore` is read-only).
    Keys come from `staging_blobs.staging_key`; the store may refuse any key outside `staging/`."""

    async def put(self, key: str, data: bytes) -> None: ...
    async def get(self, key: str) -> bytes: ...
    async def delete(self, key: str) -> None: ...
    async def delete_prefix(self, prefix: str) -> None: ...


class StagedDoc(BaseModel):
    source_id: str
    item_key: str
    doc_id: str


class StagingSummary(BaseModel):
    counts: dict[str, int]
    failed: int
    cursor: str | None
    warnings: list[str]
    indexing: list[StagedDoc] = Field(default_factory=list)  # rows whose document may be an orphan
    done: bool = False  # the run was already ended by `clear`


class SyncStagingStore(Protocol):
    async def begin(
        self, tenant_id: str, source_id: str, owner: str, cursor: str | None, rows: list[StagingRow], now: float
    ) -> list[StagedDoc] | None:
        """Take the source over, replace its rows and drop the tenant's other rows older than
        STALE_AFTER. Returns the rows dropped while `indexing` (their documents may be orphans),
        or None when the source does not exist or is being removed. Only whole runs are swept: those
        of other sources whose newest row is older than STALE_AFTER (their owner is released too)."""
        ...
    async def page(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedItem]:
        """Unfinished rows after `after`, by key. Empty when `owner` no longer owns the run."""
        ...
    async def get(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> StagingRow | None: ...
    async def put(self, tenant_id: str, source_id: str, owner: str, row: StagingRow) -> bool:
        """Replace the row's state (not its action or item). False when not owner or no such row."""
        ...
    async def set_tree(
        self, tenant_id: str, source_id: str, owner: str, item_key: str, tree: dict[str, Any] | None,
        reject_reason: str, now: float | None = None,
    ) -> bool:
        """The parse step's write: only for a `staged` or `parsed` row. Counts as progress of the run."""
        ...
    async def summary(self, tenant_id: str, source_id: str, owner: str) -> StagingSummary | None: ...
    async def owns(self, tenant_id: str, source_id: str, owner: str) -> bool:
        """Whether `owner` still owns the source's run (also after it ended the run)."""
        ...
    async def clear(self, tenant_id: str, source_id: str, owner: str) -> None:
        """End the run: delete the rows and the planned cursor. The owner stays, marked done, so a
        repeated `finish` can tell; the next `begin` replaces it."""
        ...
    async def doc_ids(self, tenant_id: str, source_id: str) -> list[str]: ...
    async def drop(self, tenant_id: str, source_id: str) -> None:
        """Delete the source's rows whoever owns them (used when the source is removed)."""
        ...


def tally(pairs: list[tuple[str, str, int]]) -> tuple[dict[str, int], int]:
    """(status, result, n) triples to ItemResult counts and the number of failed rows."""
    counts: dict[str, int] = {}
    failed = 0
    for status, result, n in pairs:
        if status == "done":
            key = result
        elif status == "rejected":
            key = "rejected"
        elif status == "held":
            key = "unchanged"
        else:
            key, failed = "failed", failed + n
        counts[key] = counts.get(key, 0) + n
    return counts, failed


def row_blob(tenant_id: str, row: StagingRow) -> DocumentBlob:
    assert row.data is not None, "row holds no bytes"
    return DocumentBlob(
        tenant_id=tenant_id, doc_id=row.doc_id, filename=row.filename,
        media_type=sniff_media_type(row.data, row.filename), data=row.data,
        collection_id=row.collection_id, acl_principals=list(row.acl or []),
    )


class InMemoryStagingStore:
    def __init__(self) -> None:
        # (tenant, source) -> {"owner", "cursor", "rows": {key: StagingRow}}
        self._runs: dict[tuple[str, str], dict[str, Any]] = {}

    def _rows(self, tenant_id: str, source_id: str, owner: str) -> dict[str, StagingRow] | None:
        run = self._runs.get((tenant_id, source_id))
        return run["rows"] if run is not None and run["owner"] == owner else None

    async def begin(
        self, tenant_id: str, source_id: str, owner: str, cursor: str | None, rows: list[StagingRow], now: float
    ) -> list[StagedDoc] | None:
        dropped: list[StagedDoc] = []
        for (t, sid), run in list(self._runs.items()):
            stale = t == tenant_id and sid != source_id and bool(run["rows"]) and all(
                r.updated_at < now - STALE_AFTER for r in run["rows"].values()
            )
            if t == tenant_id and (sid == source_id or stale):
                dropped += [
                    StagedDoc(source_id=sid, item_key=k, doc_id=r.doc_id)
                    for k, r in run["rows"].items() if r.status == "indexing"
                ]
                del self._runs[(t, sid)]
        self._runs[(tenant_id, source_id)] = {
            "owner": owner, "cursor": cursor, "done": False, "rows": {r.item_key: r.model_copy(deep=True) for r in rows},
        }
        return dropped

    async def page(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedItem]:
        rows = self._rows(tenant_id, source_id, owner) or {}
        keys = sorted(k for k, r in rows.items() if r.status in UNFINISHED and (after is None or k > after))
        return [PlannedItem(item_key=k, action=rows[k].action) for k in keys[:limit]]

    async def get(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> StagingRow | None:
        row = (self._rows(tenant_id, source_id, owner) or {}).get(item_key)
        return row.model_copy(deep=True) if row else None

    async def put(self, tenant_id: str, source_id: str, owner: str, row: StagingRow) -> bool:
        rows = self._rows(tenant_id, source_id, owner)
        if rows is None or row.item_key not in rows:
            return False
        rows[row.item_key] = row.model_copy(deep=True)
        return True

    async def set_tree(
        self, tenant_id: str, source_id: str, owner: str, item_key: str, tree: dict[str, Any] | None,
        reject_reason: str, now: float | None = None,
    ) -> bool:
        row = (self._rows(tenant_id, source_id, owner) or {}).get(item_key)
        if row is None or row.status not in ("staged", "parsed"):
            return False
        row.tree, row.reject_reason, row.status = tree, reject_reason, "parsed"
        row.updated_at = time.time() if now is None else now
        return True

    async def owns(self, tenant_id: str, source_id: str, owner: str) -> bool:
        return self._rows(tenant_id, source_id, owner) is not None

    async def summary(self, tenant_id: str, source_id: str, owner: str) -> StagingSummary | None:
        rows = self._rows(tenant_id, source_id, owner)
        if rows is None:
            return None
        counts, failed = tally([(r.status, r.result, 1) for r in rows.values()])
        return StagingSummary(
            counts=counts, failed=failed, cursor=self._runs[(tenant_id, source_id)]["cursor"],
            warnings=[w for k in sorted(rows) for w in rows[k].warnings],
            indexing=[
                StagedDoc(source_id=source_id, item_key=k, doc_id=r.doc_id)
                for k, r in sorted(rows.items()) if r.status == "indexing"
            ],
            done=self._runs[(tenant_id, source_id)]["done"],
        )

    async def clear(self, tenant_id: str, source_id: str, owner: str) -> None:
        if (rows := self._rows(tenant_id, source_id, owner)) is not None:
            rows.clear()
            self._runs[(tenant_id, source_id)].update(cursor=None, done=True)

    async def doc_ids(self, tenant_id: str, source_id: str) -> list[str]:
        run = self._runs.get((tenant_id, source_id))
        return [r.doc_id for r in run["rows"].values() if r.doc_id] if run else []

    async def drop(self, tenant_id: str, source_id: str) -> None:
        self._runs.pop((tenant_id, source_id), None)
