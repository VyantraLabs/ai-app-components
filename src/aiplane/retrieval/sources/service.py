"""SourceService: registers sources and feeds their items through the retrieval pipeline.

Every item follows one path regardless of origin: fetch, sniff the type from the bytes, intake
checks, resolve who may read it, then `RetrievalService.ingest`. Access rules travel with the
content:

- `mirror`: the source's own grants, mapped to platform principals, refreshed on every sync.
- `verify_at_query`: indexed like mirror, and re-checked live when a query returns the passage
  (see verify.py).
- `assigned`: the principals given at registration (the only mode for storage and connector
  items).

An empty mapped list is indexed with the NOBODY sentinel, because an empty ACL in the chunk
store means tenant-wide. Tenant-wide access is only ever produced by an explicit option.
"""
from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable

from aiplane.core.access import NOBODY
from aiplane.core.models import DocumentBlob, Identity

from ..parsing import ParseLimitExceeded
from ..service import RetrievalService
from .adapter import SourceAdapter
from .identity_map import IdentityMap, resolve_access
from .intake import IntakePolicy, sniff_media_type
from .models import (
    DEFAULT_MAX_ITEMS,
    AccessInfo,
    ItemResult,
    RegisteredSource,
    SourceIngestReport,
    SourceItem,
    SourceRef,
    doc_id_for,
)
from .registry import ItemState, SourceStore

log = logging.getLogger(__name__)

_MODES_BY_KIND = {
    "upload": {"mirror", "assigned"},
    "link": {"mirror", "verify_at_query", "assigned"},
    "storage": {"assigned"},
    "connector": {"assigned"},
}


def validate_ref(ref: SourceRef) -> None:
    allowed = _MODES_BY_KIND[ref.kind]
    if ref.access_mode not in allowed:
        raise ValueError(f"access_mode {ref.access_mode!r} is not allowed for kind {ref.kind!r}")
    if ref.access_mode == "assigned":
        if not ref.assigned_principals and not ref.options.get("tenant_wide"):
            raise ValueError("assigned access needs assigned_principals, or options.tenant_wide=True")
    elif ref.assigned_principals:
        raise ValueError("assigned_principals only apply to access_mode='assigned'")


class SourceService:
    def __init__(
        self,
        retrieval: RetrievalService,
        adapters: dict[str, SourceAdapter],
        store: SourceStore,
        identity_map: IdentityMap,
        intake: IntakePolicy,
        clock: Callable[[], float] = time.time,
        id_factory: Callable[[], str] = lambda: "source_" + uuid.uuid4().hex[:24],
    ):
        self._retrieval = retrieval
        self._adapters = adapters
        self._store = store
        self._map = identity_map
        self._intake = intake
        self._clock = clock
        self._new_id = id_factory

    # ------------------------------------------------------------ lookups

    async def get(self, source_id: str, identity: Identity) -> RegisteredSource:
        source = await self._store.get_source(identity.tenant_id, source_id)
        if source is None or source.tenant_id != identity.tenant_id:
            raise KeyError(source_id)
        return source

    async def list(self, identity: Identity) -> list[RegisteredSource]:
        return await self._store.list_sources(identity.tenant_id)

    def _adapter(self, ref: SourceRef) -> SourceAdapter:
        try:
            return self._adapters[ref.kind]
        except KeyError:
            raise ValueError(f"no adapter registered for kind {ref.kind!r}") from None

    # ------------------------------------------------------------ register

    async def register(
        self, ref: SourceRef, identity: Identity, user_token: str | None = None, *,
        schedule_assigned: bool = False,
    ) -> RegisteredSource:
        """`schedule_assigned` lets a scheduled sync serve this assigned source. Pass it only after
        checking the registrar's verified roles; never copy it from a request."""
        validate_ref(ref)
        adapter = self._adapter(ref)
        # With the caller's own identity and token: what the user cannot open is refused here.
        await adapter.resolve(ref, identity, user_token)
        source = RegisteredSource(
            source_id=self._new_id(), tenant_id=identity.tenant_id, ref=ref,
            registered_by=identity.user_id, schedule_assigned=schedule_assigned,
            frozen_at=self._clock() if ref.frozen else None,
            status="frozen" if ref.frozen else "active",
        )
        await self._store.put_source(source)
        return source

    async def freeze(self, source_id: str, identity: Identity) -> RegisteredSource:
        source = await self.get(source_id, identity)
        if source.status == "removing":
            return source
        source.frozen_at = source.frozen_at or self._clock()
        source.status = "frozen"
        if not await self._store.update_source(source):
            raise KeyError(source_id)
        return source

    async def remove(self, source_id: str, identity: Identity) -> None:
        """Forget the source and delete every document it produced."""
        source = await self.get(source_id, identity)
        # First, so no running sync writes anything back; it stays retryable if a delete fails.
        await self._store.mark_removing(source.tenant_id, source.source_id)
        for state in await self._store.list_items(source.tenant_id, source.source_id):
            await self._retrieval.delete_document(source.tenant_id, state.doc_id)
        await self._store.delete_source(source.tenant_id, source.source_id)

    # ------------------------------------------------------------ access

    async def _effective_acl(
        self, source: RegisteredSource, item: SourceItem, identity: Identity, user_token: str | None,
        report: SourceIngestReport | None = None,
    ) -> list[str]:
        ref = source.ref
        if ref.access_mode == "assigned":
            return list(ref.assigned_principals)  # empty only with tenant_wide, checked at register
        info = await self._adapter(ref).access(item, ref, identity, user_token)
        info = await resolve_access(
            self._map, source.tenant_id, info,
            allow_anyone_links=bool(ref.options.get("allow_anyone_links")),
        )
        if report is not None:
            if any(e.principal_type == "anyone" for e in info.unmapped):
                report.warnings.append(f"anyone_link_not_widened:{item.item_key}")
            if info.unmapped and not info.principals and not info.public_in_tenant:
                report.warnings.append(f"no_mapped_principals:{item.item_key}")
        return self._acl_from(info)

    @staticmethod
    def _acl_from(info: AccessInfo) -> list[str]:
        if info.public_in_tenant:
            return []
        return list(info.principals) or [NOBODY]

    # ------------------------------------------------------------ freeze and remove

    async def _stopped(self, source: RegisteredSource) -> str | None:
        """"removed" or "frozen" when the run must stop changing the index. Read from the store:
        `remove` or `freeze` may have run since this sync loaded `source`."""
        # shortcut: not atomic with the write that follows, so a freeze landing during one item's
        # indexing or deletion does not stop that item; closing it needs a lock shared with freeze.
        current = await self._store.get_source(source.tenant_id, source.source_id)
        if current is None or current.status == "removing":
            return "removed"
        return "frozen" if current.frozen_at is not None else None

    @staticmethod
    def _held(key: str, why: str, name: str = "") -> ItemResult:
        return ItemResult(item_key=key, name=name, status="unchanged", detail=why)

    # ------------------------------------------------------------ item pipeline

    async def _index_item(
        self, source: RegisteredSource, item: SourceItem, identity: Identity, user_token: str | None,
        report: SourceIngestReport,
    ) -> ItemResult:
        ref = source.ref
        prior = await self._store.get_item(source.tenant_id, source.source_id, item.item_key)
        try:
            if why := await self._stopped(source):
                return self._held(item.item_key, why, item.name)
            blob = await self._adapter(ref).fetch(item, ref, identity, user_token)
            doc_id = doc_id_for(source.tenant_id, source.source_id, item.item_key)
            blob = blob.model_copy(update={
                "tenant_id": source.tenant_id, "doc_id": doc_id,
                "media_type": sniff_media_type(blob.data, blob.filename),
                "collection_id": ref.collection_id,
            })
            decision = await self._intake.check(blob)
            if not decision.ok:
                return await self._reject(source, item, prior, doc_id, decision.reason)
            acl = await self._effective_acl(source, item, identity, user_token, report)
            if why := await self._stopped(source):
                return self._held(item.item_key, why, item.name)
            try:
                await self._retrieval.ingest(self._with_acl(blob, acl))
                written = await self._store.put_item(source.tenant_id, source.source_id, ItemState(
                    item_key=item.item_key, doc_id=doc_id, etag=item.etag, principals=acl, item=item,
                ))
                if not written:  # removed while indexing: take the document out again
                    await self._retrieval.delete_document(source.tenant_id, doc_id)
                    return self._held(item.item_key, "removed", item.name)
            except ParseLimitExceeded as e:
                return await self._reject(source, item, prior, doc_id, e.reason)
            except BaseException:  # cancellation too: the document may be (partly) indexed
                if await self._stopped(source) == "removed":
                    await self._retrieval.delete_document(source.tenant_id, doc_id)
                raise
            return ItemResult(item_key=item.item_key, name=item.name, status="ingested")
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            log.warning("source %s item %s failed: %s", source.source_id, item.item_key, type(e).__name__)
            return ItemResult(item_key=item.item_key, name=item.name, status="failed", detail=type(e).__name__)

    async def _reject(
        self, source: RegisteredSource, item: SourceItem, prior: ItemState | None, doc_id: str, reason: str
    ) -> ItemResult:
        if why := await self._stopped(source):
            return self._held(item.item_key, why, item.name)
        if prior is not None:  # do not keep serving content that no longer passes
            await self._retrieval.delete_document(source.tenant_id, doc_id)
            await self._store.delete_item(source.tenant_id, source.source_id, item.item_key)
        return ItemResult(item_key=item.item_key, name=item.name, status="rejected", detail=reason)

    @staticmethod
    def _with_acl(blob: DocumentBlob, acl: list[str]) -> DocumentBlob:
        return blob.model_copy(update={"acl_principals": acl})

    async def _delete_item(self, source: RegisteredSource, key: str) -> ItemResult:
        try:
            if why := await self._stopped(source):
                return self._held(key, why)
            state = await self._store.get_item(source.tenant_id, source.source_id, key)
            if state is not None:
                await self._retrieval.delete_document(source.tenant_id, state.doc_id)
                await self._store.delete_item(source.tenant_id, source.source_id, key)
            return ItemResult(item_key=key, name=state.item.name if state else "", status="deleted")
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            return ItemResult(item_key=key, status="failed", detail=type(e).__name__)

    async def _refresh_access(
        self, source: RegisteredSource, state: ItemState, identity: Identity, user_token: str | None,
        report: SourceIngestReport,
    ) -> ItemResult | None:
        """Re-read who may open an item whose content did not change. When the list changed,
        the document is re-indexed so the new ACL is stored (embeddings are reused by content
        hash). A failed access read keeps the previous ACL and is reported: it never widens."""
        try:
            acl = await self._effective_acl(source, state.item, identity, user_token, report)
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            return ItemResult(item_key=state.item_key, name=state.item.name, status="failed", detail=type(e).__name__)
        if sorted(acl) == sorted(state.principals):
            return None
        # Follow-up optimisation: a store-level `set_acl` would avoid fetching the bytes again.
        result = await self._index_item(source, state.item, identity, user_token, report)
        if result.status == "ingested":
            return ItemResult(item_key=state.item_key, name=state.item.name, status="access_updated")
        return result

    def _fill(self, source_id: str, items: list[SourceItem]) -> list[SourceItem]:
        return [i.model_copy(update={"source_id": source_id}) for i in items]

    async def _baseline_cursor(
        self, source: RegisteredSource, identity: Identity, user_token: str | None
    ) -> str | None:
        try:
            cs = await self._adapter(source.ref).changes(source.ref, None, identity, user_token)
            return cs.cursor
        except NotImplementedError:
            return None
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            log.info("no baseline cursor for %s: %s", source.source_id, type(e).__name__)
            return None

    async def _finish(self, source: RegisteredSource, report: SourceIngestReport, cursor: str | None) -> None:
        if why := await self._stopped(source):
            report.frozen = why == "frozen"
            return
        failed = report.count("failed") > 0
        advance = not failed and cursor is not None
        if advance:
            source.cursor = cursor
        source.last_sync_at = self._clock()
        source.status = "degraded" if failed else "active"
        if await self._store.update_source(source):
            report.cursor_stored = advance

    def _frozen_report(self, source: RegisteredSource) -> SourceIngestReport:
        return SourceIngestReport(source_id=source.source_id, frozen=True)

    # ------------------------------------------------------------ ingest and sync

    async def ingest(
        self, source_id: str, identity: Identity, user_token: str | None = None
    ) -> SourceIngestReport:
        """Index everything the source currently denotes. Unchanged items (same etag) are not
        fetched again. One failing item never stops the others."""
        source = await self.get(source_id, identity)
        if source.status == "removing":
            return SourceIngestReport(source_id=source_id)
        if source.frozen_at is not None:
            return self._frozen_report(source)
        report = SourceIngestReport(source_id=source_id)
        baseline = await self._baseline_cursor(source, identity, user_token)
        items = self._fill(source_id, await self._adapter(source.ref).resolve(source.ref, identity, user_token))
        for item in items:
            report.items.append(await self._ingest_or_skip(source, item, identity, user_token, report))
        await self._finish(source, report, baseline)
        return report

    async def _ingest_or_skip(
        self, source: RegisteredSource, item: SourceItem, identity: Identity, user_token: str | None,
        report: SourceIngestReport,
    ) -> ItemResult:
        state = await self._store.get_item(source.tenant_id, source.source_id, item.item_key)
        if state is not None and item.etag is not None and state.etag == item.etag:
            return ItemResult(item_key=item.item_key, name=item.name, status="unchanged")
        return await self._index_item(source, item, identity, user_token, report)

    async def sync(
        self, source_id: str, identity: Identity, user_token: str | None = None, *, full: bool = False
    ) -> SourceIngestReport:
        """Bring the index up to date. Uses the adapter's change feed when a cursor is stored,
        otherwise re-resolves and compares etags. `full=True` forces the re-resolve (needed to
        discover NEW files for feeds that only report known items, such as Google's).
        Access is refreshed for every known item in mirror modes even when content is unchanged.
        The cursor advances only when no item failed."""
        source = await self.get(source_id, identity)
        if source.status == "removing":
            return SourceIngestReport(source_id=source_id)
        if source.frozen_at is not None:
            return self._frozen_report(source)
        report = SourceIngestReport(source_id=source_id)
        adapter = self._adapter(source.ref)
        known = await self._store.list_items(source.tenant_id, source.source_id)
        touched: set[str] = set()
        new_cursor: str | None = None

        change_set = None
        if source.cursor is not None and not full:
            ref = source.ref.model_copy(update={
                "options": {**source.ref.options, "known_item_keys": [s.item_key for s in known]}
            })
            try:
                change_set = await adapter.changes(ref, source.cursor, identity, user_token)
            except NotImplementedError:
                change_set = None

        if change_set is not None:
            new_cursor = change_set.cursor
            for item in self._fill(source_id, change_set.changed):
                result = await self._ingest_or_skip(source, item, identity, user_token, report)
                if result.status != "unchanged":  # unchanged content still needs its access re-read
                    touched.add(item.item_key)
                report.items.append(result)
            for key in change_set.deleted_keys:
                touched.add(key)
                report.items.append(await self._delete_item(source, key))
        else:
            new_cursor = await self._baseline_cursor(source, identity, user_token)
            items = self._fill(source_id, await adapter.resolve(source.ref, identity, user_token))
            seen = {i.item_key for i in items}
            for item in items:
                result = await self._ingest_or_skip(source, item, identity, user_token, report)
                if result.status != "unchanged":  # unchanged content still needs its access re-read
                    touched.add(item.item_key)
                report.items.append(result)
            limit = int(source.ref.options.get("max_items", DEFAULT_MAX_ITEMS))
            if len(items) >= limit:
                report.warnings.append("enumeration_truncated:deletions_skipped")
            else:
                for state in known:
                    if state.item_key not in seen:
                        touched.add(state.item_key)
                        report.items.append(await self._delete_item(source, state.item_key))

        if source.ref.access_mode != "assigned":
            for state in known:
                if state.item_key in touched:
                    continue
                r = await self._refresh_access(source, state, identity, user_token, report)
                if r is not None:
                    report.items.append(r)
        await self._finish(source, report, new_cursor if new_cursor is not None else source.cursor)
        return report
