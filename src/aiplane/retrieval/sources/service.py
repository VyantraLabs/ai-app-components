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

from aiplane.core import telemetry
from aiplane.core.access import NOBODY
from aiplane.core.models import DocumentTree, Identity

from ..parsing import ParseLimitExceeded
from ..service import RetrievalService
from .adapter import SourceAdapter
from .identity_map import IdentityMap, resolve_access
from .intake import IntakePolicy, sniff_media_type
from .models import (
    DEFAULT_MAX_ITEMS,
    AccessInfo,
    ItemResult,
    PlannedItem,
    RegisteredSource,
    SourceIngestReport,
    SourceItem,
    SourceRef,
    SyncFinish,
    SyncPlan,
    doc_id_for,
)
from .registry import ItemState, SourceStore
from .staging import (
    STALE_AFTER,
    InMemoryStagingStore,
    StagedDoc,
    StagingRow,
    SyncStagingStore,
    row_blob,
)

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


def _activity_event_id(action: str) -> str | None:
    """Stable across retries of one activity (workflow id + activity id, not the run id); None outside one."""
    try:
        from temporalio import activity

        info = activity.info()
    except (ImportError, RuntimeError):
        return None
    return telemetry.deterministic_event_id(info.workflow_id, info.activity_id, action)


def _audit(action: str, tenant_id: str, user_id: str | None, source_id: str, kind: str, *, deterministic: bool = False) -> None:
    telemetry.audit(
        action, tenant_id=tenant_id, user_id=user_id, target={"source_id": source_id}, attributes={"kind": kind},
        event_id=_activity_event_id(action) if deterministic else None,
    )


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
        staging: SyncStagingStore | None = None,
    ):
        self._retrieval = retrieval
        self._adapters = adapters
        self._store = store
        self._map = identity_map
        self._intake = intake
        self._clock = clock
        self._new_id = id_factory
        self._staging = staging or InMemoryStagingStore()

    # ------------------------------------------------------------ lookups

    async def get(self, source_id: str, identity: Identity) -> RegisteredSource:
        source = await self._store.get_source(identity.tenant_id, source_id)
        if source is None or source.tenant_id != identity.tenant_id:
            raise KeyError(source_id)
        return source

    async def _live(self, source_id: str, identity: Identity) -> RegisteredSource | None:
        """None when the source was removed under a running step."""
        try:
            return await self.get(source_id, identity)
        except KeyError:
            return None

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
        _audit("source.registered", source.tenant_id, identity.user_id, source.source_id, ref.kind)
        return source

    async def freeze(self, source_id: str, identity: Identity) -> RegisteredSource:
        source = await self.get(source_id, identity)
        if source.status == "removing":
            return source
        source.frozen_at = source.frozen_at or self._clock()
        source.status = "frozen"
        if not await self._store.update_source(source):
            raise KeyError(source_id)
        _audit("source.frozen", source.tenant_id, identity.user_id, source_id, source.ref.kind)
        return source

    async def remove(self, source_id: str, identity: Identity) -> None:
        """Forget the source and delete every document it produced."""
        source = await self.get(source_id, identity)
        # First, so no running sync writes anything back; it stays retryable if a delete fails.
        await self._store.mark_removing(source.tenant_id, source.source_id)
        await self._purge(source)
        _audit("source.removed", source.tenant_id, identity.user_id, source_id, source.ref.kind)

    async def _purge(self, source: RegisteredSource) -> None:
        """Finish a removal: every document the source may have produced (committed, pending or named by a
        run's rows), hidden first so that a delete failing partway leaves none of them searchable."""
        tenant, sid = source.tenant_id, source.source_id
        items = await self._store.list_items(tenant, sid) + [s for _, s in await self._store.list_pending(tenant, sid)]
        docs = list(dict.fromkeys([i.doc_id for i in items] + await self._staging.doc_ids(tenant, sid)))
        for doc_id in docs:
            await self._retrieval.set_document_acl(tenant, doc_id, [NOBODY])
        for doc_id in docs:
            await self._retrieval.delete_document(tenant, doc_id)
        await self._staging.drop(tenant, sid)
        await self._store.delete_source(tenant, sid)

    async def sweep(self, identity: Identity) -> None:
        """Take out what a crash or a failed delete left behind, for the tenant: finish removals, and delete
        the documents of pending items older than STALE_AFTER (the lease of a run). Safe to repeat and to
        run during a sync: a pending row is first restamped, so the run that wrote it can no longer commit
        it; the row is then deleted only if that stamp is still on it, and the document only if the row
        went. A run that restamped it in between keeps both."""
        tenant, now = identity.tenant_id, self._clock()
        for source in await self._store.list_sources(tenant):
            if source.status == "removing":
                await self._purge(source)
        for source_id, state in await self._store.list_pending(tenant):
            assert state.pending_at is not None
            if state.pending_at > now - STALE_AFTER:
                continue
            if not await self._store.claim_pending(tenant, source_id, state.item_key, state.pending_at, now):
                continue
            # shortcut: a run that stalled past the lease and retries its commit after this delete can still
            # index a document that nothing names (its own cleanup covers only a commit that fails); close it
            # with a per-item lock shared with `commit`, or a lease far longer than any activity.
            if await self._store.delete_item(tenant, source_id, state.item_key, pending_at=now):
                try:
                    await self._retrieval.delete_document(tenant, state.doc_id)
                except Exception:
                    # The row was the only record of the document: put it back for the next sweep, unless a run
                    # wrote a row of its own meanwhile (that row names the document now).
                    await self._store.put_item_if_absent(tenant, source_id, state.model_copy(update={"pending_at": now}))
                    raise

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

    async def _reject(
        self, source: RegisteredSource, owner: str, row: StagingRow, prior: ItemState | None, reason: str
    ) -> ItemResult:
        item = row.item
        assert item is not None
        if why := await self._stopped(source):
            return await self._settle(source, owner, row, self._held(item.item_key, why, item.name))
        # Settle first: a write that fails means another run owns the source and its version stays.
        # A crash between this write and the hide below leaves the old version served until a sync plans the item
        # again (nothing re-plans a committed item whose etag is unchanged). shortcut: closing it needs a "rejecting"
        # row state written before the settle.
        if not await self._write(
            source, owner, row, status="rejected", result="rejected", data=None, data_key="", tree=None, reject_reason=reason
        ):
            return self._held(item.item_key, "superseded", item.name)
        if prior is not None and await self._staging.owns(source.tenant_id, source.source_id, owner):
            # do not keep serving content that no longer passes
            # shortcut: a takeover between this check and the hide or delete still hides and deletes (the new owner
            # indexes the item again); PostgreSQL has no transaction spanning the index and the store. Close it with
            # a "rejecting" row state.
            # Hidden first, then pending, then deleted: whatever fails, the document is not served and a row names it.
            await self._retrieval.set_document_acl(source.tenant_id, row.doc_id, [NOBODY])
            retired = prior.model_copy(update={"etag": None, "principals": [], "pending_at": self._clock()})
            if await self._store.put_item(source.tenant_id, source.source_id, retired, owner):
                await self._retrieval.delete_document(source.tenant_id, row.doc_id)
                await self._store.delete_item(source.tenant_id, source.source_id, item.item_key)
        return ItemResult(item_key=item.item_key, name=item.name, status="rejected", detail=reason)

    async def _discard(self, source: RegisteredSource, row: StagingRow, why: str) -> None:
        """Take out a document this run indexed but did not record."""
        if why == "removed":  # remove() keeps the item rows until its last step, so they prove nothing
            await self._retrieval.delete_document(source.tenant_id, row.doc_id)
        elif why == "frozen":
            await self._drop_orphans(source.tenant_id, [StagedDoc(source_id=source.source_id, item_key=row.item_key, doc_id=row.doc_id)])
        elif not await self._tracked(source.tenant_id, source.source_id, row.item_key):
            # Nobody's row names it (a sweep took ours): it is this run's alone. When another run's row (pending
            # or committed) exists, that run overwrites the same doc_id and a delete here would take its chunks.
            # shortcut: a run can write its row between the check and the delete, and then loses its document
            # (its commit_item succeeds with nothing indexed; the next sync repairs it only if the etag differs).
            # Close it with a per-item lock shared with `commit`.
            await self._retrieval.delete_document(source.tenant_id, row.doc_id)

    async def _tracked(self, tenant_id: str, source_id: str, item_key: str) -> bool:
        if await self._store.get_item(tenant_id, source_id, item_key) is not None:
            return True
        return any(s.item_key == item_key for _, s in await self._store.list_pending(tenant_id, source_id))

    async def _drop_orphans(self, tenant_id: str, docs: list[StagedDoc]) -> None:
        """Delete documents that were indexed but never recorded: nothing else refers to them."""
        for doc in docs:
            if await self._store.get_item(tenant_id, doc.source_id, doc.item_key) is None:
                await self._retrieval.delete_document(tenant_id, doc.doc_id)
                await self._store.delete_item(tenant_id, doc.source_id, doc.item_key)  # its pending row, if any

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


    # ------------------------------------------------------------ run steps
    # plan, next_items, stage, commit and finish take the run's `owner` (a workflow id). After
    # another run took the source over, or after remove, they change nothing.

    async def plan(
        self, source_id: str, identity: Identity, owner: str, user_token: str | None = None, *, full: bool = False
    ) -> SyncPlan:
        """Decide what a sync must do and record it as staging rows. `full=True` re-resolves."""
        return (await self._plan(source_id, identity, owner, user_token, full=full, reconcile=True))[0]

    async def _plan(
        self, source_id: str, identity: Identity, owner: str, user_token: str | None, *, full: bool, reconcile: bool,
    ) -> tuple[SyncPlan, list[ItemResult]]:
        """`reconcile=False` is `ingest`: resolve only, no deletions, no access refresh."""
        source = await self.get(source_id, identity)
        if source.status == "removing":
            return SyncPlan(status="removed"), []
        if source.frozen_at is not None:
            return SyncPlan(status="frozen"), []
        rows, warnings, cursor = await self._rows(source, identity, user_token, full, reconcile)
        now = self._clock()  # stamped on the rows: a run is swept as stale by its newest row
        dropped = await self._staging.begin(
            source.tenant_id, source_id, owner, cursor, [r.model_copy(update={"updated_at": now}) for r in rows.values()], now
        )
        if dropped is None:
            return SyncPlan(status="removed"), []
        await self._drop_orphans(source.tenant_id, dropped)  # indexed but never committed
        unchanged = [
            ItemResult(item_key=r.item_key, name=r.item.name if r.item else "", status="unchanged")
            for r in rows.values() if r.status == "done"
        ]
        todo = len(rows) - len(unchanged)
        return SyncPlan(status="planned", count=todo, warnings=warnings), unchanged

    async def _rows(
        self, source: RegisteredSource, identity: Identity, user_token: str | None, full: bool, reconcile: bool
    ) -> tuple[dict[str, StagingRow], list[str], str | None]:
        ref, sid = source.ref, source.source_id
        adapter = self._adapter(ref)
        known = {s.item_key: s for s in await self._store.list_items(source.tenant_id, sid)}
        pending = {s.item_key: s for _, s in await self._store.list_pending(source.tenant_id, sid)}
        refresh = reconcile and ref.access_mode != "assigned"
        rows: dict[str, StagingRow] = {}
        touched: set[str] = set()
        warnings: list[str] = []

        def consider(item: SourceItem) -> None:
            state = known.get(item.item_key)
            doc_id = doc_id_for(source.tenant_id, sid, item.item_key)
            if state is not None and item.etag is not None and state.etag == item.etag:
                if not refresh:  # otherwise the access pass below re-reads who may open it
                    rows[item.item_key] = StagingRow(
                        item_key=item.item_key, action="index", item=item, doc_id=doc_id, status="done",
                        result="unchanged",
                    )
                return
            touched.add(item.item_key)
            rows[item.item_key] = StagingRow(item_key=item.item_key, action="index", item=item, doc_id=doc_id)

        def delete(key: str) -> None:
            touched.add(key)
            state = known.get(key) or pending.get(key)
            rows[key] = StagingRow(
                item_key=key, action="delete", item=state.item if state else None, doc_id=state.doc_id if state else "",
            )

        change_set = None
        if reconcile and source.cursor is not None and not full:
            probe = ref.model_copy(update={"options": {**ref.options, "known_item_keys": list(known)}})
            try:
                change_set = await adapter.changes(probe, source.cursor, identity, user_token)
            except NotImplementedError:
                change_set = None
        if change_set is not None:
            cursor = change_set.cursor
            for item in self._fill(sid, change_set.changed):
                consider(item)
            for key in change_set.deleted_keys:
                delete(key)
        else:
            cursor = await self._baseline_cursor(source, identity, user_token)
            items = self._fill(sid, await adapter.resolve(ref, identity, user_token))
            for item in items:
                consider(item)
            if reconcile:
                if len(items) >= int(ref.options.get("max_items", DEFAULT_MAX_ITEMS)):
                    warnings.append("enumeration_truncated:deletions_skipped")
                else:
                    seen = {i.item_key for i in items}
                    for key in {*known, *pending}:
                        if key not in seen:
                            delete(key)
        if refresh:
            for key, state in known.items():
                if key not in touched:
                    rows[key] = StagingRow(item_key=key, action="access", item=state.item, doc_id=state.doc_id)
        # An item a run abandoned half way (a pending row, or a committed one that never got its etag) is not in the
        # change feed and its etag cannot match: index it again whatever the feed says.
        for key, state in [*pending.items(), *((k, s) for k, s in known.items() if s.etag is None)]:
            if rows.get(key) is None or rows[key].action == "access":
                rows[key] = StagingRow(item_key=key, action="index", item=state.item, doc_id=state.doc_id)
        if reconcile and cursor is None:
            cursor = source.cursor
        return rows, warnings, cursor

    async def next_items(
        self, source_id: str, identity: Identity, owner: str, after: str | None = None, limit: int = 200
    ) -> list[PlannedItem]:
        """The next unfinished items after key `after`, in key order."""
        return await self._staging.page(identity.tenant_id, source_id, owner, after, limit)

    @staticmethod
    def _row_result(row: StagingRow) -> ItemResult:
        key, name = row.item_key, row.item.name if row.item else ""
        if row.status == "done":
            return ItemResult(item_key=key, name=name, status=row.result)  # type: ignore[arg-type]
        if row.status == "rejected":
            return ItemResult(item_key=key, name=name, status="rejected", detail=row.reject_reason)
        if row.status == "held":
            return SourceService._held(key, row.result, name)
        if row.status == "failed":
            return ItemResult(item_key=key, name=name, status="failed", detail=row.result)
        return ItemResult(item_key=key, name=name, status="staged")

    async def _write(self, source: RegisteredSource, owner: str, row: StagingRow, **changes: object) -> bool:
        changes.setdefault("updated_at", self._clock())
        return await self._staging.put(source.tenant_id, source.source_id, owner, row.model_copy(update=changes))

    async def _settle(
        self, source: RegisteredSource, owner: str, row: StagingRow, result: ItemResult, **changes: object
    ) -> ItemResult:
        """Record how an item ended (the result is also what a retry gets back) and drop its bytes."""
        status = {"rejected": "rejected", "unchanged": "held" if result.detail else "done"}.get(result.status, "done")
        shown = result.detail if status == "held" else result.status
        await self._write(source, owner, row, status=status, result=shown, data=None, data_key="", tree=None, **changes)
        return result

    async def stage(
        self, source_id: str, identity: Identity, owner: str, item_key: str, user_token: str | None = None
    ) -> ItemResult:
        """Fetch an item, check it, read its access list and keep bytes and list for the parse
        step. Status "staged" means parse and commit come next; any other status is final."""
        source = await self._live(source_id, identity)
        row = source and await self._staging.get(source.tenant_id, source_id, owner, item_key)
        if source is None or row is None:
            return self._held(item_key, "superseded")
        if row.status != "planned":  # a retry after the first attempt landed
            return self._row_result(row)
        if row.action == "delete" or row.item is None:
            raise ValueError("only index and access rows are staged")
        item, ref = row.item, source.ref
        if why := await self._stopped(source):
            return await self._settle(source, owner, row, self._held(item_key, why, item.name))
        prior = await self._store.get_item(source.tenant_id, source_id, item_key)
        report = SourceIngestReport(source_id=source_id)
        acl: list[str] | None = None
        if row.action == "access" and prior is not None:
            acl = await self._effective_acl(source, item, identity, user_token, report)
            if sorted(acl) == sorted(prior.principals):
                return await self._settle(
                    source, owner, row, ItemResult(item_key=item_key, name=item.name, status="unchanged"),
                    warnings=report.warnings,
                )
        blob = await self._adapter(ref).fetch(item, ref, identity, user_token)
        blob = blob.model_copy(update={
            "tenant_id": source.tenant_id, "doc_id": row.doc_id,
            "media_type": sniff_media_type(blob.data, blob.filename), "collection_id": ref.collection_id,
        })
        decision = await self._intake.check(blob)
        if not decision.ok:
            return await self._reject(source, owner, row, prior, decision.reason)
        if acl is None:
            acl = await self._effective_acl(source, item, identity, user_token, report)
        if why := await self._stopped(source):
            return await self._settle(source, owner, row, self._held(item_key, why, item.name))
        staged = await self._write(
            source, owner, row, status="staged", acl=acl, filename=blob.filename, collection_id=blob.collection_id,
            data=blob.data, warnings=report.warnings,
        )
        return ItemResult(item_key=item_key, name=item.name, status="staged") if staged else self._held(item_key, "superseded")

    async def commit(self, source_id: str, identity: Identity, owner: str, item_key: str) -> ItemResult:
        """Index the parsed tree and record the item, or delete it for a delete row. Safe to repeat."""
        source = await self._live(source_id, identity)
        row = source and await self._staging.get(source.tenant_id, source_id, owner, item_key)
        if source is None or row is None:
            return self._held(item_key, "superseded")
        if row.status in ("done", "rejected", "held", "failed"):
            return self._row_result(row)
        if row.action == "delete":
            return await self._commit_delete(source, owner, row)
        item = row.item
        if item is None or (row.tree is None and not row.reject_reason):
            raise ValueError("commit needs a parsed item")
        if row.reject_reason:  # the parse step refused it (parse limits)
            prior = await self._store.get_item(source.tenant_id, source_id, item_key)
            return await self._reject(source, owner, row, prior, row.reject_reason)
        if why := await self._stopped(source):
            if row.status == "indexing":  # a retry after a crash between index_tree and put_item
                await self._discard(source, row, why)
            return await self._settle(source, owner, row, self._held(item_key, why, item.name))
        if row.acl is None:  # fail closed: a missing list must never become tenant-wide
            raise ValueError("commit needs the access list")
        acl = row.acl
        if not await self._write(source, owner, row, status="indexing"):
            return self._held(item_key, "superseded", item.name)
        # The document is written unreadable (NOBODY) after a pending row names it, and gets its ACL only
        # once the item is committed: whatever dies in between leaves nothing searchable.
        pending_at = self._clock()
        pending = ItemState(item_key=item_key, doc_id=row.doc_id, item=item, pending_at=pending_at)
        try:
            if not (
                await self._staging.owns(source.tenant_id, source_id, owner)
                and await self._store.put_item(source.tenant_id, source_id, pending, owner)
            ):
                return await self._settle(
                    source, owner, row, self._held(item_key, await self._stopped(source) or "superseded", item.name)
                )
            # An existing item's old document is replaced below: unreadable from now, not only once rewritten.
            await self._retrieval.set_document_acl(source.tenant_id, row.doc_id, [NOBODY])
            await self._retrieval.index_tree(
                DocumentTree.model_validate(row.tree), collection_id=row.collection_id, acl_principals=[NOBODY]
            )
            state = ItemState(item_key=item_key, doc_id=row.doc_id, etag=item.etag, principals=acl, item=item)
            # Committed without its etag first, readable second, etag last: a crash between any two leaves
            # the document unreadable or backed by an item, and `_rows` plans every item without an etag
            # again, so the next sync, delta or full, repairs it.
            written = await self._staging.owns(source.tenant_id, source_id, owner) and await self._store.commit_item(
                source.tenant_id, source_id, state.model_copy(update={"etag": None}), owner, pending_at
            )
            if written:
                await self._retrieval.set_document_acl(source.tenant_id, row.doc_id, acl)
                written = await self._store.put_item(source.tenant_id, source_id, state, owner)
            if not written:  # removed, or taken over, while indexing: take the document out again
                why = await self._stopped(source) or "superseded"
                await self._discard(source, row, why)
                return await self._settle(source, owner, row, self._held(item_key, why, item.name))
        except BaseException:  # cancellation too: the document may be (partly) indexed
            if await self._stopped(source) == "removed":
                await self._retrieval.delete_document(source.tenant_id, row.doc_id)
            raise
        status = "access_updated" if row.action == "access" else "ingested"
        return await self._settle(source, owner, row, ItemResult(item_key=item_key, name=item.name, status=status))

    async def _commit_delete(self, source: RegisteredSource, owner: str, row: StagingRow) -> ItemResult:
        key = row.item_key
        if why := await self._stopped(source):
            return await self._settle(source, owner, row, self._held(key, why))
        state = await self._store.get_item(source.tenant_id, source.source_id, key) or next(
            (s for _, s in await self._store.list_pending(source.tenant_id, source.source_id) if s.item_key == key), None
        )  # a pending row names a document too
        if state is not None:
            await self._retrieval.delete_document(source.tenant_id, state.doc_id)
            await self._store.delete_item(source.tenant_id, source.source_id, key)
        return await self._settle(
            source, owner, row, ItemResult(item_key=key, name=state.item.name if state else "", status="deleted")
        )

    async def finish(self, source_id: str, identity: Identity, owner: str) -> SyncFinish:
        """End the run: count the rows, store the cursor if nothing failed, delete the rows."""
        tenant = identity.tenant_id
        summary = await self._staging.summary(tenant, source_id, owner)
        if summary is None:
            return SyncFinish(status="superseded")
        if summary.done:  # a repeat of a finish that landed: the cursor and the index are already settled
            return SyncFinish(status="done")
        source = await self._live(source_id, identity)
        if source is None:
            return SyncFinish(status="superseded")
        out = SyncFinish(status="done", counts=summary.counts, warnings=summary.warnings)
        if why := await self._stopped(source):
            out.frozen = why == "frozen"
            if failed := out.counts.pop("failed", 0):  # unstarted rows of a stopped run are not failures
                out.counts["unchanged"] = out.counts.get("unchanged", 0) + failed
        else:
            advance = summary.failed == 0 and summary.cursor is not None
            if advance:
                source.cursor = summary.cursor
            source.last_sync_at = self._clock()
            source.status = "degraded" if summary.failed else "active"
            if not (
                await self._staging.owns(tenant, source_id, owner) and await self._store.update_source(source, owner)
            ):
                return SyncFinish(status="superseded")  # taken over, or removed, since the summary
            out.cursor_stored = advance
            _audit("source.synced", tenant, identity.user_id, source_id, source.ref.kind, deterministic=True)
        # the only record of these documents is the row: no item row means nothing else refers to them
        await self._drop_orphans(tenant, summary.indexing)
        await self._staging.clear(tenant, source_id, owner)
        return out

    # ------------------------------------------------------------ ingest and sync

    async def ingest(
        self, source_id: str, identity: Identity, user_token: str | None = None
    ) -> SourceIngestReport:
        """Index everything the source currently denotes. Unchanged items (same etag) are not
        fetched again. One failing item never stops the others."""
        return await self._run(source_id, identity, user_token, full=False, reconcile=False)

    async def sync(
        self, source_id: str, identity: Identity, user_token: str | None = None, *, full: bool = False
    ) -> SourceIngestReport:
        """Bring the index up to date. Uses the adapter's change feed when a cursor is stored,
        otherwise re-resolves and compares etags. `full=True` forces the re-resolve (needed to
        discover NEW files for feeds that only report known items, such as Google's).
        Access is refreshed for every known item in mirror modes even when content is unchanged.
        The cursor advances only when no item failed."""
        return await self._run(source_id, identity, user_token, full=full, reconcile=True)

    async def _run(
        self, source_id: str, identity: Identity, user_token: str | None, *, full: bool, reconcile: bool
    ) -> SourceIngestReport:
        """All steps in this process: staging in memory unless a store was given."""
        owner = "inline-" + uuid.uuid4().hex
        # shortcut: audited only for this in-process run; a workflow-driven sync is requested at the route
        source = await self.get(source_id, identity)
        _audit("source.sync_requested", source.tenant_id, identity.user_id, source_id, source.ref.kind)
        plan, unchanged = await self._plan(source_id, identity, owner, user_token, full=full, reconcile=reconcile)
        report = SourceIngestReport(source_id=source_id, frozen=plan.status == "frozen", warnings=plan.warnings)
        if plan.status != "planned":
            return report
        report.items += unchanged
        after = None
        while page := await self.next_items(source_id, identity, owner, after):
            for planned in page:
                result = await self._run_item(source_id, identity, owner, planned, user_token)
                if planned.action != "access" or result.status != "unchanged" or result.detail:
                    report.items.append(result)  # an access check that found nothing new is not news
            after = page[-1].item_key
        done = await self.finish(source_id, identity, owner)
        report.frozen, report.cursor_stored = done.frozen, done.cursor_stored
        report.warnings += done.warnings
        return report

    async def _run_item(
        self, source_id: str, identity: Identity, owner: str, planned: PlannedItem, user_token: str | None
    ) -> ItemResult:
        key, tenant = planned.item_key, identity.tenant_id
        try:
            if planned.action == "delete":
                return await self.commit(source_id, identity, owner, key)
            result = await self.stage(source_id, identity, owner, key, user_token)
            if result.status != "staged":
                return result
            row = await self._staging.get(tenant, source_id, owner, key)
            assert row is not None
            try:
                tree, _ = await self._retrieval.parse_and_outline(row_blob(tenant, row))
                await self._staging.set_tree(tenant, source_id, owner, key, tree.model_dump(mode="json"), "", now=self._clock())
            except ParseLimitExceeded as e:
                await self._staging.set_tree(tenant, source_id, owner, key, None, e.reason, now=self._clock())
            return await self.commit(source_id, identity, owner, key)
        except Exception as e:  # noqa: BLE001 - per-item isolation, reported not raised
            log.warning("source %s item %s failed: %s", source_id, key, type(e).__name__)
            return ItemResult(item_key=key, status="failed", detail=type(e).__name__)
