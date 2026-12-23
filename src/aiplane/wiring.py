"""Wiring between components that deliberately do not import each other.

genflow depends on small ports (Ingestor, Retriever, TranscriptSource). The retrieval and
speech components satisfy them through the adapters here, so a deployment composes the
pieces in one place and each piece stays independently replaceable.
"""
from __future__ import annotations

from collections.abc import Awaitable
from typing import Any, TypeVar

from .connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorHarness,
)
from .connectors.harness import SYNC_USER
from .core.models import DocumentBlob, DocumentTree, Identity, Segment
from .core.ports import DocumentSource
from .genflow.source_sync import (
    PlannedKey,
    SyncOutcome,
    SyncPlanned,
    SyncRefused,
    SyncStep,
)
from .retrieval.service import RetrievalService
from .retrieval.sources import (
    ConnectorItemAdapter,
    ConnectorLinkAdapter,
    IdentityMap,
    IntakePolicy,
    SourceService,
    SourceStore,
    UploadSourceAdapter,
)
from .retrieval.sources.staging import SyncStagingStore, row_blob

T = TypeVar("T")


class RetrievalIngestor:
    """Adapts RetrievalService to genflow's Ingestor port."""

    def __init__(self, service: RetrievalService):
        self._service = service

    async def parse_and_outline(self, blob: DocumentBlob) -> tuple[DocumentTree, list[dict]]:
        return await self._service.parse_and_outline(blob)

    async def index_tree(self, blob: DocumentBlob, tree: DocumentTree) -> dict:
        stats = await self._service.index_tree(
            tree, collection_id=blob.collection_id, acl_principals=blob.acl_principals
        )
        return stats.model_dump()


def build_source_service(
    harness: ConnectorHarness, store: SourceStore, retrieval: RetrievalService, documents: DocumentSource,
    identity_map: IdentityMap, staging: SyncStagingStore | None = None,
) -> SourceService:
    """One SourceService for the job API (interactive harness) and the sync worker (scheduled view).
    Storage sources have no adapter: nothing configures an object store yet."""
    adapters = {
        "link": ConnectorLinkAdapter(harness),
        "connector": ConnectorItemAdapter(harness),
        "upload": UploadSourceAdapter(documents),
    }
    return SourceService(retrieval, adapters, store, identity_map, IntakePolicy(), staging=staging)


class SyncStagingAdapter:
    """Genflow's SyncStaging port over the sources' staging rows."""

    def __init__(self, store: SyncStagingStore):
        self._store = store

    async def blob(self, tenant_id: str, source_id: str, item_key: str, owner: str) -> DocumentBlob | None:
        row = await self._store.get(tenant_id, source_id, owner, item_key)
        return row_blob(tenant_id, row) if row and row.status == "staged" and row.data is not None else None

    async def put_tree(
        self, tenant_id: str, source_id: str, item_key: str, owner: str, tree: DocumentTree | None,
        reject_reason: str,
    ) -> bool:
        return await self._store.set_tree(
            tenant_id, source_id, owner, item_key, tree.model_dump(mode="json") if tree else None, reject_reason
        )


class SourceServiceSyncer:
    """Adapts SourceService to genflow's SourceSyncer port.

    A scheduled sync has no caller and holds no user token. `service` must be built on
    `DefaultConnectorHarness.scheduled_view()`, which uses the app-only identity; a service built
    on the interactive harness is refused there, because the sync identity has no roles.
    """

    def __init__(self, service: SourceService, store: SourceStore):
        self._service = service
        self._store = store

    async def _checked(self, tenant_id: str, source_id: str) -> Identity | None:
        """The app-only identity to sync as, or None for a frozen source. Refuses what must not run."""
        source = await self._store.get_source(tenant_id, source_id)
        if source is None or source.status == "removing":
            raise SyncRefused("source_not_found")
        if source.frozen_at is not None:
            return None
        # The app may list files the registrar cannot open, and assigned access would expose them:
        # only a source administrator may accept that, at registration.
        if source.ref.access_mode == "assigned" and not source.schedule_assigned:
            raise SyncRefused("assigned_source_needs_user")
        return Identity(tenant_id=tenant_id, user_id=SYNC_USER)

    @staticmethod
    async def _refusing(work: Awaitable[T]) -> T:
        try:
            return await work
        except (AuthorizationRequired, ConnectorDenied, PermissionError) as exc:
            raise SyncRefused("not_authorised") from exc
        except KeyError as exc:  # SourceService.get: the source was deleted after the lookup
            raise SyncRefused("source_not_found") from exc

    async def tenants(self) -> list[str]:
        return await self._store.list_tenants()

    async def sweep(self, tenant_id: str) -> None:
        """The orphan sweep as the app-only identity. `SourceService.sweep` checks no role: this is reached
        only by the schedule, never by an HTTP caller."""
        await self._service.sweep(Identity(tenant_id=tenant_id, user_id=SYNC_USER))

    async def sync(self, tenant_id: str, source_id: str) -> SyncOutcome:
        identity = await self._checked(tenant_id, source_id)
        if identity is None:
            return SyncOutcome(frozen=True)
        report = await self._refusing(self._service.sync(source_id, identity))
        counts: dict[str, int] = {}
        for item in report.items:
            counts[item.status] = counts.get(item.status, 0) + 1
        return SyncOutcome(
            counts=counts, cursor_stored=report.cursor_stored, frozen=report.frozen,
            warnings=report.warnings,
        )

    async def plan(self, tenant_id: str, source_id: str, owner: str) -> SyncPlanned:
        identity = await self._checked(tenant_id, source_id)
        if identity is None:
            return SyncPlanned(status="frozen")
        plan = await self._refusing(self._service.plan(source_id, identity, owner))
        if plan.status == "removed":
            raise SyncRefused("source_not_found")
        return SyncPlanned(status=plan.status, count=plan.count, warnings=plan.warnings)

    async def next_items(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedKey]:
        items = await self._service.next_items(source_id, _sync_identity(tenant_id), owner, after, limit)
        return [PlannedKey(item_key=i.item_key, action=i.action) for i in items]

    async def stage(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> SyncStep:
        done = await self._refusing(self._service.stage(source_id, _sync_identity(tenant_id), owner, item_key))
        return SyncStep(status=done.status, detail=done.detail)

    async def commit(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> SyncStep:
        done = await self._refusing(self._service.commit(source_id, _sync_identity(tenant_id), owner, item_key))
        return SyncStep(status=done.status, detail=done.detail)

    async def finish(self, tenant_id: str, source_id: str, owner: str) -> SyncOutcome:
        done = await self._refusing(self._service.finish(source_id, _sync_identity(tenant_id), owner))
        if done.status == "superseded":  # another run took the source over, or it was removed
            raise SyncRefused("superseded")
        return SyncOutcome(
            counts=done.counts, cursor_stored=done.cursor_stored, frozen=done.frozen, warnings=done.warnings
        )


def _sync_identity(tenant_id: str) -> Identity:
    return Identity(tenant_id=tenant_id, user_id=SYNC_USER)


class SegmentTranscripts:
    """Genflow's TranscriptSource over the speech segment store: the corrected pass only."""

    def __init__(self, segments: Any):
        self._segments = segments

    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]:
        return await self._segments.list(tenant_id, session_id, "corrected")
