"""Wiring between components that deliberately do not import each other.

genflow depends on small ports (Ingestor, Retriever, TranscriptSource). The retrieval and
speech components satisfy them through the adapters here, so a deployment composes the
pieces in one place and each piece stays independently replaceable.
"""
from __future__ import annotations

from typing import Any

from .connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorHarness,
)
from .connectors.harness import SYNC_USER
from .core.models import DocumentBlob, DocumentTree, Identity, Segment
from .core.ports import DocumentSource
from .genflow.ports import AgendaCandidate, AgendaCandidateItem
from .genflow.source_sync import SyncOutcome, SyncRefused
from .retrieval.outline import detect_agenda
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

    def detect_agenda(self, tree: DocumentTree) -> AgendaCandidate | None:
        found = detect_agenda(tree)
        if found is None:
            return None
        return AgendaCandidate(
            items=[AgendaCandidateItem(**item.model_dump()) for item in found.items]
        )


def build_source_service(
    harness: ConnectorHarness, store: SourceStore, retrieval: RetrievalService, documents: DocumentSource,
    identity_map: IdentityMap,
) -> SourceService:
    """One SourceService for the job API (interactive harness) and the sync worker (scheduled view).
    Storage sources have no adapter: nothing configures an object store yet."""
    adapters = {
        "link": ConnectorLinkAdapter(harness),
        "connector": ConnectorItemAdapter(harness),
        "upload": UploadSourceAdapter(documents),
    }
    return SourceService(retrieval, adapters, store, identity_map, IntakePolicy())


class SourceServiceSyncer:
    """Adapts SourceService to genflow's SourceSyncer port.

    A scheduled sync has no caller and holds no user token. `service` must be built on
    `DefaultConnectorHarness.scheduled_view()`, which uses the app-only identity; a service built
    on the interactive harness is refused there, because the sync identity has no roles.
    """

    def __init__(self, service: SourceService, store: SourceStore):
        self._service = service
        self._store = store

    async def sync(self, tenant_id: str, source_id: str) -> SyncOutcome:
        source = await self._store.get_source(tenant_id, source_id)
        if source is None:
            raise SyncRefused("source_not_found")
        if source.frozen_at is not None:
            return SyncOutcome(frozen=True)
        # The app may list files the registrar cannot open, and assigned access would expose them.
        if source.ref.access_mode == "assigned" and source.ref.kind in ("link", "connector"):
            raise SyncRefused("assigned_source_needs_user")
        identity = Identity(tenant_id=tenant_id, user_id=SYNC_USER)
        try:
            report = await self._service.sync(source_id, identity)
        except (AuthorizationRequired, ConnectorDenied, PermissionError) as exc:
            raise SyncRefused("not_authorised") from exc
        except KeyError as exc:  # SourceService.get: the source was deleted after the lookup above
            raise SyncRefused("source_not_found") from exc
        counts: dict[str, int] = {}
        for item in report.items:
            counts[item.status] = counts.get(item.status, 0) + 1
        return SyncOutcome(
            counts=counts, cursor_stored=report.cursor_stored, frozen=report.frozen,
            warnings=report.warnings,
        )


class SegmentTranscripts:
    """Genflow's TranscriptSource over the speech segment store: the corrected pass only."""

    def __init__(self, segments: Any):
        self._segments = segments

    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]:
        return await self._segments.list(tenant_id, session_id, "corrected")
