"""Adapter-based ingestion sources: one path from any origin into the retrieval index."""
from aiplane.core.access import NOBODY

from .adapter import SourceAdapter
from .connector_item import ConnectorItemAdapter
from .connector_link import ConnectorLinkAdapter, default_router
from .identity_map import IdentityMap, NamespacedIdentityMap, StaticIdentityMap
from .intake import IntakeDecision, IntakePolicy, sniff_media_type
from .models import (
    AccessInfo,
    ChangeSet,
    RegisteredSource,
    SourceIngestReport,
    SourceItem,
    SourceRef,
    doc_id_for,
)
from .registry import InMemorySourceStore, SourceStore
from .service import SourceService
from .storage import InMemoryObjectStore, ObjectInfo, ObjectStorageAdapter, ObjectStore
from .upload import UploadSourceAdapter
from .verify import LiveAccessVerifier, VerifyingRetriever

__all__ = [
    "NOBODY", "AccessInfo", "ChangeSet", "ConnectorItemAdapter", "ConnectorLinkAdapter",
    "IdentityMap", "InMemoryObjectStore", "InMemorySourceStore", "IntakeDecision", "IntakePolicy",
    "LiveAccessVerifier", "NamespacedIdentityMap", "ObjectInfo", "ObjectStorageAdapter", "ObjectStore", "RegisteredSource",
    "SourceAdapter", "SourceIngestReport", "SourceItem", "SourceRef", "SourceService", "SourceStore",
    "StaticIdentityMap", "UploadSourceAdapter", "VerifyingRetriever", "default_router", "doc_id_for",
    "sniff_media_type",
]
