"""Dependencies of the genflow activities, constructed once per worker."""
from __future__ import annotations

from dataclasses import dataclass, field

from ..core.config import PlatformConfig
from ..core.ports import (
    DocumentSource,
    EventBus,
    LLMClient,
    NotificationSink,
    PrincipalResolver,
    ResultSink,
    Retriever,
    SessionAudience,
    ToolProvider,
)
from ..limiter import TokenLimiter
from .ports import (
    ActivityCache,
    Ingestor,
    ItemSource,
    JobSlotStore,
    RequestItems,
    StructureExtractor,
    SyncStaging,
    TranscriptSource,
    TreeStore,
)


@dataclass
class GenflowDeps:
    llm: LLMClient
    limiter: TokenLimiter
    config: PlatformConfig
    bus: EventBus
    documents: DocumentSource
    results: ResultSink
    notifications: NotificationSink
    ingestor: Ingestor
    retriever: Retriever
    cache: ActivityCache
    transcripts: TranscriptSource
    trees: TreeStore
    slots: JobSlotStore
    tenant_job_cap: int = 4  # bulk and ingest jobs one tenant may run at once
    tools: ToolProvider | None = None
    staging: SyncStaging | None = None  # source sync only: parse_sync_item fails without it
    # both default to "nobody": session jobs fail and only tenant-wide documents are read
    session_context: SessionAudience | None = None
    principals: PrincipalResolver | None = None
    extractors: dict[str, StructureExtractor] = field(default_factory=dict)  # by name, from packs
    item_sources: dict[str, ItemSource] = field(default_factory=lambda: {"request": RequestItems()})
