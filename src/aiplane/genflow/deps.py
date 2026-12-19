"""Dependencies of the genflow activities, constructed once per worker."""
from __future__ import annotations

from dataclasses import dataclass, field

from ..core.config import PlatformConfig
from ..core.ports import (
    DocumentSource,
    EventBus,
    LLMClient,
    NotificationSink,
    ResultSink,
    Retriever,
    ToolProvider,
)
from ..limiter import TokenLimiter
from .ports import (
    ActivityCache,
    Ingestor,
    ItemSource,
    RequestItems,
    StructureExtractor,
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
    tools: ToolProvider | None = None
    extractors: dict[str, StructureExtractor] = field(default_factory=dict)  # by name, from packs
    item_sources: dict[str, ItemSource] = field(default_factory=lambda: {"request": RequestItems()})
