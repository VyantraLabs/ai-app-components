"""Structure-aware ingestion and low-latency hybrid retrieval. See docs/RETRIEVAL.md."""
from .chunking import chunk_tree
from .embedder import CachedEmbedder
from .isolated import ParseFailed, ParseLimits, ParseSandboxUnavailable
from .outline import outline
from .parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    ParseLimitExceeded,
    Parser,
    PptxParser,
    parser_for,
)
from .rerank import HttpReranker, NoopReranker
from .service import IngestResult, RetrievalService
from .store import ChunkStore, InMemoryChunkStore

__all__ = [
    "CachedEmbedder", "ChunkStore", "DoclingParser", "DocxParser", "HttpReranker",
    "InMemoryChunkStore", "IngestResult", "MarkdownParser", "NoopReranker", "ParseFailed",
    "ParseLimitExceeded", "ParseLimits", "ParseSandboxUnavailable", "Parser", "PptxParser", "RetrievalService", "chunk_tree", "outline", "parser_for",
]
