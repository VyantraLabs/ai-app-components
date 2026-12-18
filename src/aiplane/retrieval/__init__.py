"""Structure-aware ingestion and low-latency hybrid retrieval. See docs/RETRIEVAL.md."""
from .chunking import chunk_tree
from .embedder import CachedEmbedder
from .outline import AgendaCandidate, AgendaItem, detect_agenda, outline
from .parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    Parser,
    PptxParser,
    parser_for,
)
from .rerank import HttpReranker, NoopReranker
from .service import IngestResult, RetrievalService
from .store import ChunkStore, InMemoryChunkStore

__all__ = [
    "AgendaCandidate", "AgendaItem", "CachedEmbedder", "ChunkStore", "DoclingParser", "DocxParser",
    "HttpReranker", "InMemoryChunkStore", "IngestResult", "MarkdownParser", "NoopReranker", "Parser",
    "PptxParser", "RetrievalService", "chunk_tree", "detect_agenda", "outline", "parser_for",
]
