"""In-memory stand-ins for the genflow ports, for tests, demos and single-process runs.

FakeIngestor parses a tiny Markdown-like dialect (not a real parser):
    # Heading / ## Subheading     starts a section (level = number of #)
    [page N]                      sets the page for the blocks that follow
    any other non-empty line      a paragraph block
An agenda is a section titled "Agenda" whose lines read "- Title | Presenter | page".
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from ..core.adapters.memory import (
    InMemoryDocumentSource,
    InMemoryNotificationSink,
    InMemoryResultSink,
)
from ..core.bus import InMemoryBus
from ..core.config import PlatformConfig
from ..core.llm import FakeLLM
from ..core.models import (
    Block,
    Citation,
    DocumentBlob,
    DocumentTree,
    Passage,
    SearchRequest,
    Section,
    Segment,
)
from ..limiter import InMemoryTokenLimiter
from .cache import InMemoryActivityCache, InMemoryTreeStore
from .deps import GenflowDeps
from .ports import AgendaCandidate, AgendaCandidateItem

_HEADING = re.compile(r"^(#{1,6})\s+(.*\S)\s*$")
_PAGE = re.compile(r"^\[page\s+(\d+)\]\s*$", re.IGNORECASE)
_WORD = re.compile(r"[a-z0-9]{3,}")


def blob_for(tenant_id: str, doc_id: str, text: str) -> DocumentBlob:
    return DocumentBlob(
        tenant_id=tenant_id, doc_id=doc_id, filename=f"{doc_id}.md",
        media_type="text/markdown", data=text.encode("utf-8"),
    )


class FakeIngestor:
    def __init__(self) -> None:
        self.parsed: list[str] = []
        self.indexed: list[str] = []
        self.fail_index_for: set[str] = set()

    async def parse_and_outline(self, blob: DocumentBlob) -> tuple[DocumentTree, list[dict]]:
        self.parsed.append(blob.doc_id)
        tree = DocumentTree(tenant_id=blob.tenant_id, doc_id=blob.doc_id)
        page: int | None = 1
        path: list[str] = []
        current: Section | None = None
        for raw in blob.data.decode("utf-8").splitlines():
            line = raw.strip()
            if not line:
                continue
            if m := _PAGE.match(line):
                page = int(m.group(1))
                continue
            if m := _HEADING.match(line):
                level, title = len(m.group(1)), m.group(2)
                path = path[: level - 1] + [title]
                if not tree.title:
                    tree.title = title
                current = Section(
                    section_id=f"s{len(tree.sections) + 1}", title=title, level=level,
                    page_start=page, page_end=page, heading_path=list(path),
                )
                tree.sections.append(current)
                continue
            if current is None:
                current = Section(section_id="s1", title="Preamble", page_start=page,
                                  page_end=page, heading_path=["Preamble"])
                tree.sections.append(current)
            current.blocks.append(
                Block(
                    block_id=f"{current.section_id}.b{len(current.blocks) + 1}",
                    text=line, page=page, heading_path=list(current.heading_path),
                )
            )
            current.page_end = page
        outline = [
            {"section_id": s.section_id, "title": s.title, "level": s.level, "page": s.page_start}
            for s in tree.sections
        ]
        return tree, outline

    async def index_tree(self, blob: DocumentBlob, tree: DocumentTree) -> dict:
        if blob.doc_id in self.fail_index_for:
            raise RuntimeError(f"index failed for {blob.doc_id}")
        self.indexed.append(blob.doc_id)
        return {"chunks": sum(len(s.blocks) for s in tree.sections)}

    def detect_agenda(self, tree: DocumentTree) -> AgendaCandidate | None:
        for s in tree.sections:
            if "agenda" not in s.title.lower():
                continue
            items: list[AgendaCandidateItem] = []
            for b in s.blocks:
                if not b.text.startswith("-"):
                    continue
                parts = [p.strip() for p in b.text.lstrip("- ").split("|")]
                page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else b.page
                items.append(
                    AgendaCandidateItem(
                        title=parts[0],
                        page=page,
                        presenter=parts[1] if len(parts) > 1 and parts[1] else None,
                        citation=Citation(
                            doc_id=tree.doc_id, page=b.page, block_id=b.block_id,
                            section_id=s.section_id, heading_path=s.heading_path,
                        ),
                    )
                )
            if items:
                return AgendaCandidate(items=items)
        return None


class FakeRetriever:
    """Keyword-overlap retrieval over the sections in a TreeStore."""

    def __init__(self, trees: InMemoryTreeStore) -> None:
        self._trees = trees
        self.requests: list[SearchRequest] = []

    async def search(self, request: SearchRequest) -> list[Passage]:
        self.requests.append(request)
        doc_ids = request.scope.doc_ids or self._trees.doc_ids(request.tenant_id)
        words = set(_WORD.findall(request.query.lower()))
        scored: list[Passage] = []
        for doc_id in doc_ids:
            tree = await self._trees.get(request.tenant_id, doc_id)
            if tree is None:
                continue
            for s in tree.sections:
                overlap = len(words & set(_WORD.findall(f"{s.title} {s.text}".lower())))
                if overlap:
                    scored.append(
                        Passage(
                            chunk_id=f"{doc_id}/{s.section_id}",
                            text=s.text or s.title,
                            score=overlap / max(len(words), 1),
                            citation=Citation(
                                doc_id=doc_id, page=s.page_start, section_id=s.section_id,
                                block_id=s.blocks[0].block_id if s.blocks else None,
                                heading_path=s.heading_path,
                            ),
                        )
                    )
        scored.sort(key=lambda p: (-p.score, p.chunk_id))
        return scored[: request.k]


class FakeTranscriptSource:
    """Returns whatever it holds for the session, so activities must do their own filtering."""

    def __init__(self, segments: list[Segment] | None = None) -> None:
        self.segments = list(segments or [])

    async def corrected_segments(self, tenant_id: str, session_id: str) -> list[Segment]:
        return [s for s in self.segments if s.tenant_id == tenant_id and s.session_id == session_id]


@dataclass
class FakeStack:
    """Every fake behind a GenflowDeps, with handles for assertions."""

    deps: GenflowDeps
    llm: FakeLLM
    bus: InMemoryBus
    documents: InMemoryDocumentSource
    results: InMemoryResultSink
    notifications: InMemoryNotificationSink
    ingestor: FakeIngestor
    retriever: FakeRetriever
    cache: InMemoryActivityCache
    transcripts: FakeTranscriptSource
    trees: InMemoryTreeStore
    extras: dict[str, Any] = field(default_factory=dict)


def make_fake_stack(config: PlatformConfig, llm: FakeLLM | None = None) -> FakeStack:
    llm = llm or FakeLLM()
    bus, docs = InMemoryBus(), InMemoryDocumentSource()
    results, notes = InMemoryResultSink(), InMemoryNotificationSink()
    ingestor, cache = FakeIngestor(), InMemoryActivityCache()
    trees = InMemoryTreeStore()
    retriever, transcripts = FakeRetriever(trees), FakeTranscriptSource()
    deps = GenflowDeps(
        llm=llm, limiter=InMemoryTokenLimiter(), config=config, bus=bus, documents=docs,
        results=results, notifications=notes, ingestor=ingestor, retriever=retriever,
        cache=cache, transcripts=transcripts, trees=trees,
    )
    return FakeStack(deps, llm, bus, docs, results, notes, ingestor, retriever, cache,
                     transcripts, trees)
