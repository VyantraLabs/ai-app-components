"""Deterministic agenda detection over a `DocumentTree`.

Why: quarterly reports usually already contain the agenda (or a contents page). Extracting it
verbatim, with citations, is cheaper and more faithful than generating one, so the workflow
tries `detect_agenda` first and only falls back to the model when it returns None.

Agenda heading words (case-insensitive, matched on the normalised section title): agenda,
contents, table of contents, order of business, order of the day; French "ordre du jour",
"sommaire", "table des matières"; Spanish "orden del día", "índice"; German "tagesordnung",
"inhaltsverzeichnis"; Italian "ordine del giorno"; Portuguese "ordem do dia"; Arabic
"جدول الأعمال", "جدول أعمال", "المحتويات", "فهرس".

Page references are read from a trailing number only when there is a clear cue: dot or dash
leaders, a tab or two or more spaces, or "p."/"page". A single space is treated as part of
the title ("Review of Q3 2024" has no page). Presenters come from "Title - Name" (the name
must be one to four capitalised words), a "Presenter/Owner/Lead" table column, or "by Name".
"""
from __future__ import annotations

import re

from pydantic import BaseModel, Field

from aiplane.core.models import Block, Citation, DocumentTree, Section
from aiplane.genflow.ports import StructureItem


class AgendaItem(BaseModel):
    title: str
    page: int | None = None
    presenter: str | None = None
    citation: Citation


class AgendaCandidate(BaseModel):
    section_id: str
    section_title: str
    items: list[AgendaItem] = Field(default_factory=list)
    citation: Citation


_TITLE_WORDS = (
    "agenda|table of contents|contents|order of business|order of the day|ordre du jour|sommaire|"
    "table des matières|orden del día|índice|tagesordnung|inhaltsverzeichnis|"
    "ordine del giorno|ordem do dia|جدول الأعمال|جدول أعمال|المحتويات|فهرس"
)
_TITLE_RE = re.compile(rf"(?<!\w)(?:{_TITLE_WORDS})(?!\w)", re.IGNORECASE)
_MAX_TITLE_WORDS = 6
_MARKER = re.compile(r"^\s*(?:\d+(?:\.\d+)*[.)]?|[A-Za-z][.)]|[ivxlcIVXLC]+[.)]|[-*+•–])\s+")
_PAGE_TAIL = re.compile(
    r"^(?P<title>.*?)(?:\s*(?:\.{2,}|·{2,}|…+|[-–—_]{2,})\s*|\t+\s*|\s{2,}|\s*\(?\s*(?:pp?|pages?)\.?\s*)"
    r"(?P<page>\d{1,3})\)?\s*$",
    re.IGNORECASE,
)
_DASH = re.compile(r"\s+[-–—]\s+")
_BY = re.compile(r"\s+(?:presented by|by|presenter:|lead:|owner:)\s+(?P<name>.+)$", re.IGNORECASE)
_NAME_WORD = re.compile(r"^(?:[A-Z][\w'’.-]*|[a-z]{1,3}\.)$", re.UNICODE)
_TITLE_COLS = {"item", "agenda item", "topic", "title", "subject", "description", "agenda", "matter"}
_PRESENTER_COLS = {"presenter", "owner", "lead", "speaker", "responsible", "presented by"}
_PAGE_COLS = {"page", "pg", "pages", "slide", "p."}
_SKIP_COLS = {"#", "no", "no.", "item no", "time", "duration", "minutes", "min"}


def _looks_like_name(text: str) -> bool:
    words = text.split()
    return 1 <= len(words) <= 4 and all(_NAME_WORD.match(w) for w in words)


def _split_line(line: str) -> tuple[str, int | None, str | None]:
    title = _MARKER.sub("", line, count=1).strip()
    page: int | None = None
    match = _PAGE_TAIL.match(title)
    if match and match.group("title").strip():
        title, page = match.group("title").strip(" .·…-–—_"), int(match.group("page"))
    presenter: str | None = None
    by = _BY.search(title)
    if by and _looks_like_name(by.group("name")):
        presenter, title = by.group("name"), title[: by.start()]
    else:
        parts = _DASH.split(title)
        if len(parts) >= 2 and _looks_like_name(parts[-1].strip()):
            presenter = parts[-1].strip()
            title = title[: title.rfind(parts[-1])].rstrip(" -–—")
    return title.strip(), page, presenter


def _cite(tree: DocumentTree, section: Section, block: Block) -> Citation:
    return Citation(
        doc_id=tree.doc_id,
        page=block.page,
        block_id=block.block_id,
        section_id=section.section_id,
        heading_path=list(section.heading_path),
    )


def _cells(row: str) -> list[str]:
    inner = row.strip().strip("|")
    return [c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", inner)]


def _table_items(tree: DocumentTree, section: Section, block: Block) -> tuple[list[AgendaItem], int]:
    rows = [r for r in block.text.splitlines() if r.strip()]
    if len(rows) < 3:
        return [], len(rows)
    header = [h.lower() for h in _cells(rows[0])]
    data = [_cells(r) for r in rows[2:]]  # rows[1] is the --- separator
    title_col = next((i for i, h in enumerate(header) if h in _TITLE_COLS), None)
    if title_col is None:
        title_col = next((i for i, h in enumerate(header) if h not in _SKIP_COLS | _PRESENTER_COLS | _PAGE_COLS), None)
    if title_col is None:
        return [], len(data)
    presenter_col = next((i for i, h in enumerate(header) if h in _PRESENTER_COLS), None)
    page_col = next((i for i, h in enumerate(header) if h in _PAGE_COLS), None)
    items: list[AgendaItem] = []
    for cells in data:
        title = cells[title_col] if title_col < len(cells) else ""
        if not title:
            continue
        presenter = cells[presenter_col] if presenter_col is not None and presenter_col < len(cells) else ""
        page_raw = cells[page_col] if page_col is not None and page_col < len(cells) else ""
        items.append(
            AgendaItem(
                title=title,
                page=int(page_raw) if page_raw.isdigit() else None,
                presenter=presenter or None,
                citation=_cite(tree, section, block),
            )
        )
    return items, len(data)


def _list_items(tree: DocumentTree, section: Section, block: Block) -> tuple[list[AgendaItem], int]:
    lines = [ln for ln in block.text.splitlines() if ln.strip()]
    items: list[AgendaItem] = []
    for line in lines:
        if block.kind != "list" and not _MARKER.match(line):
            continue
        title, page, presenter = _split_line(line)
        if title:
            items.append(
                AgendaItem(title=title, page=page, presenter=presenter, citation=_cite(tree, section, block))
            )
    return items, len(lines)


def _title_matches(title: str) -> bool:
    cleaned = re.sub(r"^[\s\d.)(:-]+", "", title)
    return bool(_TITLE_RE.search(cleaned)) and len(cleaned.split()) <= _MAX_TITLE_WORDS


def detect_agenda(tree: DocumentTree, min_items: int = 2, min_coverage: float = 0.6) -> AgendaCandidate | None:
    """Return the first section that is titled like an agenda and whose content is mostly a
    list of items (coverage = item lines or rows / all lines or rows). None when unsure."""
    for section in tree.sections:
        if not _title_matches(section.title) or not section.blocks:
            continue
        items: list[AgendaItem] = []
        total = 0
        for block in section.blocks:
            found, lines = (
                _table_items(tree, section, block) if block.kind == "table" else _list_items(tree, section, block)
            )
            items += found
            total += lines
        if len(items) >= min_items and total and len(items) / total >= min_coverage:
            return AgendaCandidate(
                section_id=section.section_id,
                section_title=section.title,
                items=items,
                citation=items[0].citation,
            )
    return None


class AgendaExtractor:
    """The StructureExtractor behind the `agenda` recipe."""

    def extract(self, tree: DocumentTree) -> list[StructureItem] | None:
        found = detect_agenda(tree)
        if found is None:
            return None
        return [
            StructureItem(title=i.title, page=i.page, fields={"presenter": i.presenter}, citation=i.citation)
            for i in found.items
        ]
