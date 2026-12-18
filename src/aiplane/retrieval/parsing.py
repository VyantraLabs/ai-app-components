"""Document parsers: bytes in, a structure-aware `DocumentTree` out.

Why: retrieval quality and citations depend on keeping headings, pages and tables intact, so
every parser produces the same tree (sections opened by headings, blocks with page numbers,
tables as Markdown). Ids are stable: `s{index}` for sections and `s{index}.b{index}` for blocks.

Parsers: MarkdownParser (no dependencies), PptxParser, DocxParser, DoclingParser (PDF and
scans; UNVERIFIED, see its docstring).
"""
from __future__ import annotations

import io
import re
from typing import Any, Protocol

from aiplane.core.models import Block, BlockKind, DocumentBlob, DocumentTree, Section


class Parser(Protocol):
    def parse(self, blob: DocumentBlob) -> DocumentTree: ...


class TreeBuilder:
    """Accumulates sections and blocks and assigns the stable ids."""

    def __init__(self, blob: DocumentBlob, title: str = ""):
        self._tree = DocumentTree(tenant_id=blob.tenant_id, doc_id=blob.doc_id, title=title)
        self._stack: list[tuple[int, str]] = []
        self._current: Section | None = None

    @property
    def current(self) -> Section | None:
        return self._current

    def open_section(self, title: str, level: int = 1, page: int | None = None) -> Section:
        level = max(1, level)
        while self._stack and self._stack[-1][0] >= level:
            self._stack.pop()
        self._stack.append((level, title))
        section = Section(
            section_id=f"s{len(self._tree.sections)}",
            title=title,
            level=level,
            page_start=page,
            page_end=page,
            heading_path=[t for _, t in self._stack],
        )
        self._tree.sections.append(section)
        self._current = section
        return section

    def add_block(self, kind: BlockKind, text: str, page: int | None = None) -> Block | None:
        text = text.strip()
        if not text:
            return None
        if self._current is None:  # text before any heading: an implicit untitled section
            self._current = Section(
                section_id="s0",
                title=self._tree.title,
                heading_path=[self._tree.title] if self._tree.title else [],
                page_start=page,
                page_end=page,
            )
            self._tree.sections.append(self._current)
        section = self._current
        assert section is not None
        block = Block(
            block_id=f"{section.section_id}.b{len(section.blocks)}",
            kind=kind,
            text=text,
            page=page,
            heading_path=list(section.heading_path),
        )
        section.blocks.append(block)
        if page is not None:
            if section.page_start is None:
                section.page_start = page
            section.page_end = page
        return block

    def build(self) -> DocumentTree:
        if not self._tree.title and self._tree.sections:
            self._tree.title = self._tree.sections[0].title
        return self._tree


def rows_to_markdown(rows: list[list[str]]) -> str:
    """Render table rows (first row is the header) as a Markdown pipe table."""
    rows = [[" ".join(c.split()).replace("|", "\\|") for c in r] for r in rows if any(r)]
    if not rows:
        return ""
    width = max(len(r) for r in rows)
    rows = [r + [""] * (width - len(r)) for r in rows]
    lines = ["| " + " | ".join(rows[0]) + " |", "| " + " | ".join(["---"] * width) + " |"]
    lines += ["| " + " | ".join(r) + " |" for r in rows[1:]]
    return "\n".join(lines)


# ---------------------------------------------------------------- markdown

_HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
_PAGE = re.compile(r"^\s*<!--\s*page:\s*(\d+)\s*-->\s*$", re.IGNORECASE)
_LIST_ITEM = re.compile(r"^\s*(?:[-*+•]|\d+[.)])\s+")
_TABLE_ROW = re.compile(r"^\s*\|.*\|\s*$")


def _line_kind(line: str) -> str:
    if _TABLE_ROW.match(line):
        return "table"
    if _LIST_ITEM.match(line):
        return "list"
    return "paragraph"


class MarkdownParser:
    """Markdown or plain text. `#` headings open sections, blank lines separate blocks,
    `<!-- page: N -->` sets the page for what follows, pipe tables stay one block."""

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        text = blob.data.decode("utf-8", errors="replace")
        builder = TreeBuilder(blob, title="")
        page: int | None = None
        buf: list[str] = []
        buf_kind = ""

        def flush() -> None:
            nonlocal buf, buf_kind
            if buf:
                kind: BlockKind = buf_kind if buf_kind in ("table", "list") else "paragraph"  # type: ignore[assignment]
                builder.add_block(kind, "\n".join(buf), page)
            buf, buf_kind = [], ""

        for line in text.splitlines():
            marker = _PAGE.match(line)
            if marker:
                flush()
                page = int(marker.group(1))
                continue
            heading = _HEADING.match(line)
            if heading:
                flush()
                builder.open_section(heading.group(2), len(heading.group(1)), page)
                continue
            if not line.strip():
                flush()
                continue
            kind = _line_kind(line)
            continuation = buf_kind == "list" and kind == "paragraph" and line[:1].isspace()
            if buf and kind != buf_kind and not continuation:
                flush()
            if not buf:
                buf_kind = kind
            buf.append(line.rstrip())
        flush()
        return builder.build()


# ---------------------------------------------------------------- pptx

class PptxParser:
    """One section per slide: title is the slide title, page is the slide number, shape text
    becomes blocks, tables become Markdown table blocks, speaker notes an extra `other` block."""

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        from pptx import Presentation

        prs = Presentation(io.BytesIO(blob.data))
        builder = TreeBuilder(blob, title=blob.filename)
        for number, slide in enumerate(prs.slides, start=1):
            title_shape = slide.shapes.title
            title = (title_shape.text_frame.text.strip() if title_shape is not None else "") or (
                f"Slide {number}"
            )
            builder.open_section(title, 1, number)
            for shape in self._iter_shapes(slide.shapes):
                if title_shape is not None and shape.shape_id == title_shape.shape_id:
                    continue
                if getattr(shape, "has_table", False) and shape.has_table:
                    rows = [[c.text for c in row.cells] for row in shape.table.rows]
                    builder.add_block("table", rows_to_markdown(rows), number)
                elif getattr(shape, "has_text_frame", False) and shape.has_text_frame:
                    lines = [p.text.strip() for p in shape.text_frame.paragraphs if p.text.strip()]
                    if lines:
                        kind: BlockKind = "list" if len(lines) > 1 else "paragraph"
                        builder.add_block(kind, "\n".join(lines), number)
            if slide.has_notes_slide and slide.notes_slide.notes_text_frame is not None:
                notes = slide.notes_slide.notes_text_frame.text.strip()
                if notes:
                    builder.add_block("other", f"Speaker notes: {notes}", number)
        return builder.build()

    def _iter_shapes(self, shapes: Any):
        for shape in shapes:
            if shape.shape_type == 6:  # MSO_SHAPE_TYPE.GROUP
                yield from self._iter_shapes(shape.shapes)
            else:
                yield shape


# ---------------------------------------------------------------- docx

_HEADING_STYLE = re.compile(r"^heading\s*(\d+)$", re.IGNORECASE)


class DocxParser:
    """Sections come from Word heading styles ("Title" is level 1, "Heading N" is level N).
    Consecutive list-style paragraphs form one list block. Word stores no page numbers, so
    blocks carry `page=None`."""

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        import docx
        from docx.table import Table
        from docx.text.paragraph import Paragraph

        document = docx.Document(io.BytesIO(blob.data))
        builder = TreeBuilder(blob, title=document.core_properties.title or "")
        pending_list: list[str] = []

        def flush_list() -> None:
            if pending_list:
                builder.add_block("list", "\n".join(pending_list))
                pending_list.clear()

        for child in document.element.body.iterchildren():
            tag = child.tag.rsplit("}", 1)[-1]
            if tag == "p":
                para = Paragraph(child, document)
                text = para.text.strip()
                style = (para.style.name if para.style is not None else "") or ""
                match = _HEADING_STYLE.match(style)
                if match or style.lower() == "title":
                    flush_list()
                    if text:
                        builder.open_section(text, int(match.group(1)) if match else 1)
                elif style.lower().startswith("list") and text:
                    pending_list.append(f"- {text}")
                else:
                    flush_list()
                    builder.add_block("paragraph", text)
            elif tag == "tbl":
                flush_list()
                table = Table(child, document)
                rows = [[c.text for c in row.cells] for row in table.rows]
                builder.add_block("table", rows_to_markdown(rows))
        flush_list()
        return builder.build()


# ---------------------------------------------------------------- docling

class DoclingParser:
    """PDF, scans and anything else Docling understands.

    UNVERIFIED: Docling is not installed in this repository's environment, so this code has
    never been run. `_map_docling` is written against Docling's documented API
    (`DocumentConverter().convert(DocumentStream)` -> `.document`, `iterate_items()`, item
    `.label`, `.text`, `.level`, `.prov[0].page_no`, `TableItem.export_to_markdown`). It is
    unit-tested only against a duck-typed stub of that shape. Run it on real PDFs before
    relying on it. Raises ImportError with install instructions when docling is missing.
    """

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        try:
            from docling.datamodel.base_models import DocumentStream
            from docling.document_converter import DocumentConverter
        except ImportError as exc:
            raise ImportError(
                "DoclingParser needs the optional 'docling' package: "
                "pip install 'aiplane[parsing]'"
            ) from exc
        stream = DocumentStream(name=blob.filename, stream=io.BytesIO(blob.data))
        result = DocumentConverter().convert(stream)
        return _map_docling(result.document, blob)


_DOCLING_SKIP = {"page_header", "page_footer", "picture"}


def _label(item: Any) -> str:
    label = getattr(item, "label", "")
    return str(getattr(label, "value", label))


def _page_of(item: Any) -> int | None:
    prov = getattr(item, "prov", None) or []
    return getattr(prov[0], "page_no", None) if prov else None


def _table_markdown(item: Any, doc: Any) -> str:
    try:
        return item.export_to_markdown(doc=doc)
    except TypeError:
        return item.export_to_markdown()


def _map_docling(doc: Any, blob: DocumentBlob) -> DocumentTree:
    """Map a DoclingDocument (or a stub of its shape) onto a DocumentTree."""
    builder = TreeBuilder(blob, title="")
    for item, _depth in doc.iterate_items():
        label = _label(item)
        page = _page_of(item)
        if label in _DOCLING_SKIP:
            continue
        if label == "title":
            builder.open_section(item.text.strip(), 1, page)
        elif label == "section_header":
            builder.open_section(item.text.strip(), int(getattr(item, "level", 1) or 1) + 1, page)
        elif label == "table":
            builder.add_block("table", _table_markdown(item, doc), page)
        elif label == "list_item":
            marker = getattr(item, "marker", "") or "-"
            builder.add_block("list", f"{marker} {item.text.strip()}", page)
        elif getattr(item, "text", None):
            builder.add_block("paragraph", item.text, page)
    return builder.build()


# ---------------------------------------------------------------- selection

_BY_EXT = {
    "md": "markdown", "markdown": "markdown", "txt": "markdown", "text": "markdown",
    "pptx": "pptx", "docx": "docx", "pdf": "docling",
}
_BY_MEDIA = {
    "text/markdown": "markdown", "text/plain": "markdown",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": "pptx",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/pdf": "docling",
}


def parser_for(media_type_or_filename: str, prefer_docling: bool = False) -> Parser:
    """Pick a parser from a media type or a filename. `prefer_docling` routes every format
    Docling supports (docx, pptx, markdown) through it as well."""
    key = media_type_or_filename.strip().lower()
    kind = _BY_MEDIA.get(key.split(";")[0]) or _BY_EXT.get(key.rsplit(".", 1)[-1])
    if kind is None:
        raise ValueError(f"no parser for {media_type_or_filename!r}")
    if prefer_docling or kind == "docling":
        return DoclingParser()
    return {"markdown": MarkdownParser, "pptx": PptxParser, "docx": DocxParser}[kind]()
