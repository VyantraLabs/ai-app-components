"""Document parsers: bytes in, a structure-aware `DocumentTree` out.

Why: retrieval quality and citations depend on keeping headings, pages and tables intact, so
every parser produces the same tree (sections opened by headings, blocks with page numbers,
tables as Markdown). Ids are stable: `s{index}` for sections and `s{index}.b{index}` for blocks.

Parsers: MarkdownParser (no dependencies), PptxParser, DocxParser, DoclingParser (PDF, scans
and XLSX).
"""
from __future__ import annotations

import io
import re
import zipfile
from typing import Any, Protocol
from xml.etree import ElementTree
from xml.parsers import expat

from aiplane.core.models import Block, BlockKind, DocumentBlob, DocumentTree, Section


class ParseLimitExceeded(ValueError):
    """The file needs more time, memory, pages, cells or XML elements than parsing allows."""

    reason = "parse_limit_exceeded"

    def __init__(self, message: str):
        super().__init__(f"{self.reason}: {message}")
        self.message = message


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
    becomes blocks, tables become Markdown table blocks, speaker notes an extra `other` block.
    Decks over the XML element or uncompressed size cap raise ParseLimitExceeded before loading."""

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        from pptx import Presentation

        _check_archive_size(blob.data)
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
    blocks carry `page=None`. Documents over the XML element or uncompressed size cap raise
    ParseLimitExceeded before loading."""

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        import docx
        from docx.table import Table
        from docx.text.paragraph import Paragraph

        _check_archive_size(blob.data)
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
    """PDF, scans, XLSX and anything else Docling understands.

    One section per sheet (XLSX) or slide (PPTX), with the sheet or slide number as the page;
    otherwise sections follow headings. Docling gives every PDF heading the same level, so PDF
    sections are flat. PDF conversion downloads models on first use; OCR also needs
    onnxruntime. Anything short of a complete conversion raises. Office files over the XML element
    or uncompressed size cap, and workbooks over the cell cap, raise ParseLimitExceeded before
    conversion, as does a file over the page cap. Raises ImportError with install instructions when docling is missing.
    """

    def parse(self, blob: DocumentBlob) -> DocumentTree:
        try:
            from docling.datamodel.base_models import ConversionStatus, DocumentStream
            from docling.document_converter import DocumentConverter
            from docling.exceptions import ConversionError
        except ImportError as exc:
            raise ImportError(
                "DoclingParser needs the optional 'docling' package: "
                "pip install 'aiplane[parsing]'"
            ) from exc
        _check_workbook_size(blob.data)
        stream = DocumentStream(name=blob.filename, stream=io.BytesIO(blob.data))
        _refuse_unpacked_zip(stream)
        try:
            result = _converter(DocumentConverter).convert(stream, max_num_pages=_MAX_PAGES)
        except ConversionError as exc:
            if "max_num_pages" in str(exc):  # docling has no error class of its own for this
                raise ParseLimitExceeded(f"document has more than {_MAX_PAGES} pages") from None
            raise
        # A partial result silently lacks whole pages; the error details may quote content.
        if result.status != ConversionStatus.SUCCESS:
            raise RuntimeError(f"docling conversion ended with status {result.status.value}")
        return _map_docling(result.document, blob)


_MAX_PAGES = 1000  # pages, slides or sheets
_MAX_WORKBOOK_CELLS = 200_000  # about 1 GB and under 10 s in docling
# shortcut: all zip entries count, so a workbook, deck or document with very large embedded images
# or media is rejected too; size the XML parts by content type if that happens.
_MAX_ARCHIVE_BYTES = 50_000_000
# openpyxl builds objects for elements that are not cells too: 1 million <xf/> styles cost it about
# 10 s and 600 MB, while 200,000-cell workbooks from openpyxl need 500,000 to 600,000 elements.
_MAX_XML_ELEMENTS = 1_000_000
_SHEET_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_TABLE_BLOCK_ROWS = 100


def _allowed_formats() -> list[Any]:
    from docling.datamodel.base_models import InputFormat

    return [InputFormat.PDF, InputFormat.XLSX, InputFormat.DOCX, InputFormat.PPTX, InputFormat.MD]


def _converter(factory: Any) -> Any:
    # Docling picks the format from the bytes, so everything not listed here is refused.
    return factory(allowed_formats=_allowed_formats())


def _check_workbook_size(data: bytes) -> None:
    """Refuse an office file too large to convert: first by its uncompressed size and its XML
    elements, then, for a workbook, by the cells its sheets hold, so that the declared dimension,
    file name and media type play no part."""
    # openpyxl loads comments, shared strings and pivot caches whole, even to open the file.
    _check_archive_size(data)
    if not zipfile.is_zipfile(io.BytesIO(data)):
        return
    from openpyxl.reader.excel import ExcelReader

    try:
        reader = ExcelReader(io.BytesIO(data), read_only=True, data_only=True)
        reader.read_manifest()
        reader.read_workbook()
        parts = [
            rel.target
            for _, rel in reader.parser.find_sheets()
            if "chartsheet" not in rel.Type and rel.target in reader.valid_files
        ]
    except Exception:  # noqa: BLE001 - not a workbook openpyxl, and so docling, can open
        return
    total = 0
    for part in parts:
        total += _sheet_cells(reader.archive, part, _MAX_WORKBOOK_CELLS - total)
        total += _comment_items(reader, part, _MAX_WORKBOOK_CELLS - total)
        if total > _MAX_WORKBOOK_CELLS:
            raise ParseLimitExceeded(f"workbook has more than {_MAX_WORKBOOK_CELLS} cells")


def _refuse_unpacked_zip(stream: Any) -> None:
    """Docling converts the members of a zip whose format it cannot tell, and the size checks do
    not reach inside them. Its own (private) detection decides, so the two cannot disagree."""
    from docling.datamodel.document import _DocumentConversionInput

    allowed = _allowed_formats()  # the guess depends on it: a `.wiki` name, for one
    if zipfile.is_zipfile(stream.stream) and _DocumentConversionInput(
        path_or_stream_iterator=[]
    )._guess_format(stream, allowed) not in allowed:
        raise ValueError("zip archive is not a single office document")


def _check_archive_size(data: bytes) -> None:
    """Refuse a zip whose entries are too large or hold too many XML elements. Anything that is
    not a zip passes."""
    if not zipfile.is_zipfile(io.BytesIO(data)):
        return
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if sum(entry.file_size for entry in archive.infolist()) > _MAX_ARCHIVE_BYTES:
            raise ParseLimitExceeded(f"office file is larger than {_MAX_ARCHIVE_BYTES} bytes uncompressed")
        if _too_many_elements(archive):
            raise ParseLimitExceeded(f"office file has more than {_MAX_XML_ELEMENTS} XML elements")


class _ElementCounter:
    """Parser target that counts start tags, builds nothing and aborts once over `limit`."""

    def __init__(self, limit: int):
        self.count, self._limit = 0, limit

    def start(self, *_: Any) -> None:
        self.count += 1
        if self.count > self._limit:
            raise ValueError("too many elements")

    def close(self) -> None:
        pass


def _count_with_expat(source: Any, counter: _ElementCounter) -> None:
    parser = expat.ParserCreate()
    parser.StartElementHandler = counter.start
    parser.ParseFile(source)


def _count_with_lxml(source: Any, counter: _ElementCounter) -> None:
    from lxml import etree

    # whole bytes (bounded by the size check): reading in chunks does not detect UTF-32
    etree.fromstring(source.read(), etree.XMLParser(target=counter, resolve_entities=False))


def _too_many_elements(archive: zipfile.ZipFile) -> bool:
    """Count elements in every entry, since parts can be named anything. The libraries read with
    expat or lxml, so what expat cannot read (UTF-32, say) is counted by lxml."""
    total = 0
    for entry in archive.infolist():
        most = 0
        for count in (_count_with_expat, _count_with_lxml):
            counter = _ElementCounter(_MAX_XML_ELEMENTS - total)
            try:
                with archive.open(entry) as source:
                    count(source, counter)
                parsed = True
            except Exception:  # noqa: BLE001 - not XML, broken, or over the limit
                parsed = False
            most = max(most, counter.count)
            if parsed:
                break
        total += most
        if total > _MAX_XML_ELEMENTS:
            return True
    return False


def _elements(source: Any):
    """Stream an XML part as (element, its ancestors), discarding each element after use."""
    parents: list[ElementTree.Element] = []
    for event, element in ElementTree.iterparse(source, ("start", "end")):
        if event == "start":
            parents.append(element)
            continue
        parents.pop()
        yield element, parents
        element.clear()
        if parents:  # or the emptied children pile up under the row or sheet
            del parents[-1][:]


def _comment_items(reader: Any, sheet_part: str, limit: int) -> int:
    """Comments and authors of a sheet: openpyxl loads each one whole and makes a cell for each
    commented reference, whatever the tag. Stops reading once over `limit`."""
    from openpyxl.packaging.relationship import get_dependents, get_rels_path
    from openpyxl.xml.constants import COMMENTS_NS

    rels_path = get_rels_path(sheet_part)
    if rels_path not in reader.valid_files:
        return 0
    total = 0
    try:
        for rel in get_dependents(reader.archive, rels_path).find(COMMENTS_NS):
            with reader.archive.open(rel.target) as source:
                for _, parents in _elements(source):
                    total += len(parents) == 2
                    if total > limit:
                        return total
    except MemoryError:
        raise
    except Exception:  # noqa: BLE001 - the parser's messages may quote comment text
        raise ValueError("cannot read the workbook") from None
    return total


def _sheet_cells(archive: zipfile.ZipFile, part: str, limit: int) -> int:
    """Cells a sheet costs: its row children (openpyxl makes a cell of each, whatever the tag),
    the cells its merged ranges cover, and its other listed items such as hyperlinks and data
    validations, which openpyxl also loads one object each. Stops reading once over `limit`."""
    from openpyxl.utils.cell import range_boundaries
    from openpyxl.worksheet._reader import WorkSheetParser

    class NoStrings:  # shared strings are not needed to find unreadable cells
        def __getitem__(self, index: int) -> str:
            return ""

    total = 0
    try:
        with archive.open(part) as source:
            for element, parents in _elements(source):
                if parents and parents[-1].tag == f"{_SHEET_NS}row":
                    total += 1
                elif element.tag == f"{_SHEET_NS}mergeCell":
                    min_col, min_row, max_col, max_row = range_boundaries(element.get("ref"))
                    total += (max_col - min_col + 1) * (max_row - min_row + 1)
                elif len(parents) == 2 and element.tag != f"{_SHEET_NS}row":
                    total += 1
                if total > limit:
                    break
        if total <= limit:  # safe to build rows now; docling's errors would quote a bad cell
            with archive.open(part) as source:
                for _ in WorkSheetParser(source, NoStrings(), data_only=True).parse():
                    pass
    except MemoryError:
        raise
    except Exception:  # noqa: BLE001 - the parser's messages may quote cell content
        raise ValueError("cannot read the workbook") from None
    return total


_COMMENT_META = re.compile(r"^\[(?:author|time): .*?\](?:: |$)", re.DOTALL)


def _page_of(item: Any) -> int | None:
    prov = getattr(item, "prov", None)
    return prov[0].page_no if prov else None


def _map_docling(doc: Any, blob: DocumentBlob) -> DocumentTree:
    """Walk a DoclingDocument in reading order and build a DocumentTree."""
    from docling_core.types.doc import ContentLayer, InlineGroup, ListGroup, TableItem

    builder = TreeBuilder(blob, title="")
    wanted = {ContentLayer.BODY, ContentLayer.NOTES}  # not furniture or hidden sheets
    items: list[str] = []  # list lines waiting to become one block
    items_page: int | None = None
    title_seen = False
    sheets: dict[str, tuple[int, bool]] = {}  # sheet name: (number, visible)

    def flush() -> None:
        if items:
            builder.add_block("list", "\n".join(items), items_page)
            items.clear()

    def text_of(node: Any) -> str:
        if isinstance(node, InlineGroup):  # one paragraph split into formatting runs
            return "".join(text_of(ref.resolve(doc)) for ref in node.children)
        # formulas that were not decoded keep their characters in `orig` only
        return getattr(node, "text", "") or getattr(node, "orig", "")

    def walk(node: Any, page: int | None, depth: int, in_slide: bool, in_comment: bool) -> None:
        nonlocal items_page, title_seen
        label = node.label.value
        if label == "sheet":  # docling numbers sheets by position, hidden ones included
            sheets[node.name] = (len(sheets) + 1, node.content_layer in wanted)
        if node.content_layer not in wanted:
            return
        page = _page_of(node) or page
        if label == "comment_section":
            in_comment = True
            # XLSX comments sit outside their sheet, whose name is only in the group name.
            sheet = node.name.removeprefix("comment-").rsplit("-", 1)[0]
            if sheet in sheets:
                page, visible = sheets[sheet]
                if not visible:
                    return
                if builder.current is None or builder.current.title != sheet:
                    flush()
                    builder.open_section(sheet, 1, page)
        children = [ref.resolve(doc) for ref in node.children]

        if label == "sheet" or (label == "chapter" and node.name.startswith("slide-")):
            flush()
            builder._tree.title = blob.filename
            if label == "sheet":
                title, number = node.name, next(filter(None, map(_page_of, children)), None)
                if number is None:  # empty sheet
                    return
            else:
                number, in_slide = int(node.name.removeprefix("slide-")) + 1, True
                heading = next((c for c in children if c.label.value == "title"), None)
                title = text_of(heading) if heading is not None else f"Slide {number}"
                children = [c for c in children if c is not heading]
            builder.open_section(title, 1, number)
            page = number
        elif label in ("title", "section_header") and not in_slide:
            flush()
            level = 1 if label == "title" else node.level + title_seen
            title_seen = title_seen or label == "title"
            builder.open_section(text_of(node).strip(), level, page)
        elif isinstance(node, TableItem):
            flush()
            rows = [[cell.text for cell in row] for row in node.data.grid]
            header, *body = [row for row in rows if any(row)] or [[]]
            # chunking never splits a table, so a large one becomes several complete tables
            for start in range(0, len(body) or 1, _TABLE_BLOCK_ROWS):
                part = [header, *body[start:start + _TABLE_BLOCK_ROWS]]
                builder.add_block("table", rows_to_markdown(part), page)
            # other children repeat the content of formatted cells
            children = [c for c in children if c.label.value in ("caption", "footnote")]
        elif label == "list_item":
            if items and page != items_page:
                flush()
            items_page = page
            inline = [c for c in children if isinstance(c, InlineGroup)]
            text = (text_of(node) + "".join(map(text_of, inline))).strip()
            if text:
                marker = node.marker or "-"
                items.append(f"{'  ' * depth}{marker} {text}")
            children = [c for c in children if not isinstance(c, InlineGroup)]
            depth += 1
        elif not isinstance(node, ListGroup) and (text := text_of(node).strip()):
            flush()
            if in_comment:  # without the "[author: name, time: ...]: " docling puts in front
                builder.add_block("other", _COMMENT_META.sub("", text), page)
            elif node.content_layer == ContentLayer.NOTES and in_slide:
                builder.add_block("other", f"Speaker notes: {text}", page)
            else:
                builder.add_block("paragraph", text, page)
            if isinstance(node, InlineGroup):
                return
        for child in children:
            walk(child, page, depth, in_slide, in_comment)

    walk(doc.body, None, 0, False, False)
    flush()
    return builder.build()


# ---------------------------------------------------------------- selection

_BY_EXT = {
    "md": "markdown", "markdown": "markdown", "txt": "markdown", "text": "markdown",
    "pptx": "pptx", "docx": "docx", "pdf": "docling", "xlsx": "docling",
}
_BY_MEDIA = {
    "text/markdown": "markdown", "text/plain": "markdown",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": "pptx",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/pdf": "docling",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "docling",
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
