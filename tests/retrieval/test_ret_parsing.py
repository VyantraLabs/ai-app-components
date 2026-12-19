import io
import re
import sys
import time
import zipfile
from types import SimpleNamespace as NS

import pytest
from conftest import blob, make_docx, make_pdf, make_pptx, make_xlsx

from aiplane.retrieval.parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    PptxParser,
    _check_workbook_size,
    _converter,
    _map_docling,
    parser_for,
)

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

MD = """Preamble line.

# Board Pack

<!-- page: 1 -->
Intro paragraph one.

Intro paragraph two.

## Finance
<!-- page: 2 -->
- item a
- item b

| Item | Amount |
| --- | --- |
| Cash | 10 |

Closing words.

### Details
Deep text.

## Risk
Risk text.
"""


def test_markdown_sections_blocks_pages_and_ids():
    tree = MarkdownParser().parse(blob(MD))
    ids = [s.section_id for s in tree.sections]
    assert ids == ["s0", "s1", "s2", "s3", "s4"]
    assert tree.sections[0].blocks[0].text == "Preamble line."
    board, finance, details, risk = tree.sections[1], tree.sections[2], tree.sections[3], tree.sections[4]
    assert board.heading_path == ["Board Pack"]
    assert finance.heading_path == ["Board Pack", "Finance"] and finance.level == 2
    assert details.heading_path == ["Board Pack", "Finance", "Details"]
    assert risk.heading_path == ["Board Pack", "Risk"]
    assert [b.block_id for b in board.blocks] == ["s1.b0", "s1.b1"]
    assert board.blocks[0].page == 1
    assert [b.kind for b in finance.blocks] == ["list", "table", "paragraph"]
    assert finance.blocks[1].page == 2
    assert (finance.page_start, finance.page_end) == (1, 2)  # heading was seen on page 1
    assert finance.blocks[1].text.splitlines()[2] == "| Cash | 10 |"
    assert "Preamble" not in tree.sections[1].text


def test_markdown_table_kept_whole_and_adjacent_to_paragraph():
    tree = MarkdownParser().parse(blob("# T\nbefore\n| a | b |\n| - | - |\n| 1 | 2 |\nafter\n"))
    kinds = [b.kind for b in tree.sections[0].blocks]
    assert kinds == ["paragraph", "table", "paragraph"]
    assert tree.sections[0].blocks[1].text.count("\n") == 2


def test_markdown_ids_stable_across_parses():
    a = MarkdownParser().parse(blob(MD)).model_dump()
    b = MarkdownParser().parse(blob(MD)).model_dump()
    assert a == b


def test_pptx_parser():
    data = make_pptx([
        {"title": "Welcome", "body": ["Hello"], "notes": "say hi"},
        {"title": "Numbers", "body": ["a", "b"], "table": [["k", "v"], ["x", "1"]]},
    ])
    tree = PptxParser().parse(blob("", filename="d.pptx").model_copy(update={"data": data}))
    assert [s.title for s in tree.sections] == ["Welcome", "Numbers"]
    assert [s.page_start for s in tree.sections] == [1, 2]
    s0, s1 = tree.sections
    assert s0.blocks[0].text == "Hello" and s0.blocks[0].page == 1
    assert s0.blocks[-1].kind == "other" and "say hi" in s0.blocks[-1].text
    assert s1.blocks[0].kind == "list"
    table = next(b for b in s1.blocks if b.kind == "table")
    assert table.text.startswith("| k | v |") and "| x | 1 |" in table.text
    assert s1.blocks[0].block_id == "s1.b0"


def test_docx_parser():
    tree = DocxParser().parse(blob("").model_copy(update={"data": make_docx(), "filename": "d.docx"}))
    titles = [(s.title, s.level) for s in tree.sections]
    assert titles == [("Board Pack", 1), ("Finance", 2), ("Risk", 2)]
    finance = tree.sections[1]
    assert finance.heading_path == ["Board Pack", "Finance"]
    assert [b.kind for b in finance.blocks] == ["paragraph", "list", "table"]
    assert finance.blocks[1].text == "- first point\n- second point"
    assert "| Cash | 10 |" in finance.blocks[2].text


def test_parser_for_selection():
    assert isinstance(parser_for("notes.md"), MarkdownParser)
    assert isinstance(parser_for("text/plain; charset=utf-8"), MarkdownParser)
    assert isinstance(parser_for("deck.PPTX"), PptxParser)
    assert isinstance(
        parser_for("application/vnd.openxmlformats-officedocument.wordprocessingml.document"), DocxParser
    )
    assert isinstance(parser_for("a.pdf"), DoclingParser)
    assert isinstance(parser_for("a.md", prefer_docling=True), DoclingParser)
    with pytest.raises(ValueError):
        parser_for("a.xyz")


def test_parser_for_xlsx():
    assert isinstance(parser_for("book.XLSX"), DoclingParser)
    assert isinstance(parser_for(XLSX), DoclingParser)


def test_docling_missing_raises_clear_import_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "docling.datamodel.base_models", None)
    with pytest.raises(ImportError, match="aiplane\\[parsing\\]"):
        DoclingParser().parse(blob("x", filename="a.pdf"))


# ---------------------------------------------------------------- real docling


def docling_parse(data: bytes, filename: str):
    pytest.importorskip("docling")
    source = blob("", filename=filename, media_type="application/octet-stream")
    return DoclingParser().parse(source.model_copy(update={"data": data}))


def blocks_of(section):
    return [(b.kind, b.text) for b in section.blocks]


def test_docling_docx_headings_lists_table_and_furniture():
    pytest.importorskip("docling")
    import docx

    d = docx.Document(io.BytesIO(make_docx()))
    d.sections[0].header.paragraphs[0].text = "RUNNING HEADER"
    d.add_heading("Appendix", level=3)
    mixed = d.add_paragraph("Plain ")
    mixed.add_run("bold").bold = True
    mixed.add_run(" tail.")
    item = d.add_paragraph(style="List Bullet")
    item.add_run("outer ")
    item.add_run("item").italic = True
    d.add_paragraph("inner item", style="List Bullet 2")
    d.add_paragraph("last item", style="List Bullet")
    table = d.add_table(rows=2, cols=1)
    table.cell(0, 0).text = "Notes"
    table.cell(1, 0).text = "first line"
    table.cell(1, 0).add_paragraph("cell bullet", style="List Bullet")
    out = io.BytesIO()
    d.save(out)

    tree = docling_parse(out.getvalue(), "d.docx")

    assert [(s.title, s.level) for s in tree.sections] == [
        ("Board Pack", 1), ("Finance", 2), ("Risk", 2), ("Appendix", 3),
    ]
    finance, appendix = tree.sections[1], tree.sections[3]
    assert finance.heading_path == ["Board Pack", "Finance"]
    assert blocks_of(finance) == [
        ("paragraph", "Revenue grew."),
        ("list", "- first point\n- second point"),
        ("table", "| Item | Amount |\n| --- | --- |\n| Cash | 10 |"),
    ]
    assert blocks_of(appendix) == [
        ("paragraph", "Plain bold tail."),
        ("list", "- outer item\n  - inner item\n- last item"),
        ("table", "| Notes |\n| --- |\n| first line cell bullet |"),  # cell content once only
    ]
    assert "RUNNING HEADER" not in "".join(s.text for s in tree.sections)


def test_docling_pptx_one_section_per_slide_with_notes():
    pytest.importorskip("docling")
    from pptx import Presentation

    data = make_pptx([
        {"title": "Welcome", "body": ["Hello"], "notes": "say hi"},
        {"title": "Numbers", "body": ["a", "b"], "table": [["k", "v"], ["x", "1"]]},
        {"title": "", "body": ["untitled body"]},
    ])
    prs = Presentation(io.BytesIO(data))
    group = prs.slides[1].shapes.add_group_shape()
    group.shapes.add_textbox(0, 0, 100000, 100000).text_frame.text = "grouped text"
    # before the title in shape order, which is also docling's reading order
    prs.slides[1].shapes._spTree.insert(2, group._element)
    out = io.BytesIO()
    prs.save(out)

    tree = docling_parse(out.getvalue(), "deck.pptx")

    assert tree.title == "deck.pptx"
    assert [(s.title, s.page_start, s.level) for s in tree.sections] == [
        ("Welcome", 1, 1), ("Numbers", 2, 1), ("Slide 3", 3, 1),
    ]
    welcome, numbers, untitled = tree.sections
    assert blocks_of(welcome) == [("list", "- Hello"), ("other", "Speaker notes: say hi")]
    assert [b.page for b in welcome.blocks] == [1, 1]
    assert blocks_of(numbers) == [
        ("paragraph", "grouped text"),
        ("list", "- a\n- b"),
        ("table", "| k | v |\n| --- | --- |\n| x | 1 |"),
    ]
    assert blocks_of(untitled) == [("list", "- untitled body")]


@pytest.mark.parametrize("filename", ["book.xlsx", "no-extension"])
def test_docling_xlsx_one_section_per_visible_sheet(filename):
    tree = docling_parse(make_xlsx(), filename)

    assert tree.title == filename
    assert [(s.title, s.page_start, s.heading_path) for s in tree.sections] == [
        ("Revenue", 1, ["Revenue"]), ("Notes", 2, ["Notes"]),
    ]
    assert blocks_of(tree.sections[0]) == [
        ("table", "| Code | Amount |\n| --- | --- |\n| 007 | 1.50 |\n| a\\|b | 5 |"),
        ("table", "| Region | Total |\n| --- | --- |\n| EU | 7 |"),
    ]
    assert "Just a note" in tree.sections[1].text
    assert "secret" not in "".join(s.text for s in tree.sections)


def test_docling_corrupt_file_raises():
    pytest.importorskip("docling")
    from docling.exceptions import ConversionError

    with pytest.raises(ConversionError):
        docling_parse(b"PK\x03\x04junk", "a.xlsx")


def test_docling_partial_conversion_raises(monkeypatch):
    pytest.importorskip("docling")
    from docling.datamodel.base_models import ConversionStatus
    from docling.document_converter import DocumentConverter

    partial = NS(status=ConversionStatus.PARTIAL_SUCCESS, document=None)
    fake = type("Partial", (), {
        "__init__": lambda self, **options: None,
        "convert": lambda self, source, **limits: partial,
    })
    monkeypatch.setattr("docling.document_converter.DocumentConverter", fake)
    assert DocumentConverter is not fake
    with pytest.raises(RuntimeError, match="partial_success"):
        docling_parse(b"%PDF-1.4", "a.pdf")


def workbook_bytes(fill) -> bytes:
    openpyxl = pytest.importorskip("openpyxl")
    book = openpyxl.Workbook()
    fill(book.active)
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()


@pytest.mark.parametrize("count", [3000, 3050])
def test_docling_large_table_is_split_with_the_header_repeated(count):
    def fill(sheet):
        sheet.append(["id", "name"])
        for i in range(count):
            sheet.append([i, f"SECRET{i}"])

    tree = docling_parse(workbook_bytes(fill), "big.xlsx")

    tables = [b.text.split("\n") for b in tree.sections[0].blocks]
    assert len(tables) == -(-count // 100)
    assert all(t[:2] == ["| id | name |", "| --- | --- |"] and len(t) <= 102 for t in tables)
    assert [row for t in tables for row in t[2:]] == [f"| {i} | SECRET{i} |" for i in range(count)]


def patch_sheets(data: bytes, merge: str = "") -> bytes:
    """Forge every declared <dimension>, and optionally add a merged range (openpyxl itself
    would create all of its cells while writing)."""
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(data)) as source, zipfile.ZipFile(out, "w") as target:
        for name in source.namelist():
            part = source.read(name)
            part = re.sub(rb'<dimension ref="[^"]*"', b'<dimension ref="A1"', part)
            if merge and name.startswith("xl/worksheets/"):
                xml = f'</sheetData><mergeCells count="1"><mergeCell ref="{merge}"/></mergeCells>'
                part = part.replace(b"</sheetData>", xml.encode())
            target.writestr(name, part)
    return out.getvalue()


def dense(sheet):
    for i in range(1001):
        sheet.append([f"SECRET{i}"] * 200)


def over_two_sheets(sheet):
    for target in (sheet, sheet.parent.create_sheet("Second")):
        for i in range(600):
            target.append([f"SECRET{i}"] * 200)


def huge_merge(sheet):
    sheet["A1"] = "SECRET"


@pytest.mark.parametrize("fill", [dense, over_two_sheets, huge_merge])
@pytest.mark.parametrize("filename", ["book.xlsx", "lies.pdf"])
def test_docling_oversized_workbook_is_rejected_before_conversion(fill, filename, monkeypatch):
    pytest.importorskip("docling")
    merge = "A2:XFD1048576" if fill is huge_merge else ""
    data = patch_sheets(workbook_bytes(fill), merge)
    monkeypatch.setattr("aiplane.retrieval.parsing._converter", lambda factory: pytest.fail("converted"))

    with pytest.raises(ValueError, match="200000 cells") as error:
        docling_parse(data, filename)
    assert "SECRET" not in str(error.value)


def flood(part: str, before: bytes, xml: bytes) -> bytes:
    """A commented one-cell workbook with 200,001 copies of `xml` put into `part`."""
    from openpyxl.comments import Comment

    def fill(sheet):
        sheet["A1"] = "SECRET"
        sheet["A1"].comment = Comment("SECRET", "a")

    data = workbook_bytes(fill)
    with zipfile.ZipFile(io.BytesIO(data)) as source:
        name = next(n for n in source.namelist() if re.fullmatch(part, n))
    return rewrite_part(data, name, lambda old: old.replace(before, xml * 200_001 + before))


@pytest.mark.parametrize(
    ("part", "before", "xml"),
    [
        (r"xl/comments/.*", b"</commentList>", b'<comment ref="A1" authorId="0"><text/></comment>'),
        (r"xl/comments/.*", b"</commentList>", b"<x/>"),  # openpyxl reads any child as a comment
        (r"xl/comments/.*", b"</authors>", b"<author/>"),
        (
            r"xl/worksheets/sheet1.xml",
            b"</worksheet>",
            b'<hyperlinks><hyperlink ref="A1" location="x"/></hyperlinks>',
        ),
        (
            r"xl/worksheets/sheet1.xml",
            b"</worksheet>",
            b'<dataValidations><dataValidation sqref="A1"/></dataValidations>',
        ),
    ],
)
def test_docling_flood_of_non_cell_items_is_rejected_before_loading(part, before, xml, monkeypatch):
    pytest.importorskip("docling")
    data = flood(part, before, xml)
    monkeypatch.setattr("aiplane.retrieval.parsing._converter", lambda factory: pytest.fail("converted"))

    with pytest.raises(ValueError, match="200000 cells") as error:
        docling_parse(data, "a.xlsx")
    assert "SECRET" not in str(error.value)


def test_docling_stray_far_cell_is_accepted_in_bounded_time():
    def fill(sheet):
        sheet["A1"], sheet["XFD1048576"] = "near", "far"

    data = workbook_bytes(fill)
    started = time.monotonic()
    tree = docling_parse(data, "a.xlsx")

    assert time.monotonic() - started < 30
    text = tree.sections[0].text
    assert "near" in text and "far" in text


def rewrite_part(data: bytes, part: str, change) -> bytes:
    """Replace one part of a zip (or add it) with `change(old bytes)`."""
    out = io.BytesIO()
    with (
        zipfile.ZipFile(io.BytesIO(data)) as source,
        zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as target,
    ):
        for name in source.namelist():
            if name != part:
                target.writestr(name, source.read(name))
        target.writestr(part, change(source.read(part) if part in source.namelist() else b""))
    return out.getvalue()


@pytest.mark.parametrize("tag", [b"<c/>", b"<x/>"])  # openpyxl makes a cell of any row child
def test_docling_giant_row_is_rejected_without_reading_it_whole(tag):
    # the row never closes, so only a reader that counts while streaming can reject it for size
    data = rewrite_part(
        workbook_bytes(lambda sheet: sheet.append([1])),
        "xl/worksheets/sheet1.xml",
        lambda xml: xml.split(b"<sheetData>")[0] + b"<sheetData><row>" + tag * 300_000 + b"<broken",
    )

    with pytest.raises(ValueError, match="200000 cells"):
        docling_parse(data, "a.xlsx")


def test_docling_oversized_comments_part_is_rejected_before_any_parsing(monkeypatch):
    openpyxl = pytest.importorskip("openpyxl")
    data = rewrite_part(
        workbook_bytes(lambda sheet: sheet.append([1])),
        "anything/at-all.bin",  # parts can be named anything
        lambda _: b" " * 50_000_000,
    )
    monkeypatch.setattr(
        openpyxl.reader.excel.ExcelReader, "read_manifest", lambda self: pytest.fail("parsed")
    )
    monkeypatch.setattr("aiplane.retrieval.parsing._converter", lambda factory: pytest.fail("converted"))

    with pytest.raises(ValueError, match="50000000 bytes"):
        docling_parse(data, "a.xlsx")


@pytest.mark.parametrize(
    ("part", "encoding"),
    [
        ("xl/comments/comment1.xml", "utf-8"),
        ("[Content_Types].xml", "utf-8"),
        ("xl/styles.xml", "utf-32"),  # lxml, and so openpyxl, reads it; expat does not
    ],
)
def test_workbook_with_too_many_xml_elements_is_rejected_before_loading(part, encoding, monkeypatch):
    from openpyxl.comments import Comment
    from openpyxl.reader.excel import ExcelReader

    def fill(sheet):
        sheet["A1"] = "SECRET"
        sheet["A1"].comment = Comment("SECRET", "a")

    def bomb(old: bytes) -> bytes:
        with zipfile.ZipFile(io.BytesIO(data)) as source:
            assert part in source.namelist()
        head, _, tail = old.decode().rpartition("</")
        return (head + "<r/>" * 1_000_001 + "</" + tail).encode(encoding)

    pytest.importorskip("openpyxl")
    data = workbook_bytes(fill)
    data = rewrite_part(data, part, bomb)
    monkeypatch.setattr(ExcelReader, "read_manifest", lambda self: pytest.fail("loaded"))

    with pytest.raises(ValueError, match="1000000 XML elements") as error:
        _check_workbook_size(data)
    assert "SECRET" not in str(error.value)


def test_cellxfs_flood_is_rejected_before_loading(monkeypatch):
    from openpyxl.reader.excel import ExcelReader

    data = rewrite_part(
        workbook_bytes(lambda sheet: sheet.append([1])),
        "xl/styles.xml",
        lambda old: old.replace(b"</cellXfs>", b"<xf/>" * 1_000_000 + b"</cellXfs>"),
    )
    monkeypatch.setattr(ExcelReader, "read_manifest", lambda self: pytest.fail("loaded"))

    with pytest.raises(ValueError, match="1000000 XML elements"):
        _check_workbook_size(data)


def test_workbook_near_the_cell_cap_passes():
    def fill(sheet):
        for i in range(999):
            sheet.append([f"text {i} {j}" if j % 2 else j for j in range(200)])

    _check_workbook_size(workbook_bytes(fill))


def element_flood(data: bytes, encoding: str = "utf-8") -> bytes:
    xml = "<a>" + "<r>SECRET</r>" + "<r/>" * 1_000_000 + "</a>"
    return rewrite_part(data, "anything/big.xml", lambda _: xml.encode(encoding))


def oversized(data: bytes) -> bytes:
    return rewrite_part(data, "media/big.bin", lambda _: b" " * 50_000_000)


def one_slide() -> bytes:
    return make_pptx([{"title": "T", "body": ["b"]}])


@pytest.mark.parametrize(
    ("bomb", "message"),
    [
        (element_flood, "1000000 XML elements"),
        (lambda data: element_flood(data, "utf-32"), "1000000 XML elements"),
        (oversized, "50000000 bytes uncompressed"),
    ],
    ids=["elements", "elements-utf32", "expansion"],
)
@pytest.mark.parametrize(
    ("parser", "make", "filename"),
    [
        (DocxParser, make_docx, "d.docx"),
        (PptxParser, one_slide, "d.pptx"),
        (DoclingParser, make_docx, "d.docx"),
        (DoclingParser, one_slide, "d.pptx"),
    ],
    ids=["docx", "pptx", "docling-docx", "docling-pptx"],
)
def test_oversized_document_or_deck_is_rejected_before_loading(
    parser, make, filename, bomb, message, monkeypatch
):
    pytest.importorskip("docling" if parser is DoclingParser else filename.rsplit(".")[-1])
    data = bomb(make())
    for target in ("docx.Document", "pptx.Presentation", "aiplane.retrieval.parsing._converter"):
        monkeypatch.setattr(target, lambda *_: pytest.fail("loaded"))

    with pytest.raises(ValueError, match=message) as error:
        parser().parse(blob("", filename=filename).model_copy(update={"data": data}))
    assert "SECRET" not in str(error.value)


def test_docling_unreadable_sheet_is_rejected_without_quoting_it():
    data = workbook_bytes(lambda sheet: sheet.append([12345]))
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(data)) as source, zipfile.ZipFile(out, "w") as target:
        for name in source.namelist():
            target.writestr(name, source.read(name).replace(b"12345", b"SECRET"))

    with pytest.raises(ValueError, match="cannot read the workbook") as error:
        docling_parse(out.getvalue(), "a.xlsx")
    assert "SECRET" not in str(error.value) and error.value.__suppress_context__


def test_docling_wide_merged_title_is_not_counted_as_a_huge_table():
    def fill(sheet):
        sheet["A1"] = "Title"
        for i in range(100):
            sheet.append(["k", i])

    data = patch_sheets(workbook_bytes(fill), "A1:XFD1")

    assert "| k | 99 |" in docling_parse(data, "a.xlsx").sections[0].text


def test_docling_xlsx_comments_carry_the_sheet_page_without_the_author():
    openpyxl = pytest.importorskip("openpyxl")
    from openpyxl.comments import Comment

    book = openpyxl.Workbook()
    book.active.title = "First"
    book.active.append(["a", "b"])
    for title, text in [("Second-half", "check this [sic]: now"), ("Hidden", "SECRET")]:
        sheet = book.create_sheet(title)
        sheet.append(["k", "v"])
        sheet["A1"].comment = Comment(text, "Jane [QA]")
    book["Hidden"].sheet_state = "hidden"
    out = io.BytesIO()
    book.save(out)

    tree = docling_parse(out.getvalue(), "a.xlsx")

    assert [s.title for s in tree.sections] == ["First", "Second-half"]
    note = tree.sections[1].blocks[-1]
    assert (note.kind, note.text, note.page) == ("other", "check this [sic]: now", 2)
    everything = "".join(s.text for s in tree.sections)
    assert "Jane" not in everything and "SECRET" not in everything


def test_docling_docx_comment_is_not_a_speaker_note():
    pytest.importorskip("docling")
    import docx

    document = docx.Document()
    paragraph = document.add_paragraph("Body text.")
    document.add_comment(paragraph.runs, text="please verify", author="Jane", initials="J")
    out = io.BytesIO()
    document.save(out)

    tree = docling_parse(out.getvalue(), "d.docx")

    assert blocks_of(tree.sections[0]) == [("paragraph", "Body text."), ("other", "please verify")]


def test_docling_refuses_formats_it_was_not_asked_for():
    pytest.importorskip("docling")
    from docling.exceptions import ConversionError

    with pytest.raises(ConversionError):
        docling_parse(b"<!DOCTYPE html><html><body>hi</body></html>", "a.html")


def test_docling_pdf_over_the_page_limit_raises(monkeypatch):
    pytest.importorskip("docling")
    from docling.exceptions import ConversionError

    monkeypatch.setattr("aiplane.retrieval.parsing._MAX_PAGES", 1)
    with pytest.raises(ConversionError):
        docling_parse(make_pdf(), "report.pdf")


def test_docling_pdf_pipeline_has_a_document_timeout():
    pytest.importorskip("docling")
    from docling.datamodel.base_models import InputFormat
    from docling.document_converter import DocumentConverter

    converter = _converter(DocumentConverter)

    assert converter.format_to_options[InputFormat.PDF].pipeline_options.document_timeout == 300


def test_docling_mapping_of_pdf_only_items():
    """Item kinds the PDF pipeline emits that the office samples above do not produce."""
    core = pytest.importorskip("docling_core.types.doc")
    doc = core.DoclingDocument(name="x")
    doc.add_text(
        label=core.DocItemLabel.PAGE_HEADER, text="noise", content_layer=core.ContentLayer.FURNITURE
    )
    doc.add_title("Report")
    doc.add_heading("Figures", level=1)
    doc.add_text(label=core.DocItemLabel.FORMULA, text="", orig="E = mc^2")
    picture = doc.add_picture()
    doc.add_text(label=core.DocItemLabel.TEXT, text="text inside a figure", parent=picture)
    cell = core.TableCell(
        text="Intro 3", start_row_offset_idx=0, end_row_offset_idx=1,
        start_col_offset_idx=0, end_col_offset_idx=1,
    )
    toc = doc.add_table(
        data=core.TableData(num_rows=1, num_cols=1, table_cells=[cell]),
        label=core.DocItemLabel.DOCUMENT_INDEX,
    )
    caption = doc.add_text(label=core.DocItemLabel.CAPTION, text="Table 1: contents", parent=toc)
    toc.captions.append(caption.get_ref())

    tree = _map_docling(doc, blob("", filename="a.pdf"))

    assert [(s.title, s.level) for s in tree.sections] == [("Report", 1), ("Figures", 2)]
    assert blocks_of(tree.sections[1]) == [
        ("paragraph", "E = mc^2"),
        ("paragraph", "text inside a figure"),
        ("table", "| Intro 3 |\n| --- |"),
        ("paragraph", "Table 1: contents"),
    ]


@pytest.mark.integration
def test_docling_pdf_sections_table_and_page_anchors():
    pytest.importorskip("docling")
    from huggingface_hub.errors import LocalEntryNotFoundError

    try:
        tree = docling_parse(make_pdf(), "report.pdf")
    except LocalEntryNotFoundError:
        pytest.skip("docling layout/table models are not cached and cannot be downloaded")

    # docling's layout model gives every PDF heading level 1
    assert [(s.title, s.level, s.page_start) for s in tree.sections] == [
        ("Quarterly Board Report", 1, 1), ("1. Finance", 1, 1), ("2. Risk", 1, 2),
    ]
    finance, risk = tree.sections[1], tree.sections[2]
    assert [b.kind for b in finance.blocks] == ["paragraph", "list", "table", "paragraph"]
    assert finance.blocks[0].text.startswith("Revenue grew strongly")
    assert finance.blocks[1].text == (
        "- first bullet point about revenue\n- second bullet point about costs"
    )
    assert finance.blocks[2].text == (
        "| Item | Amount | Change |\n| --- | --- | --- |\n| Cash | 1.50 | 007 |\n| Debt | 200 | -3 |"
    )
    assert finance.blocks[3].text.startswith("Table 1:")
    assert {b.page for b in finance.blocks} == {1} and {b.page for b in risk.blocks} == {2}
    everything = "".join(s.text for s in tree.sections)
    assert "ACME Confidential" not in everything and "of 2" not in everything


@pytest.mark.parametrize(
    ("prefix", "extra", "filename"),
    [
        (b"", {}, "SECRET"),
        (b"", {"[Content_Types].xml": "<Types/>"}, "SECRET"),
        # docling guesses MediaWiki from the name only when that format is allowed
        (b"", {}, "SECRET.wiki"),
        (b"", {}, "SECRET.WIKITEXT"),
        # zipfile reads past a leading signature that hides the zip from docling's type sniffing
        (b"Rar!\x1a\x07\x00" + bytes(64), {"word/document.xml": "<a/>"}, "SECRET"),
    ],
    ids=["plain", "content-types", "wiki", "wikitext", "disguised"],
)
def test_docling_refuses_a_zip_it_would_unpack(prefix, extra, filename, monkeypatch):
    pytest.importorskip("docling")
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        for name, part in {"inner.docx": make_docx(), **extra}.items():
            archive.writestr(name, part)
    monkeypatch.setattr("aiplane.retrieval.parsing._converter", lambda factory: pytest.fail("converted"))

    with pytest.raises(ValueError, match="not a single office document") as error:
        docling_parse(prefix + out.getvalue(), filename)
    assert "SECRET" not in str(error.value) and "inner" not in str(error.value)
