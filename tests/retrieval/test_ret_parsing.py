from types import SimpleNamespace as NS

import pytest
from conftest import blob, make_docx, make_pptx

from aiplane.retrieval.parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    PptxParser,
    _map_docling,
    parser_for,
)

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


def test_docling_missing_raises_clear_import_error():
    try:
        import docling  # noqa: F401
    except ImportError:
        with pytest.raises(ImportError, match="aiplane\\[parsing\\]"):
            DoclingParser().parse(blob("x", filename="a.pdf"))
    else:
        pytest.skip("docling installed")


def test_docling_mapping_against_stub_of_documented_shape():
    """Exercises our mapping only; says nothing about real docling behaviour (UNVERIFIED)."""
    def item(label, text="", page=1, **kw):
        return NS(label=NS(value=label), text=text, prov=[NS(page_no=page)], **kw)

    table = item("table", page=2)
    table.export_to_markdown = lambda doc=None: "| a |\n| - |\n| 1 |"
    doc = NS(iterate_items=lambda: iter([
        (item("title", "Report"), 0),
        (item("page_header", "noise"), 0),
        (item("section_header", "Finance", level=1), 1),
        (item("text", "Revenue up."), 1),
        (item("list_item", "point", marker="-"), 1),
        (table, 1),
        (item("section_header", "Sub", page=3, level=2), 1),
        (item("text", "deep", page=3), 2),
    ]))
    tree = _map_docling(doc, blob("", filename="a.pdf"))
    assert [s.title for s in tree.sections] == ["Report", "Finance", "Sub"]
    assert tree.sections[2].heading_path == ["Report", "Finance", "Sub"]
    fin = tree.sections[1]
    assert [b.kind for b in fin.blocks] == ["paragraph", "list", "table"]
    assert fin.blocks[2].page == 2 and fin.blocks[2].text.startswith("| a |")
    assert tree.sections[2].blocks[0].page == 3
