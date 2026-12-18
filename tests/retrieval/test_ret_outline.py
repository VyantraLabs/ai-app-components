from conftest import blob, make_pptx

from aiplane.retrieval.outline import detect_agenda, outline
from aiplane.retrieval.parsing import MarkdownParser, PptxParser


def tree_of(md: str):
    return MarkdownParser().parse(blob(md))


def test_outline_fields():
    t = tree_of("# A\n<!-- page: 3 -->\ntext\n## B\nmore")
    assert outline(t) == [
        {"section_id": "s0", "title": "A", "level": 1, "page_start": 3, "heading_path": ["A"]},
        {"section_id": "s1", "title": "B", "level": 2, "page_start": 3, "heading_path": ["A", "B"]},
    ]


def test_numbered_list_with_pages_and_presenters():
    t = tree_of(
        "# Pack\n## Agenda\n<!-- page: 2 -->\n"
        "1. Opening and apologies\n"
        "2. Financial update - J. Smith\n"
        "3. Risk review .... 14\n"
        "4. Strategy by Maria Garcia\t22\n"
        "5. Review of Q3 2024\n"
    )
    got = detect_agenda(t)
    assert got is not None and got.section_id == "s1"
    titles = [(i.title, i.page, i.presenter) for i in got.items]
    assert titles == [
        ("Opening and apologies", None, None),
        ("Financial update", None, "J. Smith"),
        ("Risk review", 14, None),
        ("Strategy", 22, "Maria Garcia"),
        ("Review of Q3 2024", None, None),
    ]
    assert got.items[0].citation.block_id == "s1.b0" and got.items[0].citation.page == 2
    assert got.citation.section_id == "s1"


def test_bullets_and_multilingual_title():
    got = detect_agenda(tree_of("## Ordre du jour\n- Ouverture\n- Comptes\n"))
    assert got and [i.title for i in got.items] == ["Ouverture", "Comptes"]
    got = detect_agenda(tree_of("## جدول الأعمال\n- افتتاح\n- الحسابات\n"))
    assert got and len(got.items) == 2


def test_table_with_presenter_column():
    t = tree_of(
        "## Order of Business\n\n| # | Topic | Presenter | Page |\n| --- | --- | --- | --- |\n"
        "| 1 | Minutes | Chair | 3 |\n| 2 | Audit report | A. Khan | 9 |\n"
    )
    got = detect_agenda(t)
    assert got
    assert [(i.title, i.presenter, i.page) for i in got.items] == [
        ("Minutes", "Chair", 3), ("Audit report", "A. Khan", 9)
    ]
    assert got.items[0].citation.block_id == "s0.b0"


def test_contents_slide_in_pptx():
    data = make_pptx([
        {"title": "Welcome", "body": ["hello"]},
        {"title": "Contents", "body": ["Market overview", "Financials", "Outlook"]},
    ])
    tree = PptxParser().parse(blob("", filename="d.pptx").model_copy(update={"data": data}))
    got = detect_agenda(tree)
    assert got and got.section_title == "Contents"
    assert [i.title for i in got.items] == ["Market overview", "Financials", "Outlook"]
    assert got.items[0].citation.page == 2


def test_negatives():
    assert detect_agenda(tree_of("# Doc\n## Overview\n1. a\n2. b\n")) is None  # list, wrong title
    prose = "## Agenda\nThis section explains how the agenda is set by the secretary and reviewed."
    assert detect_agenda(tree_of(prose)) is None  # right title, no list
    assert detect_agenda(tree_of("## Agenda\n- only one item\n")) is None  # too few
    mixed = "## Agenda\n- a\n- b\n\n" + "Long prose line. " * 3 + "\n\n" + "more prose here\n" * 4
    assert detect_agenda(tree_of(mixed)) is None  # list is a minority of content
    long_title = "## Contents of the annual report for the board of directors\n- a\n- b\n"
    assert detect_agenda(tree_of(long_title)) is None
    assert detect_agenda(tree_of("## Agenda\n\n| a | b |\n| - | - |\n| 1 | 2 |\n")) is None  # one row
