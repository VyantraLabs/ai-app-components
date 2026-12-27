from ret_helpers import blob

from aiplane.retrieval.outline import outline
from aiplane.retrieval.parsing import MarkdownParser


def tree_of(md: str):
    return MarkdownParser().parse(blob(md))


def test_outline_fields():
    t = tree_of("# A\n<!-- page: 3 -->\ntext\n## B\nmore")
    assert outline(t) == [
        {"section_id": "s0", "title": "A", "level": 1, "page_start": 3, "heading_path": ["A"]},
        {"section_id": "s1", "title": "B", "level": 2, "page_start": 3, "heading_path": ["A", "B"]},
    ]
