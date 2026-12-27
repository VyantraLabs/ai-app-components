from ret_helpers import blob

from aiplane.retrieval.chunking import chunk_tree
from aiplane.retrieval.parsing import MarkdownParser

DOC = """# Pack
<!-- page: 1 -->
Intro one.

Intro two.

## Finance
<!-- page: 2 -->
Revenue grew strongly. """ + "Costs fell. " * 10 + """

| Item | Amount |
| --- | --- |
| Cash | 10 |
| Debt | 20 |

After the table.

## Risk
Short risk text.
"""


def chunks(md=DOC, **kw):
    return chunk_tree(MarkdownParser().parse(blob(md)), **kw)


def test_no_chunk_crosses_sections_and_ids_are_stable():
    cs = chunks(max_chars=200)
    tree = MarkdownParser().parse(blob(DOC))
    for c in cs:
        section = next(s for s in tree.sections if s.section_id == c.section_id)
        assert set(c.block_ids) <= {b.block_id for b in section.blocks}
        assert c.chunk_id.startswith(f"d1:{c.section_id}:")
        assert c.heading_path == section.heading_path
    per_section: dict[str, list[str]] = {}
    for c in cs:
        per_section.setdefault(c.section_id, []).append(c.chunk_id)
    for sid, ids in per_section.items():
        assert ids == [f"d1:{sid}:{n}" for n in range(len(ids))]
    assert [c.chunk_id for c in cs] == [c.chunk_id for c in chunks(max_chars=200)]


def test_table_is_never_split_even_when_oversize():
    cs = chunks(max_chars=40)
    tables = [c for c in cs if "| Item | Amount |" in c.text]
    assert len(tables) == 1
    t = tables[0]
    assert "| Cash | 10 |" in t.text and "| Debt | 20 |" in t.text
    assert len(t.text) > 40
    assert t.text == (
        "Pack > Finance\n| Item | Amount |\n| --- | --- |\n| Cash | 10 |\n| Debt | 20 |"
    )
    assert t.block_ids == ["s1.b1"] and t.page == 2


def test_heading_prefix_and_page_and_grouping():
    cs = chunks()
    first = cs[0]
    assert first.text == "Pack\nIntro one.\n\nIntro two."
    assert first.page == 1 and first.block_ids == ["s0.b0", "s0.b1"]
    assert [c.text.split("\n")[0] for c in cs if c.section_id == "s1"] == ["Pack > Finance"] * 3
    assert cs[-1].text.startswith("Pack > Risk\n")


def test_oversize_paragraph_is_split_within_limit():
    cs = chunks("# T\n" + "Sentence number one is here. " * 100, max_chars=300)
    assert len(cs) > 5 and all(len(c.text) <= 300 for c in cs)
    assert all(c.block_ids == ["s0.b0"] for c in cs)


def test_overlap_blocks_repeat_trailing_blocks():
    md = "# T\n" + "\n\n".join(f"para {i} " + "x" * 80 for i in range(6))
    plain = chunks(md, max_chars=200)
    over = chunks(md, max_chars=200, overlap_blocks=1)
    assert len(over) >= len(plain)
    assert over[1].block_ids[0] == over[0].block_ids[-1]
    assert all(len(c.text) <= 200 for c in over)
    assert over[-1].block_ids[-1] == "s0.b5"
    assert len({c.chunk_id for c in over}) == len(over)


def test_hash_stable_and_sensitive_to_tenant_doc_and_text():
    a = chunks()
    assert [c.content_hash for c in a] == [c.content_hash for c in chunks()]
    other_doc = chunk_tree(MarkdownParser().parse(blob(DOC, doc_id="d2")))
    other_tenant = chunk_tree(MarkdownParser().parse(blob(DOC, tenant="t2")))
    assert a[0].content_hash != other_doc[0].content_hash
    assert a[0].content_hash != other_tenant[0].content_hash
    edited = chunks(DOC.replace("Intro one", "Intro uno"))
    assert edited[0].content_hash != a[0].content_hash and edited[-1].content_hash == a[-1].content_hash


def test_metadata_carried():
    cs = chunks(collection_id="c9", acl_principals=["g2", "g1", "g1"])
    assert all(c.collection_id == "c9" and c.acl_principals == ["g1", "g2"] for c in cs)
    assert all(c.tenant_id == "t1" and c.doc_id == "d1" for c in cs)


def test_title_only_sections_make_no_chunks():
    cs = chunks("# A\n## B\ntext\n")
    assert [c.section_id for c in cs] == ["s1"]
