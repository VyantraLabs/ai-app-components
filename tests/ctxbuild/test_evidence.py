from aiplane.core.models import Citation, ModelSpec, Passage
from aiplane.ctxbuild import (
    ContextBuilder,
    evidence_slot,
    extract_citation_ids,
    verify_citations,
)


def passage(n, text="body", page=None, path=None, parent=None):
    return Passage(
        chunk_id=f"c{n}", text=text, score=1.0 / n, parent_text=parent,
        citation=Citation(doc_id=f"d{n}", page=page, heading_path=path or []),
    )


def test_labelling_and_map():
    slot, ids = evidence_slot(
        [passage(1, "first", 3, ["Finance", "Budget"]), passage(2, "second"), passage(3, "third", 9)]
    )
    assert slot.content[0] == "[E1] (Finance > Budget, p.3)\nfirst"
    assert slot.content[1] == "[E2]\nsecond"
    assert slot.content[2] == "[E3] (p.9)\nthird"
    assert slot.name == "evidence" and slot.priority == 2 and slot.trim == "drop_last"
    assert list(ids) == ["E1", "E2", "E3"] and ids["E3"].doc_id == "d3"


def test_use_parent_and_options():
    slot, _ = evidence_slot([passage(1, "child", parent="the whole parent"), passage(2, "c2")],
                            priority=1, max_tokens=500, use_parent=True)
    assert "the whole parent" in slot.content[0] and "c2" in slot.content[1]
    assert slot.priority == 1 and slot.max_tokens == 500


def test_extract_ids():
    assert extract_citation_ids("See [E2], [E1, E2] and [E10]. Also E1.") == ["E2", "E1", "E10"]
    assert extract_citation_ids("no ids; PE12 and E3x don't count, MyE4 neither") == []
    assert extract_citation_ids("[E1][E3]") == ["E1", "E3"]


def test_verify_basic_and_unknown():
    _, ids = evidence_slot([passage(1), passage(2)])
    valid, invalid = verify_citations(["E1", "E9", "E2"], ids)
    assert [c.doc_id for c in valid] == ["d1", "d2"] and invalid == ["E9"]


def test_verify_with_dropped_passages_end_to_end():
    passages = [passage(n, "word " * 30) for n in range(1, 9)]
    slot, ids = evidence_slot(passages)
    m = ModelSpec(name="m", context_window=200, max_output_tokens=0)
    built = ContextBuilder(m, safety_margin=0.0).build("sys", "task", [slot])
    kept = built.kept_items["evidence"]
    assert 0 < len(kept) < 8
    last_kept, first_dropped = f"E{len(kept)}", f"E{len(kept) + 1}"
    valid, invalid = verify_citations([last_kept, first_dropped], ids, kept)
    assert len(valid) == 1 and invalid == [first_dropped]
    assert f"[{first_dropped}]" not in built.messages[1].content
