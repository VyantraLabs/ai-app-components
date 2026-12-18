import pytest

from aiplane.core.models import ModelSpec
from aiplane.ctxbuild import ContextBuilder, ContextOverflow, Slot, TokenCounter


class WordCounter(TokenCounter):
    """One token per whitespace word: makes budget maths exact in tests."""

    def __init__(self, model):
        self.model = model
        self.exact = True

    def count(self, text):
        return len(text.split())


def builder(window=200, out=20, margin=0.0):
    m = ModelSpec(name="m", context_window=window, max_output_tokens=out)
    return ContextBuilder(m, safety_margin=margin, counter=WordCounter(m))


def words(n, tag="w"):
    return " ".join(f"{tag}{i}" for i in range(n))


def test_budget_formula():
    m = ModelSpec(name="m", context_window=1000, max_output_tokens=100)
    assert ContextBuilder(m, safety_margin=0.1).budget == 800
    assert ContextBuilder(m).budget == int(1000 * 0.95) - 100


def test_everything_fits_layout_and_accounting():
    b = builder()
    slots = [
        Slot("a", 2, "alpha beta", header="A:"),
        Slot("b", 1, ["one", "two three"], header="B:"),
    ]
    out = b.build("sys prompt", "do task", slots)
    assert out.messages[0].role == "system" and out.messages[0].content == "sys prompt"
    # slots in input order, task last
    assert out.messages[1].content == "A:\nalpha beta\n\nB:\none\n\ntwo three\n\ndo task"
    assert out.kept_items == {"a": [0], "b": [0, 1]}
    assert out.dropped == {"a": 0, "b": 0}
    assert out.budget == b.budget == 180
    assert out.max_output_tokens == 20
    assert out.prompt_tokens <= out.budget
    assert out.prompt_tokens == 2 + 9 + 11  # system words + user words + framing (4+4+3)


def test_max_output_tokens_override():
    out = builder().build("s", "t", [], max_output_tokens=50)
    assert out.max_output_tokens == 50 and out.budget == 150


def test_priority_order_and_ties():
    b = builder(window=60, out=0)
    slots = [
        Slot("low", 5, words(30, "l"), trim="none"),
        Slot("high", 1, words(30, "h"), trim="none"),
    ]
    out = b.build("s", "t", slots)
    assert out.kept_items["high"] == [0] and out.kept_items["low"] == []
    assert out.dropped["low"] == 1 and out.slot_tokens["low"] == 0
    assert "l0" not in out.messages[1].content

    tie = [Slot("first", 1, words(30, "f"), trim="none"), Slot("second", 1, words(30, "s"), trim="none")]
    out = b.build("s", "t", tie)
    assert out.kept_items["first"] == [0] and out.kept_items["second"] == []


def test_drop_last_drops_trailing_items():
    b = builder(window=60, out=0)
    items = [words(10, f"i{n}_") for n in range(6)]
    out = b.build("s", "t", [Slot("ev", 1, items)])
    kept = out.kept_items["ev"]
    assert kept == list(range(len(kept))) and 0 < len(kept) < 6
    assert out.dropped["ev"] == 6 - len(kept)
    assert out.prompt_tokens <= out.budget


def test_truncate_tail_and_head_on_text():
    b = builder(window=60, out=0)
    text = words(100)
    tail = b.build("s", "t", [Slot("x", 1, text, trim="truncate_tail")])
    head = b.build("s", "t", [Slot("x", 1, text, trim="truncate_head")])
    assert "w0" in tail.messages[1].content and "w99" not in tail.messages[1].content
    assert "w99" in head.messages[1].content and "w0 " not in head.messages[1].content
    assert tail.dropped["x"] > 0 and head.dropped["x"] > 0
    assert tail.prompt_tokens <= tail.budget and head.prompt_tokens <= head.budget


def test_truncate_head_on_list_keeps_end():
    b = builder(window=60, out=0)
    items = [words(10, f"s{n}_") for n in range(8)]
    out = b.build("s", "t", [Slot("tr", 1, items, trim="truncate_head")])
    kept = out.kept_items["tr"]
    assert kept[-1] == 7 and kept == sorted(kept) and len(kept) < 8
    assert kept == list(range(8 - len(kept), 8))


def test_none_policy_is_all_or_nothing():
    b = builder(window=60, out=0)
    out = b.build("s", "t", [Slot("x", 1, [words(20), words(20), words(20)], trim="none")])
    assert out.kept_items["x"] == [] and out.dropped["x"] == 3


def test_fallback_tier_used_before_trimming():
    b = builder(window=60, out=0)
    s = Slot("doc", 1, words(100, "full"), fallback=words(10, "sum"), trim="none")
    out = b.build("s", "t", [s])
    assert "sum0" in out.messages[1].content and "full0" not in out.messages[1].content
    assert out.kept_items["doc"] == [0] and out.dropped["doc"] == 0


def test_fallback_then_trim_when_fallback_too_big():
    b = builder(window=60, out=0)
    s = Slot("doc", 1, words(200, "full"), fallback=words(80, "sum"), trim="truncate_tail")
    out = b.build("s", "t", [s])
    assert "sum0" in out.messages[1].content and "sum79" not in out.messages[1].content
    assert out.dropped["doc"] > 0


def test_primary_preferred_when_it_fits():
    out = builder().build("s", "t", [Slot("d", 1, "full text", fallback="short")])
    assert "full text" in out.messages[1].content


def test_max_tokens_cap():
    b = builder(window=500, out=0)
    out = b.build("s", "t", [Slot("ev", 1, [words(10, f"i{n}_") for n in range(10)], max_tokens=35)])
    assert out.slot_tokens["ev"] <= 35 and 0 < len(out.kept_items["ev"]) < 10


def test_overflow_when_system_and_task_too_big():
    b = builder(window=30, out=0)
    with pytest.raises(ContextOverflow):
        b.build(words(25), words(25), [])


def test_remaining_budget_shared_by_priority():
    b = builder(window=80, out=0)
    big = Slot("big", 1, [words(30), words(30)])
    small = Slot("small", 2, [words(10)])
    out = b.build("s", "t", [small, big])
    assert out.kept_items["big"] == [0, 1] or out.kept_items["big"] == [0]
    assert out.prompt_tokens <= 80


def test_determinism_byte_identical():
    b = builder(window=80, out=0)
    slots = lambda: [Slot("b", 2, [words(10, "b")] * 5), Slot("a", 1, [words(10, "a")] * 5)]
    one, two = b.build("sys", "task", slots()), b.build("sys", "task", slots())
    assert one.messages == two.messages
    assert [m.content.encode() for m in one.messages] == [m.content.encode() for m in two.messages]


def test_layout_independent_of_priority():
    b = builder()
    s1 = [Slot("a", 1, "aaa"), Slot("b", 2, "bbb")]
    s2 = [Slot("a", 9, "aaa"), Slot("b", 1, "bbb")]
    assert b.build("s", "t", s1).messages == b.build("s", "t", s2).messages


def test_empty_slots_and_duplicate_names():
    out = builder().build("s", "t", [Slot("e", 1, []), Slot("f", 1, "")])
    assert out.messages[1].content == "t" and out.kept_items == {"e": [], "f": []}
    with pytest.raises(ValueError):
        builder().build("s", "t", [Slot("a", 1, "x"), Slot("a", 2, "y")])


def test_non_additive_tokenizer_still_fits():
    """A tokenizer where joins cost extra tokens must trigger the retry loop, not overflow."""

    class Quirky(WordCounter):
        def count(self, text):
            return len(text.split()) + text.count("\n")

    m = ModelSpec(name="m", context_window=80, max_output_tokens=0)
    b = ContextBuilder(m, safety_margin=0.0, counter=Quirky(m))
    out = b.build("s", "t", [Slot("ev", 1, [words(5, f"i{n}_") for n in range(30)], header="Evidence:")])
    assert out.prompt_tokens <= 80 and out.kept_items["ev"]
    assert Quirky(m).count(out.messages[0].content) + Quirky(m).count(out.messages[1].content) + 11 == out.prompt_tokens


def test_real_estimate_counter_end_to_end():
    m = ModelSpec(name="m", context_window=500, max_output_tokens=50)
    b = ContextBuilder(m)
    out = b.build("system", "task", [Slot("ev", 1, ["x" * 300] * 10)])
    assert out.prompt_tokens <= b.budget
