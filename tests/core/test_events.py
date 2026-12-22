import random
import string

import pytest

from aiplane.core.events import channel, job_subject, session_subject, user_channel

HOSTILE = ["a.b", "a:b", "*", ">", "#", "a b", "%2E", "~x", "é", "x" * 300, "~" + "a" * 32, "~", "a\nb", "\x00"]
SAFE = ["u1", "user@example", "a%b", "123e4567-e89b-12d3-a456-426614174000"]
RESERVED = set(" .:*>#")


def _rand(rng: random.Random) -> str:
    pool = rng.choice([string.printable, string.ascii_letters + ".:*>#~ ", "".join(map(chr, range(0x80, 0x3000)))])
    return "".join(rng.choice(pool) for _ in range(rng.randint(1, 120)))


def _part(name: str) -> str:
    return user_channel("t", name).split(".user.", 1)[1]


def test_safe_ids_are_unchanged():
    for s in SAFE:
        assert _part(s) == s and channel("durable", s, s, s) == f"durable:{s}.{s}.{s}"


def test_hostile_and_random_ids_give_clean_distinct_parts():
    rng = random.Random(42)
    inputs = list(dict.fromkeys(HOSTILE + [_rand(rng) for _ in range(10000)]))
    out = {}
    for s in inputs:
        part = _part(s)
        assert 1 <= len(part) <= 80 and part.isascii() and part.isprintable()
        assert not RESERVED & set(part)
        assert part not in out, "collision"
        out[part] = s
    assert len(out) == len(inputs)


def test_unsafe_part_is_tilde_plus_32_base32():
    p = _part("a.b")
    assert p.startswith("~") and len(p) == 33 and p[1:] == p[1:].lower()


def test_every_name_builder_encodes_every_part():
    bad = "a.b"
    assert job_subject(bad, bad, bad).count(".") == 4
    assert channel("durable", bad, bad, bad).count(".") == 2
    assert user_channel(bad, bad).count(".") == 2
    assert session_subject(bad, bad, bad).count(".") == 4


def test_a_part_starting_with_tilde_is_always_rehashed():
    enc = _part("a.b")
    assert _part(enc) != enc  # without the `~` check an encoded part would pass through unchanged


def test_length_limit_is_80():
    assert _part("x" * 80) == "x" * 80
    assert _part("x" * 81).startswith("~")


def test_worst_case_names_fit_255():
    worst = "é" * 300
    assert len(channel("ephemeral", worst, worst, worst)) <= 255
    assert len(user_channel(worst, worst)) <= 255


@pytest.mark.parametrize("fn", [
    lambda s: user_channel("t", s), lambda s: user_channel(s, "u"), lambda s: channel("durable", "t", s),
    lambda s: job_subject("t", "j", s), lambda s: session_subject("t", s, "k"),
])
def test_empty_id_is_refused_without_naming_it(fn):
    with pytest.raises(ValueError) as exc:
        fn("")
    assert "''" not in str(exc.value)
