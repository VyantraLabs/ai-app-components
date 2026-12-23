import random
import string

import pytest

from aiplane.core.events import (
    audit_subject,
    channel,
    encode_id,
    job_subject,
    session_subject,
    subject_parts,
    user_channel,
)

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
        assert _part(s) == s and channel("durable", s, s, s) == f"durable:{s}.session.{s}.{s}"


def test_hostile_and_random_ids_give_clean_distinct_parts():
    rng = random.Random(42)
    inputs = list(dict.fromkeys(HOSTILE + [_rand(rng) for _ in range(10000)]))
    out = {}
    for s in inputs:
        part = _part(s)
        assert 1 <= len(part) <= 78 and part.isascii() and part.isprintable()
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
    assert channel("durable", bad, bad, bad).count(".") == 3
    assert user_channel(bad, bad).count(".") == 2
    assert session_subject(bad, bad, bad).count(".") == 4


def test_a_part_starting_with_tilde_is_always_rehashed():
    enc = _part("a.b")
    assert _part(enc) != enc  # without the `~` check an encoded part would pass through unchanged


def test_length_limit_is_78():
    assert _part("x" * 78) == "x" * 78
    assert _part("x" * 79).startswith("~")


def _every_name(x: str) -> list[str]:
    return [
        channel("ephemeral", x, x, x), channel("ephemeral", x, x), channel("durable", x, x, x), channel("durable", x, x),
        user_channel(x, x), session_subject(x, x, x), job_subject(x, x, x), audit_subject(x, x),
    ]


def test_worst_case_names_fit_255():
    for x in ["x" * 78, "x" * 79, "é" * 300]:
        assert all(len(n) <= 255 for n in _every_name(x))
    assert len(channel("ephemeral", "x" * 78, "x" * 78, "x" * 78)) == 254


def test_channel_namespace_is_closed():
    with pytest.raises(ValueError):
        channel("other", "t", "s")


def test_empty_suffix_is_refused_but_none_is_fine():
    with pytest.raises(ValueError):
        channel("durable", "t", "s", "")
    assert channel("durable", "t", "s", None) == "durable:t.session.s"


def test_subject_parts_reads_only_the_fixed_positions():
    assert subject_parts(job_subject("a.b", "j", "k")) == (encode_id("a.b"), "job")
    assert subject_parts("ai.t.session.job.transcript") == ("t", "session")
    assert subject_parts("ai.job.audit.connector") == ("job", "audit")
    assert subject_parts("x.t.job.j.k") is None and subject_parts("ai.t") is None


@pytest.mark.parametrize("fn", [
    lambda s: user_channel("t", s), lambda s: user_channel(s, "u"), lambda s: channel("durable", "t", s),
    lambda s: job_subject("t", "j", s), lambda s: session_subject("t", s, "k"),
])
def test_empty_id_is_refused_without_naming_it(fn):
    with pytest.raises(ValueError) as exc:
        fn("")
    assert "''" not in str(exc.value)


NASTY = [
    "user", "session", "audit", "job", "transcript", "a.b", "a:b", "*", ">", "#", "~", "a b", "é", "日本",
    "x" * 78, "x" * 79, "user.u1", "session.s1", "u1.user", "durable:t.user", "~x",
]


def test_user_and_session_names_never_collide():
    # Old forms: user_channel(t, X) == channel(durable, t, "user", X).
    names = {}
    for x in NASTY + ["u1"]:
        for y in NASTY + ["s1"]:
            for suffix in [None, *NASTY]:
                n = channel("durable", "t", y, suffix)
                names[n] = ("session", y, suffix)
            names[user_channel("t", x)] = ("user", x)
    expected = len({("user", x) for x in NASTY + ["u1"]}) + len(
        {("session", y, s) for y in NASTY + ["s1"] for s in [None, *NASTY]}
    )
    assert len(names) == expected
    assert user_channel("t", "x") != channel("durable", "t", "user", "x")


def test_type_segment_is_fixed_and_ids_cannot_fake_it():
    for i in NASTY:
        assert user_channel("t", i).split(":", 1)[1].split(".")[1] == "user"
        assert channel("durable", "t", i, "s").split(":", 1)[1].split(".")[1] == "session"
        assert session_subject("t", i, "s").split(".")[2] == "session"
        assert audit_subject("t", i).split(".")[2] == "audit"


def test_audit_subject_encodes_tenant_and_kind():
    assert audit_subject("t1", "connector") == "ai.t1.audit.connector"
    assert audit_subject("a.b", "connector").count(".") == 3
