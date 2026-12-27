"""The real-time suite re-states the wire contract (names, watch key) without importing aiplane. This keeps the copies honest."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "certify" / "realtime"))
import realtime_kit as kit

from aiplane.core import events
from aiplane.services import jobwatch

IDS = ["a", "a.b", "a:b", "a*", "a>", "a#", "a b", "~a", "é", "x" * 77, "x" * 78, "x" * 79, "x" * 80, "$a", "a/b", "a\u2028b"]


@pytest.mark.parametrize("ident", IDS)
def test_names_match_the_package(ident):
    assert kit.safe(ident) == events.encode_id(ident)
    assert kit.user_channel(ident, ident) == events.user_channel(ident, ident)
    assert kit.session_channel(ident, ident, "transcript") == events.channel("durable", ident, ident, "transcript")
    assert kit.session_channel(ident, ident, "captions", "ephemeral") == events.channel("ephemeral", ident, ident, "captions")
    assert kit.job_subject(ident, ident, "progress") == events.job_subject(ident, ident, "progress")
    assert kit.watch_key(ident, ident) == jobwatch._key(ident, ident)


def test_odd_ids_and_lengths():
    ids = kit.Ids()
    assert [len(ids.odd(f"@{n}")) for n in (77, 78, 79, 80, 200)] == [77, 78, 79, 80, 200]
    assert len(kit.safe(ids.odd("@78"))) == 78 and len(kit.safe(ids.odd("@79"))) == 33


def test_latest_wins_keeps_the_highest_seq_whatever_the_arrival_order():
    listener = kit.Listener(wire=None, tenant="t", user="u")
    assert listener.applied() is None
    listener.wire_seqs = [2, 1, 3, None, 2]
    assert listener.applied() == 3
