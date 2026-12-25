"""The connectors suite's ledger helpers: row parsing and the 503 classification, checked without a cluster."""
import sys
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "certify" / "connectors"))
import connectors_kit as kit

from aiplane.certify import NotCertifiable


def test_call_rows_needs_the_option():
    with pytest.raises(NotCertifiable, match="call_rows"):
        kit.call_rows({})


def test_call_rows_parses_the_printed_rows():
    rows = kit.call_rows({"call_rows": [sys.executable, "-c", "print('a|c1|intent|1.5|k|op||'); print('a|c1|outcome|2.5|k|op|ok|')"]})
    assert rows[0][:3] == ("a", "c1", "intent") and rows[1][6] == "ok"
    assert kit.ledger(rows) == ({("a", "c1")}, {("a", "c1")})


def test_call_rows_refuses_a_malformed_row():
    with pytest.raises(AssertionError, match="not CALL_COLUMNS"):
        kit.call_rows({"call_rows": [sys.executable, "-c", "print('a|c1|nonsense')"]})


def test_ledger_shows_an_intent_without_an_outcome():
    intents, outcomes = kit.ledger([("a", "c1", "intent", "1", "", "", "", ""), ("a", "c2", "intent", "1", "", "", "", ""),
                                    ("a", "c1", "outcome", "2", "", "", "ok", "")])
    assert intents - outcomes == {("a", "c2")}


def test_a_503_audit_unavailable_is_rejected_not_documented_or_other():
    audit = httpx.Response(503, json=kit.AUDIT_UNAVAILABLE)
    assert kit.classify_registration(audit) == "rejected"
    assert kit.classify_registration(httpx.Response(503, json={"detail": "something else"})) == "other"
