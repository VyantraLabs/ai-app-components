import ast
import asyncio
import sys
from pathlib import Path

from app import search


def test_one_call_writes_one_audit_record_without_the_query_or_the_key():
    result, records = asyncio.run(search("onboarding"))
    assert [p.text for p in result.passages] == ["result for onboarding"]
    (record,) = records
    assert (record.tenant_id, record.user_id, record.connector, record.operation, record.outcome) == ("acme", "alice", "wiki", "search", "ok")
    assert "onboarding" not in record.model_dump_json() and "demo-key" not in record.model_dump_json()


def test_the_example_uses_the_library_only():
    tree = ast.parse(Path(__file__).with_name("app.py").read_text())
    named = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not [m for m in named if m and m.startswith("aiplane.services")]
    assert not [m for m in sys.modules if m == "aiplane.services" or m.startswith("aiplane.services.")]
