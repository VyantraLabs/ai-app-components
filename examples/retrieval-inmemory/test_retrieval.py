import ast
import asyncio
import sys
from pathlib import Path

from app import build_service, docs_seen_by


def test_access_rules_decide_what_each_user_finds():
    async def run():
        service = await build_service()
        return await docs_seen_by(service, "alice"), await docs_seen_by(service, "bob"), await docs_seen_by(service, "mallory")

    alice, bob, stranger = asyncio.run(run())
    assert alice == {"handbook", "salaries"}
    assert bob == {"handbook"}  # the finance-only document is not returned, though it matches "office"
    assert stranger == {"handbook"}  # a user without principals still sees tenant-wide documents


def test_the_example_uses_the_library_only():
    tree = ast.parse(Path(__file__).with_name("app.py").read_text())
    named = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not [m for m in named if m and m.startswith("aiplane.services")]
    assert not [m for m in sys.modules if m == "aiplane.services" or m.startswith("aiplane.services.")]
