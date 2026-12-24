"""The sources suite's document contract matches what deploy/stubhost serves (the local run's host), so the two cannot drift."""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def load(name: str, path: str):
    sys.dont_write_bytecode = True   # deploy/ is scanned as text by tests/deploy: no .pyc may land in it
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_contract_documents_are_the_stub_hosts_with_the_same_access():
    kit, stub = load("sources_kit_under_test", "tests/certify/sources/sources_kit.py"), load("stubhost_under_test", "deploy/stubhost/stubhost.py")
    tenants = {"a": "acme", "b": "globex"}
    for d in kit.DOCS:
        _, _, acl, _ = stub.DOCUMENTS[(tenants[d.tenant], d.doc_id)]
        assert acl == ([f"group:{d.group}"] if d.group else []), d.doc_id
    assert (tenants["a"], kit.HOSTILE) in stub.DOCUMENTS
    assert {g for (_, u), gs in stub.GROUPS.items() if u == "bob" for g in gs} == kit.BOB_GROUPS
    assert kit.HIDDEN_FROM_BOB and kit.VISIBLE_TO_BOB
