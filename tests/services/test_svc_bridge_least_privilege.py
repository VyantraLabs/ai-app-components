"""The bridge role has no grant on ai_manifest_approvals (services/grants.py), so the bridge must never read it."""
from __future__ import annotations

import ast
import inspect

from aiplane.services import bridge, compose, jobwatch_pg

FORBIDDEN = ("approval", "build_connectors", "pgstores")


def test_the_bridge_runtime_never_reaches_the_connector_approval_store():
    called = {n.attr for n in ast.walk(ast.parse(inspect.getsource(bridge)))
              if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == "compose"}
    assert {"build_host_ports", "open_pg_pool", "connect_bus"} <= called  # the walk finds the real calls
    sources = [inspect.getsource(bridge), inspect.getsource(jobwatch_pg)]
    sources += [inspect.getsource(getattr(compose, name)) for name in called]
    for text in sources:
        assert not [word for word in FORBIDDEN if word in text.lower()]
