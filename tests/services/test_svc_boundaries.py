"""Components must not import each other; only aiplane.services and aiplane.wiring compose them.

Some edges predate the service layer and are tolerated, not endorsed: ctxbuild and limiter are
per-call libraries that model-calling components share, and the source adapters under retrieval
use the fixed connector contracts (and only those: see the module-level test below). Any other
new edge fails here.
"""
from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src" / "aiplane"
COMPONENTS = ("agents", "connectors", "ctxbuild", "genflow", "limiter", "realtime", "retrieval", "speech")
TOLERATED = {
    ("agents", "ctxbuild"), ("agents", "limiter"), ("genflow", "ctxbuild"), ("genflow", "limiter"),
    ("limiter", "ctxbuild"), ("speech", "ctxbuild"), ("speech", "limiter"), ("retrieval", "connectors"),
}


def imported_modules(path: Path, root: Path) -> set[str]:
    """Absolute dotted names `path` imports, with relative imports resolved against its own location."""
    here = list(path.relative_to(root.parent).with_suffix("").parts[:-1])  # ["aiplane", "genflow"]
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text("utf-8"))):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level:
            base = ".".join(here[: len(here) - (node.level - 1)])
            names = [f"{base}.{node.module}" if node.module else f"{base}.{a.name}" for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [node.module or ""]
        else:
            continue
        found.update(names)
    return found


def imported_packages(path: Path, root: Path, own: str) -> set[str]:
    """Packages directly under aiplane that `path` imports, other than its own, for absolute and relative imports."""
    parts = (name.split(".") for name in imported_modules(path, root))
    return {p[1] for p in parts if p[0] == "aiplane" and len(p) > 1 and p[1] != own}


def component_modules() -> list[tuple[str, Path]]:
    return [(c, p) for c in COMPONENTS for p in sorted((SRC / c).rglob("*.py"))]


@pytest.mark.parametrize(("component", "path"), component_modules(), ids=lambda v: str(v.relative_to(SRC)) if isinstance(v, Path) else v)
def test_a_component_never_imports_the_service_layer_or_wiring(component, path):
    assert imported_packages(path, SRC, component) & {"services", "wiring"} == set()


def test_components_import_no_other_component_beyond_the_tolerated_edges():
    edges = {
        (component, other)
        for component, path in component_modules()
        for other in imported_packages(path, SRC, component)
        if other in COMPONENTS
    }
    assert edges - TOLERATED == set()


def test_retrieval_imports_nothing_from_connectors_but_the_fixed_contracts():
    modules = {
        name
        for component, path in component_modules()
        if component == "retrieval"
        for name in imported_modules(path, SRC)
        if name == "aiplane.connectors" or name.startswith("aiplane.connectors.")
    }
    assert modules == {"aiplane.connectors.contracts"}


def test_the_portable_package_never_imports_a_pack():
    found = {
        str(path.relative_to(SRC))
        for path in SRC.rglob("*.py")
        if any(name.split(".")[0] == "aiplane_packs" for name in imported_modules(path, SRC))
    }
    assert found == set()


def test_the_scan_catches_absolute_and_relative_imports(tmp_path):
    root = tmp_path / "aiplane"
    module = root / "genflow" / "bad.py"
    module.parent.mkdir(parents=True)
    module.write_text(
        "from ..retrieval.service import RetrievalService\nimport aiplane.services.compose\n"
        "from .. import wiring\nfrom . import sibling\n"
    )
    assert imported_packages(module, root, "genflow") == {"retrieval", "services", "wiring"}


def test_compose_imports_without_loading_any_infrastructure_package():
    code = (
        "import sys, aiplane.services.compose\n"
        "print(','.join(m for m in ('temporalio', 'psycopg', 'psycopg_pool', 'redis', 'nats') if m in sys.modules))"
    )
    out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == ""
