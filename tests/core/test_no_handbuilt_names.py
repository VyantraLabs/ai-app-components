"""No module builds a channel or bus subject name by hand; core/events.py is the one place."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[2] / "src"
ALLOWED = {SRC / "aiplane" / "core" / "events.py"}
PREFIXES = ("ai.", "durable:", "ephemeral:")


def _literal_starts(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr) and node.values:
        first = node.values[0]
        if isinstance(first, ast.Constant) and isinstance(first.value, str):
            return first.value
    return None


def _is_docstring(tree: ast.AST) -> set[int]:
    ids = set()
    for n in ast.walk(tree):
        if isinstance(n, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            b = n.body
            if b and isinstance(b[0], ast.Expr) and isinstance(b[0].value, ast.Constant):
                ids.add(id(b[0].value))
    return ids


def test_no_module_builds_a_name_by_hand():
    offenders = []
    for path in SRC.rglob("*.py"):
        if path in ALLOWED:
            continue
        tree = ast.parse(path.read_text())
        docs = _is_docstring(tree)
        for node in ast.walk(tree):
            if id(node) in docs:
                continue
            text = _literal_starts(node)
            if text and text.startswith(PREFIXES) and (
                isinstance(node, ast.JoinedStr) or text not in PREFIXES  # bare "ai." is a subscribe prefix
            ):
                offenders.append(f"{path.relative_to(SRC)}:{node.lineno}: {text!r}")
    assert not offenders, "\n".join(offenders)
