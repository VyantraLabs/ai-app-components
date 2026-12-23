"""No module builds a channel or bus subject name by hand; core/events.py is the one place.

The scan looks at every string constant in src/ (f-string parts, concat operands, join lists,
format and % templates are all plain constants in the AST), so the building style does not matter.
"""
import ast
import pathlib

import pytest

SRC = pathlib.Path(__file__).resolve().parents[2] / "src"
EVENTS = SRC / "aiplane" / "core" / "events.py"
INFIXES = (".session.", ".user.", ".job.", ".audit.")
PREFIXES = ("ai.", "durable:", "ephemeral:")
WORDS = {"ai", "durable", "ephemeral"}  # pieces of "ai", t, ... joined by hand
# The one allowed bare prefix, by exact file and line content (a subscribe-everything default).
ALLOWED_LINES = {(SRC / "aiplane" / "realtime" / "publisher.py"): 'async def start(self, prefix: str = "ai.") -> None:'}


def _docstrings(tree: ast.AST) -> set[int]:
    ids = set()
    for n in ast.walk(tree):
        if isinstance(n, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            b = n.body
            if b and isinstance(b[0], ast.Expr) and isinstance(b[0].value, ast.Constant):
                ids.add(id(b[0].value))
    return ids


def _suspect(text: str) -> bool:
    return (
        any(i in text for i in INFIXES)
        or text.startswith(PREFIXES)
        or text.rstrip(":.") in WORDS
    )


def scan(source: str, path: pathlib.Path) -> list[str]:
    tree = ast.parse(source)
    lines = source.splitlines()
    docs = _docstrings(tree)
    out = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docs
            and _suspect(node.value) and lines[node.lineno - 1].strip() != ALLOWED_LINES.get(path)
        ):
            out.append(f"{path.name}:{node.lineno}: {node.value!r}")
    return out


def test_no_module_builds_a_name_by_hand():
    offenders = []
    for path in sorted(SRC.rglob("*.py")):
        if path != EVENTS:
            offenders += [o.replace(path.name, str(path.relative_to(SRC)), 1) for o in scan(path.read_text(), path)]
    assert not offenders, "\n".join(offenders)


EVASIONS = [
    'x = f"{DURABLE_NS}:{t}.user.{u}"',
    'x = "ai." + t + ".audit.connector"',
    'x = ".".join(["ai", t, "job", j])',
    'x = "durable" + ":" + t',
    'x = "ai.%s.job.%s" % (t, j)',
    'x = "ai.{}.session.{}".format(t, s)',
    'x = f"ai.{t}"',
    'x = f"{t}.session.{s}"',
    'x = "ephemeral:" + t',
    'x = "ai." + t',
]


@pytest.mark.parametrize("snippet", EVASIONS)
def test_checker_flags_every_style(snippet):
    assert scan(snippet, pathlib.Path("m.py"))


def test_checker_passes_clean_code_and_docstrings():
    clean = '"""ai.t.job.x in a docstring"""\ndef f(t):\n    """durable:t.user.u"""\n    return session_subject(t, "s", "k")\n'
    assert scan(clean, pathlib.Path("m.py")) == []
