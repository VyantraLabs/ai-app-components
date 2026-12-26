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
    if text.startswith("aiplane."):  # a metric name, never a subject or channel
        return False
    return (
        any(i in text for i in INFIXES)
        or text.startswith(PREFIXES)
        or text.rstrip(":.") in WORDS
    )


NS_NAMES = {"DURABLE_NS", "EPHEMERAL_NS"}
ROLES = {"job", "user", "session", "audit", "ai"}


def _flat(node: ast.AST) -> list[ast.AST]:
    return list(node.elts) if isinstance(node, (ast.Tuple, ast.List)) else [node]


def _is_ns(n: ast.AST) -> bool:
    return (isinstance(n, ast.Name) and n.id in NS_NAMES) or (isinstance(n, ast.Attribute) and n.attr in NS_NAMES)


def _composed(tree: ast.AST) -> list[str]:
    """Names built from the namespace constants, or from a role word joined to a variable."""
    out = []
    for node in ast.walk(tree):
        parts: list[ast.AST] = []
        if isinstance(node, ast.FormattedValue):
            parts = [node.value]
        elif isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Mod)):
            parts = [node.left, *_flat(node.right)]
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("join", "format"):
            parts = [x for a in node.args for x in _flat(a)]
        if not parts:
            continue
        roles = any(isinstance(p, ast.Constant) and p.value in ROLES for p in parts)
        dynamic = any(not isinstance(p, ast.Constant) for p in parts)
        if any(_is_ns(p) for p in parts) or (roles and dynamic):
            out.append(f"{getattr(node, 'lineno', 0)}: composed name")
    return out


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
    out += _composed(tree)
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
    'x = f"{DURABLE_NS}:" + t',
    'x = f"{DURABLE_NS}:{t}.{kind}.{u}"',
    'x = "%s:%s.%s.%s" % (DURABLE_NS, t, "user", u)',
    'x = "{}:{}.{}.{}".format(EPHEMERAL_NS, t, "session", s)',
    'x = DURABLE_NS + ":" + tenant + "." + "user" + "." + u',
    'x = ".".join([PFX, t, "job", j])',
    'x = "".join(["audit", t])',
    'x = events.DURABLE_NS + t',
]


@pytest.mark.parametrize("snippet", EVASIONS)
def test_checker_flags_every_style(snippet):
    assert scan(snippet, pathlib.Path("m.py"))


def test_checker_passes_clean_code_and_docstrings():
    clean = '"""ai.t.job.x in a docstring"""\ndef f(t):\n    """durable:t.user.u"""\n    return session_subject(t, "s", "k")\n'
    assert scan(clean, pathlib.Path("m.py")) == []


def test_checker_passes_constants_only_passed_or_compared():
    clean = (
        "def f(t, ns=DURABLE_NS):\n"
        "    if ns == EPHEMERAL_NS or ns != events.DURABLE_NS:\n"
        "        return channel(DURABLE_NS, t, 's', 'k')\n"
        "    return user_channel(t, u), n + 1\n"
    )
    assert scan(clean, pathlib.Path("m.py")) == []
