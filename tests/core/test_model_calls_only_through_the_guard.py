"""Every model call goes through the limiter's guard: `.chat(` and `.chat_stream(` are called nowhere else in the library."""
import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
ALLOWED = {"aiplane/limiter/guard.py", "aiplane/core/llm.py"}  # the guard, and FakeLLM.chat_stream calling its own chat


def test_chat_and_chat_stream_are_called_only_from_the_guard():
    offenders = []
    for path in sorted(SRC.rglob("*.py")):
        rel = str(path.relative_to(SRC))
        if rel in ALLOWED:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in {"chat", "chat_stream"}:
                offenders.append(f"{rel}:{node.lineno} .{node.func.attr}(")
    assert not offenders, "\n".join(offenders)
