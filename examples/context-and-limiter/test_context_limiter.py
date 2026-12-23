import ast
import asyncio
import sys
from pathlib import Path

from app import answer

from aiplane.core.llm import FakeLLM
from aiplane.limiter import InMemoryTokenLimiter, RateConfig


def test_prompt_fits_the_budget_and_the_call_goes_through_the_guard():
    llm = FakeLLM()
    text, built = asyncio.run(answer("When?", llm, InMemoryTokenLimiter(RateConfig(default_tpm=10_000))))
    assert text == "ok" and len(llm.calls) == 1
    assert built.prompt_tokens <= built.budget and built.dropped["facts"] > 0  # the 39 facts do not all fit
    call = llm.calls[0]
    assert call["headers"]["x-tenant-id"] == "acme" and call["max_tokens"] == built.max_output_tokens


def test_the_example_uses_the_library_only():
    tree = ast.parse(Path(__file__).with_name("app.py").read_text())
    named = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not [m for m in named if m and m.startswith("aiplane.services")]
    assert not [m for m in sys.modules if m == "aiplane.services" or m.startswith("aiplane.services.")]
