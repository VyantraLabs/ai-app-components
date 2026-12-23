# context-and-limiter

`ContextBuilder` fits 39 facts into a small context window (it drops the last ones), then `guarded_chat` sends the prompt through an `InMemoryTokenLimiter` to a `FakeLLM`. Extra needed: `ctxbuild` (the limiter's Redis backend is imported lazily, so `limiter` is not needed for the in-memory one). The model has no `tokenizer`, so tokens are estimated and nothing is downloaded.

    # from the repository root, in a clean venv
    uv pip install -e ".[ctxbuild]" pytest
    cd examples/context-and-limiter && python app.py && pytest -q

Imports no `aiplane.services` module (a test checks the imports and `sys.modules`).
