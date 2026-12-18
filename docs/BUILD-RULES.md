# Build rules for every contributor (human or agent)

Repository: `aiplane`, portable AI platform components. Design: see `docs/DESIGN.md` if present, otherwise the module briefs.

## Hard rules

1. **Contracts are fixed.** Do not edit `src/aiplane/core/models.py`, `ports.py` or `events.py`. If you need a change, stop and report it.
2. **Stay in your directories.** Only create or edit files in the directories your brief names.
3. **No host coupling.** Components never import host code or read host tables. Everything from the host comes through a port in `aiplane.core.ports`.
4. **Opaque ids.** Never parse tenant, user, session or document ids.
5. **Tenant on everything.** Every stored row, cache key and published event includes `tenant_id`.
6. **Async Python 3.11+, pydantic v2, type hints throughout.**
7. **Tests must run offline** with `.venv/bin/pytest tests/<your module> -q`. Use the fakes in `aiplane.core` (FakeLLM, InMemoryBus, in-memory adapters). A test that needs PostgreSQL, Redis, Temporal server or network is marked `@pytest.mark.integration` and skips itself cleanly when the service is absent.
8. **Dependencies.** Use what `pyproject.toml` lists. If you truly need another package, add it to your module's optional-dependency group and install with `uv pip install -p .venv/bin/python <pkg>`. Report it.
9. **No invented behaviour of third-party libraries.** If unsure of an API, inspect the installed package (`python -c "import x; help(x.Y)"`) rather than guessing.
10. **Small files, plain names.** A short module docstring says what the module is for and why. No dead code, no TODO placeholders that pretend to work: if something is not implemented, raise `NotImplementedError` with a clear message and list it in your report.

## Final report format

- Files created.
- Public API (import paths and signatures).
- Exact test command and its last lines of output.
- Deviations from the brief and why.
- Anything you could not verify.

## Code quality: no filler

These apply to every change and are checked in review.

1. **Think before coding.** State the assumption you are making when the brief is ambiguous; if two readings would produce different code, stop and ask rather than pick silently.
2. **Simplest thing that meets the acceptance criteria.** No speculative options, flags, base classes or layers for needs nobody stated. If 200 lines could be 50, write 50.
3. **Surgical changes.** Touch only what the task needs. Do not reformat, rename or "improve" neighbouring code. Match the existing style. Remove only the dead code your own change created.
4. **Goal-driven.** Turn the task into a test that fails first, then make it pass. "Done" means the named tests pass, not that code was written.
5. **Comments explain why, never what.** No comments that restate the code, no banners, no "added for task X" notes, no docstrings on trivial functions.
6. **Errors are handled where something can be done about them.** No blanket `except Exception` that hides a failure, no fallbacks that silently return a default, no defensive checks for conditions the types already rule out.
7. **Tests assert behaviour.** No tests that only call code without asserting, no assertions on mocks the test itself set up, no duplicated cases that differ only in names.
8. **Names are plain.** No `Manager`, `Helper`, `Util`, `Processor` unless it truly is one. No abbreviations a new reader must decode.
