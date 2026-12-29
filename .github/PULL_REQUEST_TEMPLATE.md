## What and why

<!-- One or two sentences. Link the issue or backlog task. -->

## Checklist

- [ ] Tests written first, pass offline: `.venv/bin/pytest tests/<directory> -q` for the directories I touched, and `.venv/bin/ruff check src tests` is clean. Integration tests are marked `@pytest.mark.integration`.
- [ ] No fixed contract changed (`core/models.py`, `core/ports.py`, `core/events.py`, `connectors/contracts.py`), or the change has a `docs/DECISIONS.md` entry and the maintainer's approval linked here.
- [ ] Tenant isolation holds: `tenant_id` on every new row, cache key and event; access rules applied inside the search query; no cross-tenant read in a test.
- [ ] No secret, token or response body in a log line, exception, audit record or prompt. No real service endpoint called from a test.
- [ ] Docs updated (README, `docs/`, CHANGELOG) and anything not verified is said so.
- [ ] Every commit is signed off (`git commit -s`, Developer Certificate of Origin).
