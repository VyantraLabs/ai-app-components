# Contributing

Thank you for looking. This is a small project with one maintainer ([GOVERNANCE.md](GOVERNANCE.md)); reviews are best effort. By taking part you agree to the [Code of Conduct](CODE_OF_CONDUCT.md). Vulnerabilities go through a private advisory, not an issue ([SECURITY.md](SECURITY.md)).

## Development setup

Needs Python 3.11 and [uv](https://docs.astral.sh/uv/).

```
uv venv .venv --python 3.11
uv pip install -p .venv/bin/python -e ".[ctxbuild,limiter,retrieval,genflow,agents,realtime,speech,connectors,bus,vaults,parsing,dev]"
```

The `parsing` extra pulls Docling and its models and is large; leave it out if you do not touch parsing.

## Tests and lint

```
.venv/bin/pytest tests -q                  # everything
.venv/bin/pytest tests/<directory> -q      # one module while you work
.venv/bin/ruff check src tests
```

- Tests run offline. Anything that needs PostgreSQL with pgvector, Redis, Temporal or another service is marked `@pytest.mark.integration` and skips itself when the service is absent. `AIPLANE_TEST_PG_URL` points the PostgreSQL tests at an existing server.
- Tests never call a real Microsoft, Google or model endpoint. Use the fakes in `aiplane.core` (`FakeLLM`, `InMemoryBus`, the in-memory adapters) or a local fake server.
- Run test directories separately before you run everything. Several directories have their own `conftest.py`, and in a single `pytest tests` session two modules with the same top-level name can clash (this has caused an `ImportError` before: T123 in [docs/dev/BACKLOG.md](docs/dev/BACKLOG.md)). If the whole run fails on an import that passes alone, say so in the pull request and run the directories one by one.
- Write the failing test first, then the code. A test asserts behaviour; do not weaken or skip one to get green.

## Rules that are checked in review

The full list is [docs/dev/BUILD-RULES.md](docs/dev/BUILD-RULES.md). The ones most often broken:

- **Fixed contracts.** `src/aiplane/core/models.py`, `core/ports.py`, `core/events.py` and `connectors/contracts.py` do not change in an ordinary pull request. A change needs an entry in [docs/DECISIONS.md](docs/DECISIONS.md) and the maintainer's approval first; open an issue to ask.
- **No component imports another.** Composition happens only in `src/aiplane/wiring.py` and the service entrypoints. `tests/services/test_svc_boundaries.py` enforces it.
- **Tenant on everything.** `tenant_id` on every row, cache key and event. Host ids are opaque: never parse them.
- **Access rules inside the search query**, never after it.
- **Every model call goes through `ContextBuilder` and `guarded_chat`.**
- **No secrets in logs, exceptions, audit records, prompts or workflow payloads.**
- **A new dependency** goes in the right optional group in `pyproject.toml`.
- **Unbuilt paths raise `NotImplementedError`** with a clear message; no code that pretends to work.
- **Nothing is called working unless a test ran.** Say what you did not verify in the pull request.

## Docker

The project name is always `aiplane`. Compose: `docker compose -p aiplane -f deploy/compose/docker-compose.yml up -d --wait`. Plain `docker run` and `docker build` take no `-p`: add `--label com.docker.compose.project=aiplane` and prefix the `--name` or `-t` value with `aiplane-`. Never remove orphans or prune containers, volumes or the system (`CLAUDE.md` lists the forbidden commands), and never stop, remove or recreate a container that does not belong to this project. `tests/deploy/test_docker_project_name.py` checks the docs and scripts for this.

## Commits and pull requests

- Branch from `main`; keep a pull request to one change. Commit messages say what changed and why, in the imperative.
- Update the docs and `CHANGELOG.md` (under Unreleased) with the change.
- Fill in the pull request template: tests, fixed contracts, tenant isolation, sign-off, docs.
- CI must pass: a secret scan of the history, `ruff check src tests` and `pytest tests -q`.

## Sign-off (Developer Certificate of Origin)

Every commit must carry a `Signed-off-by: Your Name <your-email>` line, added with:

```
git commit -s
```

The line states that you agree to the [Developer Certificate of Origin 1.1](https://developercertificate.org/): in short, that you wrote the contribution or otherwise have the right to submit it under the project's licence (Apache-2.0), and that you understand the contribution and the sign-off are public and kept. To fix a missing sign-off on your last commit: `git commit --amend -s --no-edit`. Use a name and address you are happy to have in the public history.
