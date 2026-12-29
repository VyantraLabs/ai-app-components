# aiplane: working agreement for Claude Code

Portable AI platform components (Python package `aiplane`): durable generation, retrieval, context building, real-time, speech, agents, connectors, ingestion sources. Read `README.md` for the map and the verification status. Design decisions live in the solution-design doc and in `docs/*.md`.

## Model routing (cost rule, always apply)

| Work | Who does it | Model |
| --- | --- | --- |
| Finding files, reading code, answering "where/how is X done", summarising logs | `explorer` subagent | Haiku |
| Mechanical edits: renames, formatting, doc touch-ups, config values, dependency bumps | `chore` subagent | Haiku |
| Running tests and lint, reporting failures precisely | `verifier` subagent | Haiku |
| Implementing a backlog task, fixing a bug, writing tests | `implementer` subagent | Sonnet |
| Design decisions, trade-offs, anything that changes a contract or a security rule | `architect` subagent | Opus |
| Review of a finished task before it is marked done | `reviewer` subagent | Opus |

- Run the main session on Sonnet (`/model sonnet`). The main session only coordinates: it picks the task, writes the brief, dispatches subagents and records the outcome. It does not explore or implement inline.
- Never use Opus or Fable for exploration, implementation or mechanical work.
- Independent tasks go to several `implementer` subagents in parallel, each with its own directories. Two agents never edit the same file.
- Call `architect` only when a task needs a decision that is not already written down. Call `reviewer` once per finished task, with the diff, not the whole repo.

## Workflow for every task

1. Take the next unchecked task in `docs/dev/BACKLOG.md` (or the one the user names).
2. `explorer`: gather the exact files, signatures and existing tests the task touches.
3. Write a brief: goal, directories allowed, public API to keep, tests required, acceptance criteria from the backlog.
4. `implementer`: do the work test-first.
5. `verifier`: run the task's tests, then the full suite and lint.
6. `reviewer`: review the diff against the brief and the hard rules. Fix findings through `implementer`.
7. Tick the task in `docs/dev/BACKLOG.md`, update the verification list in `README.md` if a status changed.

## Hard rules

`docs/dev/BUILD-RULES.md` applies in full. The points most often broken:

- Fixed contracts: `src/aiplane/core/models.py`, `core/ports.py`, `core/events.py`, `connectors/contracts.py`. Changing one needs an `architect` decision recorded in `docs/DECISIONS.md` and the user's approval.
- Components do not import each other. Composition happens only in `src/aiplane/wiring.py` and in service entrypoints.
- `tenant_id` on every row, cache key and event. Host ids are opaque.
- Access rules are applied inside the search query, never after it. An empty access list means tenant-wide; "nobody" is the `__nobody__` sentinel.
- Every model call goes through `ContextBuilder` and `guarded_chat`.
- Credentials never appear in logs, exceptions, audit records, prompts or workflow payloads.
- Nothing is reported as working unless a test ran. Unverified items are listed in `README.md`, not hidden.

## Commands

```
uv venv .venv --python 3.11
uv pip install -p .venv/bin/python -e ".[ctxbuild,limiter,retrieval,genflow,agents,realtime,speech,connectors,bus,vaults,parsing,dev]"
.venv/bin/pytest tests -q
.venv/bin/pytest tests/<module> -q
.venv/bin/ruff check src tests
```

Integration tests skip themselves when PostgreSQL with pgvector or a Temporal server is absent. `AIPLANE_TEST_PG_URL` points them at an existing PostgreSQL.

## Do not

- Commit, push, or delete files unless the user asks.
- Add a dependency without adding it to the right optional group in `pyproject.toml`.
- Call real Microsoft, Google or model endpoints from tests.
- Every Docker and docker compose command must pass the project name `aiplane` explicitly (`docker compose -p aiplane ...`).
- Never run `--remove-orphans`, `docker system prune`, `docker volume prune` or `docker container prune`.
- Never stop, remove or recreate a container that does not belong to this project.
- Plain `docker run` / `docker build` take no `-p` project: add `--label com.docker.compose.project=aiplane` and prefix the `--name` or `-t` value with `aiplane-`.
