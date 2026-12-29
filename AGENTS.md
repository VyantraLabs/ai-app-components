# AGENTS.md: integrating aiplane into another codebase

For a coding agent that adds the Python package `aiplane` (or its Helm chart) to an application that is not this repository. (`docs/AGENTS.md` is something else: the chat component's design.) `CLAUDE.md` is the working agreement for changing aiplane itself; this file is for using it.

## Read first, in this order

1. `README.md`: what each module is, its extra, what it needs at run time, and the "Status" section (what is and is not proven).
2. `docs/INTEGRATE.md`: install forms, one runnable snippet per component, the shape deployment, the host ports, the retrieval-first path. Run `examples/integrate/retrieval_first.py` before writing any code of your own.
3. `src/aiplane/core/ports.py` and `src/aiplane/core/models.py`: the contracts you implement against.
4. `docs/HOST-INTEGRATION.md`: the HTTP contract for the host ports, identity strings, session audience.
5. The one module doc for the component you touch (`docs/RETRIEVAL.md`, `GENFLOW.md`, `docs/AGENTS.md`, `REALTIME.md`, `SPEECH.md`, `CONNECTORS.md`, `SOURCES.md`), then `docs/SHAPES.md` if you deploy.
6. `docs/dev/BUILD-RULES.md`, `docs/DECISIONS.md` (headers) before you propose any change to aiplane itself.

## Install

One extra per component (`retrieval`, `ctxbuild`, `genflow`, `agents`, `realtime`, `speech`, `connectors`); the table is in `docs/INTEGRATE.md`. `pip install -e ".[retrieval]"` from a checkout; `@v0.5.1` and `@main` git forms exist in INTEGRATE.md. The tag `v0.5.1` does not exist until release. There is no PyPI package.

## Fixed contracts: never change them

- `src/aiplane/core/models.py`, `core/ports.py`, `core/events.py`, `connectors/contracts.py`. Do not edit them from an integration. If your application needs a different shape, adapt on your side (an adapter, a plugin class) and report the gap.
- Do not edit anything under `src/aiplane` to make your integration pass. Write your code in your own repository.

## Rules your code must keep

- `tenant_id` on every row, cache key, event and request. Tenant and user come from the verified token only, never from a request body. Ids (tenant, user, session, document) are opaque: never parse or build them.
- Access rules apply inside the search query, never after it. An empty access list means visible to the whole tenant; "visible to nobody" is the sentinel `aiplane.core.access.NOBODY` (`__nobody__`). Do not filter results in your own code and call that access control.
- Every model call goes through `ContextBuilder` and `guarded_chat` (or `guarded_chat_stream`, both in `aiplane.limiter`). Do not call an `LLMClient` directly from application code.
- Credentials never appear in logs, exceptions, audit records, prompts, workflow payloads or test output. Pass secrets by reference (`{secret_ref: ...}`, `SecretStore`) or as Kubernetes Secrets; never as chart values. Do not log a response body.
- Components do not import each other. Compose only in `src/aiplane/wiring.py` equivalents of your own (a composition root) and in service entrypoints. The allowed edges are listed in `README.md` and tested in `tests/services/test_svc_boundaries.py`.
- Treat the `degraded` signal (`Passages.degraded`, `ChatAnswer.degraded`, the `X-Aiplane-Degraded` header) as real: show it or log it, do not drop it.
- Unbuilt paths raise `NotImplementedError` with a message. No placeholders that pretend to work.

## How to work

- Plan multi-file work first. Smallest change that meets the request; no speculative options.
- Write the failing test first, then the code. Tests run offline against the in-memory adapters (`InMemoryChunkStore`, `InMemoryPrincipalResolver`, `FakeLLM`, `InMemoryTokenLimiter`, ...). A test that needs PostgreSQL, Temporal, Redis or a network is marked `integration` and skips when the service is absent.
- Inspect the installed package (`python -c "import aiplane.x; help(...)"`) instead of guessing an API.
- Do not commit, push, tag or delete unless the user asked. With Docker and compose, always pass an explicit project name (`docker compose -p aiplane ...` for this stack); never prune; touch only your own containers.

## How to verify

In aiplane's own checkout:

```
.venv/bin/pytest tests -q                       # full offline suite; integration tests skip without services
.venv/bin/pytest tests/<module> -q              # one module: core, ctxbuild, limiter, retrieval, genflow, agents, realtime, speech, connectors, sources
.venv/bin/ruff check src tests
```

In your application: run `examples/integrate/*.py` against your install first, then your own tests, then, for a deployed service, the black-box certification kit: `python -m aiplane.certify --component retrieval --url <url> --config my-config.yaml` (`tests/certify/README.md`; exit 0 certified, 1 failed, 3 not certified). Paste the real command output in your report. A run that was skipped is not a pass.

Deployment: `helm lint` and `helm template` are the offline checks; a kind cluster is the local one (`deploy/local/README.md`, `docs/SHAPES.md`). Every docker and helm command there is project-scoped; copy that, do not improvise.

## Report format

Files changed; public API you added; the exact test command and its last lines; deviations and why; then an explicit UNVERIFIED list. By default list as unverified: anything against a real model, identity provider, Microsoft 365, Google Workspace, S3, a cloud cluster or a real host application; PostgreSQL paths you did not run; Temporal workflows you did not run on a server; the parse sandbox on Linux with Landlock; scale and latency. Do not describe a component as working because its fake passed. State which port adapters you ran (memory, http, sqlmap, plugin) and against what.
