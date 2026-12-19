# Squads

One squad per lane. A squad is a `squad-lead` subagent that runs its own explorer, implementer, verifier and reviewer in its own git worktree. Lanes are chosen so that their directories do not overlap; anything shared goes through the coordinator.

| Lane | Tasks, in order | Owns | Needs |
| --- | --- | --- | --- |
| `generic` | T33, T34, T35, T36, T37. Runs FIRST and ALONE: it reshapes genflow, agents, speech and the contracts, so no other lane starts until it is merged | `src/aiplane/core/models.py` (contract changes approved in DECISIONS), `src/aiplane/genflow/`, `src/aiplane/agents/`, `src/aiplane/speech/`, `src/aiplane/retrieval/outline.py`, `aiplane_packs/`, `config/`, their tests, docs | nothing external |
| `proof` | T32, T4, T7 (start every service against the compose stack) | `tests/genflow/test_workflows_temporal.py`, `deploy/compose/`, fixes anywhere the real services expose a bug | Docker running, network for the Temporal test server |
| `audience` | T40. Runs FIRST and ALONE | `src/aiplane/core/`, `src/aiplane/agents/`, `src/aiplane/genflow/`, `src/aiplane_packs/`, their tests, docs | nothing external |
| `limits` | T38, T39 (separate agents) | T38: `src/aiplane/retrieval/parsing.py`, `sources/intake.py`; T39: source store and sync code; their tests | nothing external |
| `speech` | T20 | `src/aiplane/speech/`, its tests | nothing external |
| `deploy` | T10 (build images), T11 (helm lint and template) | `deploy/docker/`, `deploy/helm/`, `tests/deploy/` | Docker, Helm |
| `sync` | T27, T29, T30, T28 | `src/aiplane/connectors/`, `src/aiplane/genflow/source_sync.py`, `src/aiplane/services/worker.py`, `src/aiplane/services/job_api.py`, `src/aiplane/wiring.py`, their tests | nothing external |
| `parsing` | T31 | `src/aiplane/retrieval/parsing.py`, `src/aiplane/retrieval/sources/intake.py`, their tests | network to install Docling and its models |
| `insights` | T25 (then tick T17) | `src/aiplane/genflow/activities.py`, `src/aiplane/genflow/deps.py`, their tests | nothing external |
| `protocols` | T26 (then tick T18) | `src/aiplane/connectors/bindings/`, their tests | nothing external |

Rules:
- `sync` and `protocols` both live under `src/aiplane/connectors/`: `protocols` owns only `bindings/`; `sync` owns the rest. Neither edits the other's files.
- `sync` and `insights` both end in the service composition (`src/aiplane/services/compose.py`). Each lists the composition change it needs in its report; the coordinator applies both after merging.
- Blocked lanes are not started: T14 and T15 (need test credentials).
- The coordinator merges one branch at a time, runs the full suite after each merge, and applies the shared-file changes the squads requested.
