# Squads

One squad per lane. A squad is a `squad-lead` subagent that runs its own explorer, implementer, verifier and reviewer in its own git worktree. Lanes are chosen so that their directories do not overlap; anything shared goes through the coordinator.

| Lane | Tasks, in order | Owns | Needs |
| --- | --- | --- | --- |
| `proof` | T1, T2, T4, T7 (start every service against the compose stack) | `tests/genflow/test_workflows_temporal.py`, `deploy/compose/`, fixes anywhere the real services expose a bug | Docker running, network for the Temporal test server |
| `deploy` | T10 (build images), T11 (helm lint and template) | `deploy/docker/`, `deploy/helm/`, `tests/deploy/` | Docker, Helm |
| `sync` | T22, T23, T24 | `src/aiplane/connectors/`, `src/aiplane/genflow/source_sync.py`, `src/aiplane/services/worker.py`, `src/aiplane/services/job_api.py`, `src/aiplane/wiring.py`, their tests | nothing external |
| `parsing` | T16 | `src/aiplane/retrieval/parsing.py`, `src/aiplane/retrieval/sources/intake.py`, their tests | network to install Docling and its models |
| `insights` | T17 | `src/aiplane/genflow/activities.py`, `src/aiplane/genflow/deps.py`, their tests | nothing external |
| `protocols` | T18, then T19 | `src/aiplane/connectors/bindings/`, their tests | nothing external |

Rules:
- `sync` and `protocols` both live under `src/aiplane/connectors/`: `protocols` owns only `bindings/`; `sync` owns the rest. Neither edits the other's files.
- `sync` and `insights` both end in the service composition (`src/aiplane/services/compose.py`). Each lists the composition change it needs in its report; the coordinator applies both after merging.
- Blocked lanes are not started: T14 and T15 (need test credentials), T20 (needs the audio-path decision).
- The coordinator merges one branch at a time, runs the full suite after each merge, and applies the shared-file changes the squads requested.
