---
description: Run the whole backlog continuously with one squad per lane in parallel, merging as squads finish
---
Run the backlog to completion. Do not stop to ask me between tasks. Lanes to run: $ARGUMENTS (if empty, every lane in `docs/dev/SQUADS.md`).

You are the coordinator. You only dispatch, merge and record. Read `CLAUDE.md`, `docs/dev/SQUADS.md` and `docs/dev/BACKLOG.md` first.

Before starting:
1. If this is not a git repository, run `git init`, then commit everything as "baseline". Squads branch from the default branch, so the baseline must be committed.
2. Check what is available: `docker info`, `helm version`, and whether the Temporal test server can be downloaded (run one Temporal test). Skip a lane whose "Needs" are not met and say so; do not ask.

Then:
3. Start one `squad-lead` subagent per runnable lane, all in parallel, in the background. Give each only its lane name.
4. As each squad reports:
   a. Merge its branch into the default branch. On a conflict, use an `implementer` to resolve it, keeping both sides' behaviour and tests.
   b. Use a `chore` subagent to apply the shared-file changes the squad requested (`pyproject.toml`, `README.md` verification list, `docs/DECISIONS.md` entries) and to tick the finished tasks in `docs/dev/BACKLOG.md`.
   c. Use a `verifier` to run the full suite and lint on the merged tree. If it fails, send the failure to an `implementer`, then verify again. Do not merge the next branch until the tree is green.
   d. Commit.
5. When two merged lanes each asked for a change to `src/aiplane/services/compose.py`, apply both with one `implementer`, then `verifier`, then `reviewer`.
6. If a squad stopped on a task that is not blocked on me, start a new `squad-lead` for the same lane once, with the squad's report as context.
7. Keep going until every lane has either finished or is blocked on something only I can provide.

Never: push, delete files outside the repository, edit a fixed contract without an architect decision, or mark a task done that a verifier did not see pass.

Finish with one table: lane, tasks done, tasks blocked and exactly what each needs from me, final test summary line, and anything still unverified.
