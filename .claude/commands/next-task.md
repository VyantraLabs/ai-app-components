---
description: Run the next unchecked backlog task through the explore, implement, verify, review loop
---
Follow the workflow in `CLAUDE.md` for the next unchecked task in `docs/dev/BACKLOG.md` (or task $ARGUMENTS if given).

Coordinate only. Use the `explorer`, `implementer`, `verifier` and `reviewer` subagents for the work, and `architect` only if the task needs a decision that is not written down. When the reviewer has no must-fix findings and the verifier reports the full suite green, tick the task in `docs/dev/BACKLOG.md`, update the verification list in `README.md` if a status changed, and stop with a five-line summary: what changed, test result, anything still unverified, any decision recorded, next task.
