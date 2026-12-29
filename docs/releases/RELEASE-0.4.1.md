# Release 0.4.1

Closed-list patch on v0.4.0. CI and certify green on main before tagging.

- T127: `build-images.sh load()` and `verify-images.sh` compare the `org.aiplane.git-sha` label (digest equality still accepted); the CI runner's containerd image store never matched by digest.
- T119: observability bus-outage check targets `statefulset/nats` (not re-run on kind).
- T121-T123: the 13 stale real-stack tests fixed (readyz `events_durability`, fake gateway sends `[DONE]`, `ret_helpers.py` replaces the conftest import, bridge role least privilege kept; bridge never reads `ai_manifest_approvals` at runtime, asserted by test). Real-stack suite on the test branch: 2896 passed, 412 skipped, 0 failed. Run again after the merge in CI only.
- T48: stays fail-open; `ChatAnswer.degraded` (additive) and counters `aiplane.retrieval.rerank_fallback`, `aiplane.agents.degraded_answers`. A remote HTTP retriever always reports `degraded=false` until the wire format carries it.

Not run: certification re-run on kind, parsing (Landlock), benchmarks.
