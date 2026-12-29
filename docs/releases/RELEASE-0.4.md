# Release 0.4.0

Hardening release on head ef93d7a plus this note. All cluster results are from images rebuilt at head and digest-verified (`deploy/local/verify-images.sh`).

## Fixed (closed list)
T60 removed member keeps subscription; T55 worker-kill recovery (heartbeats; 378 s was the bench stub delay equal to the gateway timeout, now 56.8 s); durable job-watch record (opt-in PostgreSQL); T88-T91 observability; per-job `JobEvent.seq` (additive, latest-wins on clients); T48 reranker failure fails open; T46; T84 router search concurrent (overhead now ~1 model delay).

## Certification (chaos on, `docs/certification/*-2026-12-27.md`)
retrieval 46/0/1, jobs 68/0/5, agents 49/0/3, connectors 63/0/5, speech 42/0/5, realtime 44/0/1 (core 42/0/3), sources 50/0/18: all "not certified" (upgrade hook or unconfigured checks, no failures). Observability 6/1/0: **failed** (bus-outage check, T119, harness names a Deployment but NATS is a StatefulSet). Sources upgrade from v0.2.0 passed.

## Real compose stack, full suite
2881 passed, 412 skipped, 13 failed (stale tests T121-T123, none a leak). Skips: 387 certify checks without config, 25 environment.

## Not run
Parsing certification (needs Landlock, T112), doc200/bulk20 bench, benchmarks deferred, upgrade hooks for the other components, Vault/AWS/Azure/LiveKit/WhisperX tests.

## Open
Backlog T105-T126 (sharded bridge, `revoke_member` host call, stale tests, disk incident T124).
