# Release 0.3.0 (checkpoint)

A checkpoint, not a clean bill of health. Counts come from `docs/certification/*.md` (kind, 2026-12-26, source cf77cea), `bench/REPORT.md` and `docs/dev/BACKLOG.md`. Items marked (run log) come from this release run's cluster and test output, kept outside the repo and not committed.

## Scope

- Certification framework (`python -m aiplane.certify`, `deploy/local/certify/*.sh`) and six reports.
- Auth fixes found by those runs; scoped JetStream for final job events (`docs/DECISIONS.md` 2026-12-26); streaming of chat answers.
- Connector audit ledger (T78): intent row before every call, durable outcome row.
- Audit events, metrics, tracing and JSON logs for every component (T80, T86, T88; `docs/OBSERVABILITY.md`).
- Benchmarks at laptop scale (`bench/REPORT.md`, Docker VM 8 GB).

## CERTIFIED (a test run proved it)

Chaos-on runs, passed / failed / not certified (`docs/certification/README.md`):

| component | result | report |
| --- | --- | --- |
| retrieval | 46 / 0 / 1 | retrieval-2026-12-26.md |
| jobs | 67 / 1 / 5 | jobs-2026-12-26.md |
| agents (chat) | 49 / 0 / 3 | agents-2026-12-26.md |
| connectors | 61 / 2 / 5 | connectors-2026-12-26.md |
| speech | 42 / 0 / 5 | speech-2026-12-26.md |
| observability | 4 / 3 / 0 | observability-2026-12-26.md |

- JetStream bridge kill on a cluster: 40 ids, 18 s with zero bridge pods, zero lost, zero duplicated; 815 of 815 mid-stream (run log).
- Streaming: first delta before the HTTP response completes in 18 of 18 turns; deltas reassemble to the final answer (run log).
- Observability cross-tenant checks passed after the T88 fix (`observability-2026-12-26.md`).
- Unit suite: 2574 passed, 662 skipped with docling excluded (run log).
- CI green on fe9be71 (run 51918822430) (run log). CI on v0.3.0: see the tag run.
- Benchmarks valid at laptop scale: retrieval, job submit, chat, stub (`bench/REPORT.md`).

## FAILED

- Jobs: one tenant's backlog check (T93).
- Connectors: pod-kill and PostgreSQL-restart recovery checks (T94). The connector ledger is still unverified on a cluster.
- Observability: attributes outside the closed set (T89), null tenant on the first log line (T90), sink outage counters do not rise (T91); see T97.
- Real-time: NATS-restart per-job order (T82); a job-watch record lost on cache restart (T82).
- Benchmarks: retrieval p95 over 500 ms at 20 VUs on 20k and 40k chunks and at 40 VUs on every size (T101). The jobs scenario is INVALID (stale parse image, T98 to T100).

## NOT RUN

- Sources and parsing certification, and the sources upgrade from v0.2.0: disk (T96).
- Real-time re-run (T82).
- Benchmarks: scaling, parsing, real-time (disk, T103; deferred 2026-12-27).
- Upgrade checks for connectors and speech: no upgrade hook configured, not feasible.

## KNOWN LIMITS

- First token is about 2.2 times the gateway's first token end to end (2.25 s against 1.00 s with a 1 s model delay): the turn makes a router call first (T84).
- Job events of one job can reach clients out of order across bridge replicas; a per-job `seq` was approved but is not built (DECISIONS 2026-12-27, T82, T105).
- The connector outcome spool is only durable with a PVC (`docs/CONNECTORS.md`).
- The job-watch record ("who asked") is lost when the cache restarts without persistence, so events of running jobs are dropped (T82; `docs/REALTIME.md`).
