# Certification on GitHub-hosted runners

`.github/workflows/certify.yml`. Runner: `ubuntu-latest` (4 vCPU, 16 GB RAM, about 14 GB free disk before the cleanup step, 6 h per job, free on a public repo).
A `v*` tag runs the fast `certify` job (parse sandbox with Landlock required) and one matrix entry per suite below, each on its own runner with its
own kind cluster, `fail-fast: false`, its own artifacts (`certify-reports-<suite>`, `certify-diagnostics-<suite>` on failure). By hand:
workflow_dispatch input `suites` = `all` or names separated by commas (`retrieval,realtime`); empty runs the fast job only.

Each suite job ends with `ci_summary.py --gate <component>`: a `failed` verdict or a missing report turns the job red. Nothing is excluded, so a
suite that still shows an open finding in `BACKLOG.md` is red. Runtimes are estimates from the local runs and the old 3-hour three-shape job;
none is measured on Actions yet, and the timeouts are set above them.

| Suite (script) | Runs on a runner | Why not | Runtime (est.) | Expected gate |
| --- | --- | --- | --- | --- |
| parse sandbox (`parse_checks.sh`, job `certify`) | yes | | 30 min | passed in run 51775042633 |
| retrieval, shape A (`retrieval.sh`) | yes | | 30-45 min | |
| sources and parsing, shape F (`sources.sh`) | yes | | 60-90 min (2.4 GB parse image, Landlock on the runner kernel) | |
| real-time, shape C (`realtime.sh`) | yes, JetStream mode | | 45-60 min | red while T82 or T120 reproduce |
| jobs, shape B (`jobs.sh`) | yes | | 45-60 min | red if T93 reproduces |
| agents, shape E (`agents.sh`) | yes | | 45-60 min | |
| connectors, shape G (`connectors.sh`) | yes | | 45-60 min | red if T94 reproduces |
| speech (`speech.sh`) | yes | | 30-45 min | |
| observability (`observability.sh`) | yes | | 30-45 min; needed a script change (below) | red if T89, T90, T91 reproduce |
| upgrade v0.2.0 to head: retrieval, jobs, agents (`upgrade.sh <c>`) | yes, one entry each | | 30-45 min each | |
| upgrade, sources (`upgrade.sh sources`) | no | old and new parse images (2 x 2.4 GB), each also in the node, plus the slim images: more than the runner's disk | | |
| upgrade, connectors and speech | no | does not exist: v0.2.0 has no `connectors` shape and no job-api `database` value | | |
| benchmarks (`bench/run.sh`, k6) | no | not a pass/fail suite; hours; shape G with production-like settings and tuned PostgreSQL; timings on a shared runner mean nothing; k6 image unpinned | | |

Real-time runs only run 1 of `realtime.sh` (JetStream, chaos on; `CERTIFY_CHAOS_ONLY`). The script installs the chart with
`config.eventsDurability=jetstream` named explicitly, and the suite config uses the 37-byte dev secret `dev-token-secret-change-me-0123456789`.
Run 2 (chaos off, a demonstration of the "not certified" path) and run 3 (core mode) are not run on the tag: run them locally with
`deploy/local/certify/realtime.sh` without `CERTIFY_CHAOS_ONLY`.

Observability on Linux: `host.docker.internal` does not exist on Linux Docker, so `observability.sh` now falls back to the `kind` network's gateway
address for the collector's export to the suite's receiver (which listens on 0.0.0.0). New and untested on a runner.

## What still cannot run on GitHub

- Microsoft 365 and Google against a real tenant (T14): needs an app registration and consent; the suites use a fake manifest whose hosts never resolve.
- A real model gateway, real speech engines (whisperx, livekit), GPUs: the suites use the stub host and the FAKE engine.
- Parse sandbox on aarch64 or another kernel than the runner's: hosted arm64 runners exist, but the parse image is amd64 only on purpose.
- Upgrade of shape F (sources), and the benchmarks (table above).
- Real clouds, multi-node or multi-zone clusters, a managed PostgreSQL, Temporal or NATS cluster: the runner has one kind cluster with one worker node.
- Realtime core-mode run and the chaos-off runs (not run on the tag, see above).
- The runs listed as UNVERIFIED below, until they have run on Actions.

## Unverified until it runs on Actions

The whole `suites` matrix and the `plan` job have never run on Actions (only `actionlint` and the YAML tests in `tests/deploy/test_certify_workflow.py`).
In particular: that each script's timing fits its timeout; disk for the upgrade suites (old and new images on one runner); Landlock for `sources.sh`
on the runner kernel; the observability gateway fallback; that `upgrade.sh` finds the `v0.2.0` tag with `fetch-depth: 0`; that the scripts run
without a second shape holding the cluster lock (they create `/tmp/aiplane-cluster.lock` themselves); which suites are red.
