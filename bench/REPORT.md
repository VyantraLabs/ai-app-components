> **NOTICE (2026-12-27): THE JOBS SCENARIO RESULTS ARE INVALID. DO NOT USE THEM.**
> The doc200, bulk20, worker-kill recovery and fairness results ran on a stale `aiplane-worker-parse:local` image from 2026-12-24, older than the telemetry changes (T79, T80, T86). The numbers stay below, marked INVALID (stale image), and must not be quoted. Benchmarks are deferred (user decision 2026-12-27; BACKLOG T98 to T103).
> Still valid laptop-scale numbers (Docker VM 8 GB): retrieval, job submit, chat and the stub.

# aiplane benchmark report

**Run of 2026-12-26/27 (UTC), `BENCH_SCALE=laptop`, one shape (G, production-like values plus `values-laptop.yaml`) on kind `aiplane-local`. Six of seven scenarios ran; the real-time scenario is pending a user decision, scaling stopped on disk, and parsing was not run (disk). The stub-only run (`bench/k6/8-stub.js`) and the chat end-to-end first token (5b) ran besides.**

## Setup

- Machine: Apple M1 Pro (aarch64), 16 GB RAM, 8 cores, macOS 26.5.2. Docker Desktop 27.4.0 VM: **8 GB RAM (7.7 GiB visible) / 8 CPUs, aarch64**. k6, the stub and every aiplane pod run inside this one VM on one kind worker node; no cloud.
- Versions: git `a942316` plus the bench changes of this commit (images were built from `cf77cea`, 2026-12-26; the source after it changed only harness files). Chart `aiplane-0.1.0` (appVersion 0.1.0), Helm v4.3.3 (helm release revision shown in the table below). kind v0.33.0, Kubernetes server v1.37.0 (host kubectl 1.30). k6 v2.4.0 (`grafana/k6:latest`, runs in a pod; the host's own k6 is not used). PostgreSQL 16.16 with pgvector (`pgvector/pgvector:pg16`, extension 1.0.0; tuned: shared_buffers 512 MB, limit 2 Gi). NATS 2.15.4 (JetStream, StatefulSet), Temporal 1.33.0, Centrifugo v6.10.6, Valkey 8.1.13 (Redis 7.4.12 also running), MinIO (chainguard), metrics-server v0.7.2. Images `aiplane-{retrieval-api,job-api,chat-api,worker,bridge,migrate,stubhost}:local`: arm64, 2026-12-26. **`aiplane-worker-parse:local` is the exception: the copy in the node dates from 2026-12-24, before T79, T80 and T86, and could not be rebuilt (disk). It served the jobs scenario; read those results with that in mind.**
- Replicas: 1 of everything at install. The HPAs of retrieval-api, chat-api and job-api (70% CPU, maximum 3, 3 and 2) scaled up under load, so those scenarios ran on 2 to 3 pods; the pod tables name every pod seen. Workers stay at 1.

## What is real and what is faked

- Real: aiplane's own services and workers, PostgreSQL with pgvector and RLS, Temporal, NATS, Centrifugo, Valkey, MinIO, the Kubernetes Services and the HPAs, the network inside the node.
- Faked: the host application and the model gateway are one stub (`deploy/stubhost`): tokens `bench-tNN-uM`, fixed principals and documents, generated PDFs, replies of a fixed length after a configured delay (`STUBHOST_GATEWAY_DELAY_S`; chat only for 5b: `STUBHOST_GATEWAY_DELAY_CHAT_ONLY=1`) at a token rate, hashed bag-of-words embeddings. Corpus: synthetic text, 20 tenants. No real identity provider, no real model, no real scans.

## Scale used against the full column

| knob | used (laptop) | full column |
| --- | --- | --- |
| corpus | 10,000 / 20,000 / 40,000 chunks, 20 tenants (HNSW index built at the end of seeding) | 50,000 / 100,000 / 200,000 chunks |
| WebSockets | 300 and 1,000 (scenario pending) | 1,000 and 5,000 |
| replicas | 1 and 2 (scaling stopped, no result) | 1, 2, 4 |
| retrieval virtual users | 5, 20, 40; ramp 20 s, soak 60 s | 10, 50, 200; 60 s and 300 s |

## Summary of this run

| scenario | verdict |
| --- | --- |
| 1 retrieval, target p95 < 500 ms | MET at 5 VUs on 10k, 20k and 40k chunks (p95 165, 97, 137 ms) and at 20 VUs on 10k (241 ms). MISSED at 20 VUs on 20k (507) and 40k (632), and at 40 VUs on every size (936 to 951). No errors. |
| 2 jobs, target submit p95 < 300 ms | Submit MET (valid). **The rest of this row is INVALID (stale parse image, 2026-12-24):**  (p95 106 ms at 10/s, p99 361 ms). Was reported as FAILED: the 200-page document and the 20-document upload both ended `failed` (`ParseLimitExceeded`, more than 1 GiB). Worker-kill recovery completed, but 378 s after the kill. |
| 3 fairness | **INVALID (stale image).** Measured; the on/off comparison is not conclusive (see its section). |
| 4 real-time, target zero durable messages lost | **PENDING DECISION.** Not run. Runner ready. |
| 5 chat | Measured: first token at the gateway 1.0 s; a turn 3.1 to 3.4 s. |
| 5b chat first token end to end, 3 VUs | e2e first token p50 2.25 s against 1.00 s at the gateway (2.2x the model delay; T84, unfixed). 75 turns, 0 errors. |
| 6 parsing | **NOT RUN: disk.** |
| 7 scaling | **NOT RUN: disk** (stopped at the 5 GB floor). |
| 8 stub alone | p50 62 ms, p95 105 ms, p99 137 ms for verify + principal + embedding at 40 VUs, 525 requests/s. |

## Bottleneck per scenario (a reading of the tables below)

- Retrieval: the VM's CPUs. At 40 VUs PostgreSQL peaked at 2.4 cores and the HPA put 3 retrieval pods at about 1 core each, plus k6 and the stub, on 8 shared cores; latency grows with VUs while throughput falls (139 requests/s at 20 VUs on 10k, 65 to 68 on 20k and 40k). The stub itself needs 105 ms p95 at 40 VUs alone (scenario 8): of a search's 936 to 951 ms that is a small part, but not zero, and part of the stub's cost comes from sharing the CPUs with k6.
- Jobs (the parse part is INVALID, stale image): submit is cheap (job-api, Temporal). The ingest path is limited by worker-parse (1.1 cores, 936 MiB peak against the 1 GiB limit of `parseMemoryMib`), which is also why those jobs failed.
- Fairness (INVALID, stale image): Temporal and the per-tenant cap (flood of 40 jobs: 278 s with fairness on). One worker pod, one Temporal.
- Chat: the stub's model delay (1 s) plus aiplane's own calls: a turn costs 3.1 s against a 1 s model (T84). chat-api CPU peaked at 0.45 core: not CPU bound at 10 VUs.
- Chat e2e: the router call before the answer call (T84).
- Stub alone: k6 itself (2.6 cores average) and the single stub process (1.1 cores peak).

## What cannot be concluded from a laptop

Anything about capacity or absolute latency of the product: the 8 GB VM, 8 shared CPUs and one node decide every number; k6, the stub, PostgreSQL and the services compete for the same cores, so a latency here is an upper bound for a dedicated database and a lower bound for nothing. Scale-out behaviour (replica steps, multi-node Temporal, Centrifugo behind a load balancer) is untested. The embedding model and the language model are fakes, so no real model latency, token cost or rate-limit behaviour appears. A 40,000-chunk corpus says little about 200,000 (HNSW recall and memory). TLS, real networks and an identity provider are absent. Landlock is not present in this kernel, so only seccomp sandboxing ran. Each variant ran once (85 s for retrieval), so run-to-run noise (visible in the 20k-chunk row, which is slower than 40k at 20 VUs on throughput) is not measured.

## Not fixed, by rule

Failures above are reported as found and were not tuned. Open lines are in `docs/dev/BACKLOG.md` (T98 to T104).

## Helm release and versions captured by the harness

> **Laptop scale.** The Docker VM has 7.7 GB of memory (a full-scale run wants 12 GB or more), so the corpus, connection counts, replica counts and load are scaled down (`BENCH_SCALE=laptop`, `bench/README.md`) until no pod is evicted. Read every number as a property of this setup, not as capacity of the product.

## Hardware and versions

- host: Darwin arm64
- python: 3.11.18
- docker memory gb: 7.7
- docker cpus: 8
- k6 on the host (not used; k6 ran in a pod): k6 v2.4.0 (commit/devel, go1.27.4, darwin/arm64)
- kubernetes: v1.37.0

- helm release: `[{"name":"aiplane","namespace":"aiplane","revision":"7","updated":"2026-12-27 01:27:51.724371 +0400 +04","status":"deployed","chart":"aiplane-0.1.0","app_version":"0.1.0"}]`

## What was faked

- Host application: `deploy/stubhost` (tokens `bench-tNN-uM`, fixed principals, generated PDFs). No real identity provider.
- Model gateway: the same stub; replies are fixed text of a configured length after a configured delay; embeddings are hashed bag-of-words vectors (deterministic).
- Corpus: synthetic text from a 157-word vocabulary, 20 tenants, access lists of four kinds (tenant-wide 60%, one group 25%, two named users 10%, two groups 5%).
- Temporal 1.33 on PostgreSQL, one pod; PostgreSQL, Valkey, NATS, Centrifugo, MinIO one pod each, in the same VM as the workload.
- Load generator: k6 in a pod of the same cluster, so Service load balancing is real and the network is the node's.
- Real-time publishing goes through the Centrifugo HTTP API (k6 cannot speak NATS), so the bridge is not on the measured path.

## Results against targets

| scenario | target | verdict |
| --- | --- | --- |
| retrieval | p95 < 500 ms | MISSED in c10000-vu40, c20000-vu20, c20000-vu40, c40000-vu20, c40000-vu40 |
| jobs | submit p95 < 300 ms | met in every variant |
| fairness | - | measured, no target stated (INVALID, stale image) |
| realtime | 0 durable messages lost | pending decision |
| chat | - | measured, no target stated |
| chat-e2e | - | measured, no target stated |
| parsing | - | not run: disk |
| scaling | - | not run: disk |
| stub | - | measured, no target stated |

## 1. Retrieval latency against corpus size and concurrency

Scale `laptop`, run 2026-12-26T20:56:44Z to 2026-12-26T21:15:00Z. Target: p95 < 500 ms.

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| c10000-vu20 | 107 | 241 | 418 | 139.58 | 0 | - | met |
| c10000-vu40 | 269 | 946 | 2067 | 93.53 | 0 | - | MISSED |
| c10000-vu5 | 50 | 165 | 344 | 63.16 | 0 | - | met |
| c20000-vu20 | 155 | 507 | 1602 | 67.67 | 0 | - | MISSED |
| c20000-vu40 | 331 | 936 | 1437 | 86.47 | 0 | - | MISSED |
| c20000-vu5 | 39 | 97 | 178 | 88.07 | 0 | - | met |
| c40000-vu20 | 212 | 632 | 997 | 65.43 | 0 | - | MISSED |
| c40000-vu40 | 336 | 951 | 1859 | 77.54 | 0 | - | MISSED |
| c40000-vu5 | 58 | 137 | 387 | 59.01 | 0 | - | met |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/centrifugo | 9 | 25 | 58 | 77 |
| aiplane-deps/minio | 7 | 32 | 87 | 93 |
| aiplane-deps/nats-0 | 8 | 31 | 20 | 25 |
| aiplane-deps/postgres-0 | 1217 | 2445 | 605 | 941 |
| aiplane-deps/redis | 13 | 31 | 4 | 5 |
| aiplane-deps/temporal | 62 | 132 | 138 | 151 |
| aiplane-deps/valkey | 11 | 42 | 6 | 6 |
| aiplane/aiplane-chat-api | 9 | 33 | 142 | 145 |
| aiplane/aiplane-job-api | 9 | 26 | 95 | 96 |
| aiplane/aiplane-retrieval-api | 442 | 1030 | 172 | 183 |
| aiplane/aiplane-worker-bulk | 9 | 33 | 132 | 136 |
| aiplane/aiplane-worker-interactive | 8 | 28 | 140 | 141 |
| aiplane/aiplane-worker-parse | 9 | 60 | 142 | 164 |
| aiplane/bench-k6 | 100 | 175 | 26 | 47 |
| aiplane/stubhost | 158 | 346 | 15 | 17 |

Bottleneck evidence: busiest by CPU: `aiplane-deps/postgres-0` (peak 2445 m); highest memory: `aiplane-deps/postgres-0` (peak 941 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

`failed` k6 exits are crossed thresholds (p95 > 500 ms), not errors: no request failed. The HPA scaled retrieval-api to 3 pods during the runs.

Cannot be concluded from a laptop: Absolute latency on another CPU, a real network, a real embedding model (the stub embeds in microseconds) or a corpus of real text. Only the shape of the curve and where the first pod saturates.

## 2. Jobs: submit latency, one 200-page document, a 20-document upload, worker-kill recovery

**INVALID (stale parse image of 2026-12-24) for `bulk20`, `doc200` and `recovery`; `submit` is valid. Numbers kept for the record only.**

Scale `laptop`, run 2026-12-26T21:28:59Z to 2026-12-26T21:44:20Z. Target: submit p95 < 300 ms.

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| bulk20 (INVALID, stale image) | 348076 | 348076 | 348076 | 0.00 | 1 | - | - |
| doc200 (INVALID, stale image) | 28235 | 28235 | 28235 | 0.04 | 1 | - | - |
| recovery (INVALID, stale image) | 402901 | 402901 | 402901 | 0.00 | 0 | worker kill recovery s 377.8 | - |
| submit | 21 | 106 | 361 | 8.64 | 0 | - | met |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/centrifugo | 10 | 20 | 59 | 62 |
| aiplane-deps/postgres-0 | 64 | 584 | 653 | 669 |
| aiplane-deps/redis | 11 | 21 | 3 | 6 |
| aiplane-deps/temporal | 109 | 930 | 137 | 228 |
| aiplane-deps/valkey | 10 | 28 | 8 | 8 |
| aiplane/aiplane-bridge | 7 | 53 | 62 | 63 |
| aiplane/aiplane-job-api | 233 | 233 | 100 | 103 |
| aiplane/aiplane-worker-bulk | 85 | 515 | 216 | 233 |
| aiplane/aiplane-worker-ingest | 10 | 34 | 135 | 137 |
| aiplane/aiplane-worker-parse | 428 | 1087 | 393 | 936 |
| aiplane/bench-k6 | 15 | 49 | 22 | 41 |
| aiplane/stubhost | 23 | 38 | 26 | 26 |

Bottleneck evidence: busiest by CPU: `aiplane/aiplane-worker-parse-879d779b6-hl6wx` (peak 1087 m); highest memory: `aiplane/aiplane-worker-parse-879d779b6-hl6wx` (peak 936 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

FAILED variants: `doc200` and `bulk20` ended in job state `failed`: every item (`pdf-200`, `pdf-10` to `pdf-29`) with `ParseLimitExceeded: parsing needed more than 1073741824 bytes of memory` (`config.parseMemoryMib` 1024 in `values-laptop.yaml`; the parse pod peaked at 936 MiB). The latency shown is the time to that failed end state, not a processing time. Parse ran on the parse image of 2026-12-24 (see Setup). Not fixed. `recovery`: the job completed after the bulk worker was deleted with grace 0; 377.8 s from the kill to completion (the model call lasts 60 s, the heartbeat timeout is 15 s).

Cannot be concluded from a laptop: Throughput of real model calls (the stub answers at once or after a fixed delay), a real object store, cross-node Temporal behaviour. Recovery time here is the heartbeat timeout plus rescheduling on one node.

## 3. Fairness: one tenant floods the bulk queue, another submits

**INVALID (stale parse image of 2026-12-24); numbers kept for the record only.**

Scale `laptop`, run 2026-12-26T21:46:36Z to 2026-12-26T21:55:45Z. Target: none stated (measured only).

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| fairness-off | 3178 | 3234 | 3245 | 0.06 | 0 | - | - |
| fairness-on | 3146 | 3308 | 3339 | 0.01 | 0 | - | - |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/centrifugo | 9 | 34 | 57 | 59 |
| aiplane-deps/postgres-0 | 57 | 212 | 681 | 697 |
| aiplane-deps/temporal | 122 | 411 | 246 | 246 |
| aiplane-deps/valkey | 10 | 25 | 8 | 8 |
| aiplane/aiplane-bridge | 154 | 154 | 63 | 63 |
| aiplane/aiplane-chat-api | 292 | 292 | 156 | 156 |
| aiplane/aiplane-job-api | 323 | 323 | 102 | 105 |
| aiplane/aiplane-retrieval-api | 176 | 271 | 65 | 67 |
| aiplane/aiplane-worker-bulk | 635 | 635 | 211 | 212 |
| aiplane/aiplane-worker-ingest | 572 | 572 | 137 | 143 |
| aiplane/aiplane-worker-interactive | 620 | 620 | 129 | 130 |
| aiplane/aiplane-worker-parse | 616 | 616 | 190 | 208 |
| aiplane/bench-k6 | 12 | 22 | 26 | 48 |
| aiplane/stubhost | 26 | 27 | 25 | 26 |

Bottleneck evidence: busiest by CPU: `aiplane/aiplane-worker-bulk-76b5d977b-pw7bm` (peak 635 m); highest memory: `aiplane-deps/postgres-0` (peak 697 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

Small tenant, median delay: 3146 ms with fairness on, 3178 ms with it off (1.0x).

Read with care: with fairness off the 40-job flood finished in 12 s, before the small tenant started (at 15 s), so that run had no contention and the two medians are not a comparison. With fairness on (cap 4 per tenant) the flood took 278 s and the small tenant still finished each job in about its unloaded time (3.1 s). `ops/s` here counts k6 iterations (2), not jobs.

Cannot be concluded from a laptop: That the same settings protect tenants on a real Temporal cluster with many workers; here one worker pod and one Temporal pod decide the order.

## 4. Real-time: WebSocket fan-out, reconnect storm, no durable message lost

PENDING DECISION. Not run: it depends on a user decision about how the bridge replicas are deployed. The runner (`bench/run.sh realtime`, `bench/k6/4-realtime.js`) is ready and unchanged.

Cannot be concluded from a laptop: Connection limits of Centrifugo behind a real load balancer, TLS cost, mobile networks. The publisher bypasses the bridge and NATS. k6 runs next to Centrifugo, so network latency is near zero.

## 5. Chat: first-token latency and throughput against the limiters

Scale `laptop`, run 2026-12-26T21:19:39Z to 2026-12-26T21:28:28Z. Target: none stated (measured only).

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| gateway-stream | 3083 | 3122 | 3186 | 5.49 | 0 | first token p95 ms 1002.7, gateway 429 0 | - |
| turn-aiplane-limit | 3115 | 3304 | 14710 | 2.48 | 0 | - | - |
| turn-gateway-429 | 2053 | 3367 | 4482 | 5.69 | 375 | - | - |
| turn-no-limit | 3201 | 3429 | 3579 | 2.67 | 0 | - | - |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/centrifugo | 12 | 29 | 62 | 64 |
| aiplane-deps/postgres-0 | 93 | 329 | 655 | 696 |
| aiplane-deps/redis | 10 | 24 | 4 | 6 |
| aiplane-deps/temporal | 129 | 129 | 135 | 142 |
| aiplane-deps/valkey | 12 | 49 | 7 | 8 |
| aiplane/aiplane-bridge | 46 | 244 | 60 | 60 |
| aiplane/aiplane-chat-api | 287 | 448 | 146 | 153 |
| aiplane/aiplane-job-api | 313 | 422 | 93 | 94 |
| aiplane/aiplane-retrieval-api | 156 | 319 | 61 | 61 |
| aiplane/aiplane-worker-bulk | 197 | 655 | 134 | 135 |
| aiplane/aiplane-worker-ingest | 73 | 575 | 129 | 131 |
| aiplane/aiplane-worker-interactive | 587 | 587 | 127 | 129 |
| aiplane/aiplane-worker-parse | 99 | 596 | 139 | 141 |
| aiplane/bench-k6 | 29 | 63 | 25 | 54 |
| aiplane/stubhost | 56 | 78 | 17 | 17 |

Bottleneck evidence: busiest by CPU: `aiplane/aiplane-worker-bulk-cb5d6b4f4-k62fz` (peak 655 m); highest memory: `aiplane-deps/postgres-0` (peak 696 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

`turn-gateway-429`: 375 of 501 turns failed (the gateway answers 429 and the turn is not retried; the threshold `bench_failed < 5%` crossed, as expected for a limiter test). `turn-aiplane-limit`: no errors, p99 14.7 s against p95 3.3 s. Each turn costs 3.1 to 3.4 s for a 1 s model delay (T84).

Cannot be concluded from a laptop: First-token latency of a real model: the stub sets it. aiplane's model client does not stream, so chat-api answers whole; the first token is measured at the gateway only.

## 5b. Chat: first token end to end (asker's Centrifugo channel) against the gateway's own first token

Scale `laptop`, run 2026-12-26T21:15:22Z to 2026-12-26T21:19:06Z. Target: none stated (measured only).

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| e2e | 3086 | 3183 | 3308 | 0.61 | 0 | - | - |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/centrifugo | 15 | 24 | 59 | 64 |
| aiplane-deps/postgres-0 | 195 | 1240 | 696 | 798 |
| aiplane-deps/temporal | 115 | 139 | 135 | 139 |
| aiplane-deps/valkey | 11 | 23 | 6 | 7 |
| aiplane/aiplane-bridge | 150 | 244 | 69 | 70 |
| aiplane/aiplane-chat-api | 266 | 440 | 158 | 161 |
| aiplane/aiplane-job-api | 262 | 429 | 104 | 105 |
| aiplane/aiplane-retrieval-api | 269 | 503 | 180 | 180 |
| aiplane/aiplane-worker-bulk | 634 | 686 | 133 | 136 |
| aiplane/aiplane-worker-ingest | 137 | 689 | 140 | 143 |
| aiplane/aiplane-worker-interactive | 668 | 668 | 140 | 140 |
| aiplane/aiplane-worker-parse | 54 | 553 | 139 | 139 |
| aiplane/bench-k6 | 24 | 29 | 49 | 49 |
| aiplane/stubhost | 41 | 240 | 17 | 24 |

Bottleneck evidence: busiest by CPU: `aiplane-deps/postgres-0` (peak 1240 m); highest memory: `aiplane-deps/postgres-0` (peak 798 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

3 VUs (users `u1` to `u3` of tenants `t1` to `t3`), 40 tokens, model delay 1 s on chat completions only. First token on the asker's channel: p50 2249 ms, p95 2410 ms. Gateway's own first token: p50 1002 ms. Overhead p50 1246 ms. Last delta p50 3060 ms.

Cannot be concluded from a laptop: First-token latency of a real model. Known: the end-to-end first token is about 2 to 3 times the model delay because of the router call (T84, unfixed).

## 6. Parsing pool: documents per minute per pod, behaviour at the limits

NOT RUN: disk. The parse image (2.4 GB) needs 16 GB free to build and the host had 9 GB. The node holds an image from 2026-12-24 that predates the current main; it was used by the jobs scenario only, and is not a valid subject for a memory measurement of the current code.

Cannot be concluded from a laptop: OCR speed on production CPUs or amd64, Landlock (this kernel has none, only seccomp ran), and memory behaviour of real scans.

## 7. Scaling: retrieval, chat and workers at 1, 2, 4 replicas

NOT RUN: disk. Started, then stopped by hand when free host disk fell under the 5 GB floor (it fell from 8.6 GB to 2.9 GB during the jobs, fairness and scaling runs; cause not identified). No replica step produced a result.

Cannot be concluded from a laptop: Linear scaling: replicas share one 8 GB VM and the same CPUs, so a flat or falling curve may be the laptop, not the code.

## 8. Stub host alone: verify + principal + embedding, the stub's share of a search

Scale `laptop`, run 2026-12-26T20:54:49Z to 2026-12-26T20:56:22Z. Target: none stated (measured only).

| variant | p50 ms | p95 ms | p99 ms | ops/s | errors | details | target |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| stub | 62 | 105 | 137 | 525.33 | 0 | - | - |

CPU and memory per workload over the whole scenario (`kubectl top`, every 5 s; the highest value of any pod of the workload, the average column is the highest per-pod average; k6 pod excluded from the bottleneck line):

| pod | CPU avg m | CPU peak m | memory avg MiB | memory peak MiB |
| --- | ---: | ---: | ---: | ---: |
| aiplane-deps/postgres-0 | 18 | 32 | 121 | 124 |
| aiplane-deps/temporal | 42 | 75 | 110 | 110 |
| aiplane/bench-k6 | 2624 | 3622 | 91 | 103 |
| aiplane/stubhost | 693 | 1103 | 14 | 15 |

Bottleneck evidence: busiest by CPU: `aiplane/stubhost-554fdbc495-zng6w` (peak 1103 m); highest memory: `aiplane/aiplane-worker-parse-879d779b6-fgj98` (peak 163 MiB). Naming the bottleneck is a reading of this table and the variant rows, not computed.

Cannot be concluded from a laptop: Anything about aiplane: this is the fake host only. It bounds how much of scenario 1 is the stub.
