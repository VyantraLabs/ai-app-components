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
| 2 jobs, target submit p95 < 300 ms | Submit MET (p95 106 ms at 10/s, p99 361 ms). **FAILED:** the 200-page document and the 20-document upload both ended `failed` (`ParseLimitExceeded`, more than 1 GiB). Worker-kill recovery completed, but 378 s after the kill. |
| 3 fairness | Measured; the on/off comparison is not conclusive (see its section). |
| 4 real-time, target zero durable messages lost | **PENDING DECISION.** Not run. Runner ready. |
| 5 chat | Measured: first token at the gateway 1.0 s; a turn 3.1 to 3.4 s. |
| 5b chat first token end to end, 3 VUs | e2e first token p50 2.25 s against 1.00 s at the gateway (2.2x the model delay; T84, unfixed). 75 turns, 0 errors. |
| 6 parsing | **NOT RUN: disk.** |
| 7 scaling | **NOT RUN: disk** (stopped at the 5 GB floor). |
| 8 stub alone | p50 62 ms, p95 105 ms, p99 137 ms for verify + principal + embedding at 40 VUs, 525 requests/s. |

## Bottleneck per scenario (a reading of the tables below)

- Retrieval: the VM's CPUs. At 40 VUs PostgreSQL peaked at 2.4 cores and the HPA put 3 retrieval pods at about 1 core each, plus k6 and the stub, on 8 shared cores; latency grows with VUs while throughput falls (139 requests/s at 20 VUs on 10k, 65 to 68 on 20k and 40k). The stub itself needs 105 ms p95 at 40 VUs alone (scenario 8): of a search's 936 to 951 ms that is a small part, but not zero, and part of the stub's cost comes from sharing the CPUs with k6.
- Jobs: submit is cheap (job-api, Temporal). The ingest path is limited by worker-parse (1.1 cores, 936 MiB peak against the 1 GiB limit of `parseMemoryMib`), which is also why those jobs failed.
- Fairness: Temporal and the per-tenant cap (flood of 40 jobs: 278 s with fairness on). One worker pod, one Temporal.
- Chat: the stub's model delay (1 s) plus aiplane's own calls: a turn costs 3.1 s against a 1 s model (T84). chat-api CPU peaked at 0.45 core: not CPU bound at 10 VUs.
- Chat e2e: the router call before the answer call (T84).
- Stub alone: k6 itself (2.6 cores average) and the single stub process (1.1 cores peak).

## What cannot be concluded from a laptop

Anything about capacity or absolute latency of the product: the 8 GB VM, 8 shared CPUs and one node decide every number; k6, the stub, PostgreSQL and the services compete for the same cores, so a latency here is an upper bound for a dedicated database and a lower bound for nothing. Scale-out behaviour (replica steps, multi-node Temporal, Centrifugo behind a load balancer) is untested. The embedding model and the language model are fakes, so no real model latency, token cost or rate-limit behaviour appears. A 40,000-chunk corpus says little about 200,000 (HNSW recall and memory). TLS, real networks and an identity provider are absent. Landlock is not present in this kernel, so only seccomp sandboxing ran. Each variant ran once (85 s for retrieval), so run-to-run noise (visible in the 20k-chunk row, which is slower than 40k at 20 VUs on throughput) is not measured.

## Not fixed, by rule

Failures above are reported as found and were not tuned. Open lines are in `docs/dev/BACKLOG.md` (T98 to T104).

## Helm release and versions captured by the harness
