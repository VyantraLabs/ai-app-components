# aiplane benchmark report

> **Laptop scale.** The Docker VM has 8 GB (the machine this was prepared on; no run has measured it yet) of memory (a full-scale run wants 12 GB or more), so the corpus, connection counts, replica counts and load are scaled down (`BENCH_SCALE=laptop`, `bench/README.md`) until no pod is evicted. Read every number as a property of this setup, not as capacity of the product.

## Hardware and versions

No run yet.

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
| retrieval | p95 < 500 ms | no result |
| jobs | submit p95 < 300 ms | no result |
| fairness | - | no result |
| realtime | 0 durable messages lost | no result |
| chat | - | no result |
| parsing | - | no result |
| scaling | - | no result |

## 1. Retrieval latency against corpus size and concurrency

No result yet: `bench/run.sh retrieval`.

Cannot be concluded from a laptop: Absolute latency on another CPU, a real network, a real embedding model (the stub embeds in microseconds) or a corpus of real text. Only the shape of the curve and where the first pod saturates.

## 2. Jobs: submit latency, one 200-page document, a 20-document upload, worker-kill recovery

No result yet: `bench/run.sh jobs`.

Cannot be concluded from a laptop: Throughput of real model calls (the stub answers at once or after a fixed delay), a real object store, cross-node Temporal behaviour. Recovery time here is the heartbeat timeout plus rescheduling on one node.

## 3. Fairness: one tenant floods the bulk queue, another submits

No result yet: `bench/run.sh fairness`.

Cannot be concluded from a laptop: That the same settings protect tenants on a real Temporal cluster with many workers; here one worker pod and one Temporal pod decide the order.

## 4. Real-time: WebSocket fan-out, reconnect storm, no durable message lost

No result yet: `bench/run.sh realtime`.

Cannot be concluded from a laptop: Connection limits of Centrifugo behind a real load balancer, TLS cost, mobile networks. The publisher bypasses the bridge and NATS. k6 runs next to Centrifugo, so network latency is near zero.

## 5. Chat: first-token latency and throughput against the limiters

No result yet: `bench/run.sh chat`.

Cannot be concluded from a laptop: First-token latency of a real model: the stub sets it. aiplane's model client does not stream, so chat-api answers whole; the first token is measured at the gateway only.

## 6. Parsing pool: documents per minute per pod, behaviour at the limits

No result yet: `bench/run.sh parsing`.

Cannot be concluded from a laptop: OCR speed on production CPUs or amd64, Landlock (this kernel has none, only seccomp ran), and memory behaviour of real scans.

## 7. Scaling: retrieval, chat and workers at 1, 2, 4 replicas

No result yet: `bench/run.sh scaling`.

Cannot be concluded from a laptop: Linear scaling: replicas share one 8 GB VM and the same CPUs, so a flat or falling curve may be the laptop, not the code.
