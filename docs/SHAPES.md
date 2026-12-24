# Pick your shape

A shape is a values file that turns on only the components one use needs. The chart installs nothing a shape does not name, and renders a dependency's settings, Secret references and NetworkPolicy egress only while an enabled component uses it. Chart mechanics (flags, Secrets, upgrade order): `deploy/README.md`, "Deployment shapes". Local kind test bed: `deploy/local/README.md`, smoke scripts: `deploy/local/smoke/README.md`.

Evidence: every shape was installed and smoke-tested on a local kind cluster (below). No shape has run on a cloud cluster; the three platform files say "never installed on a cluster" and that is still true.

## The install command

```
helm install aiplane deploy/helm/aiplane -n aiplane --create-namespace \
  -f deploy/helm/aiplane/values-onprem.yaml \
  -f deploy/helm/aiplane/shapes/local.yaml \
  -f deploy/helm/aiplane/shapes/<shape file> \
  --set-file files.platformConfig=config/default.yaml --wait
```

`shapes/local.yaml` is the local kind overlay (local images with `pullPolicy: Never`, dependencies in the `aiplane-deps` namespace, the stub host, plain Secrets, every component off). For a real cluster replace `local.yaml` with your own overlay: image repository and tag or digests, `config.gatewayUrl`, `config.temporalAddress`, `config.centrifugoApiUrl`, `files.hostPorts`, the `network.egress` peers, and `components.<name>.enabled: false` for every component (the shape files only switch components on). Use `values-aws.yaml` or `values-azure.yaml` instead of `values-onprem.yaml` on those clouds.

## The shapes

| | Shape | File (`deploy/helm/aiplane/shapes/`) | Deploys | Needs | Must not need |
| --- | --- | --- | --- | --- | --- |
| A | Retrieval only | `retrieval-only.yaml` | retrieval-api, migrate Job | PostgreSQL (pgvector); the host and model gateway | Temporal, cache, NATS, Centrifugo, MinIO |
| B | Durable jobs | `durable-jobs.yaml` | job-api, worker-interactive, worker-bulk, migrate Job | PostgreSQL, Temporal, cache; `config.events: "off"` | NATS, Centrifugo, MinIO. `allowWorkersWithoutParse: true`: no job here parses a document |
| C | Realtime | `realtime.yaml` | bridge | Centrifugo, cache, NATS | PostgreSQL (no migrate Job) |
| D | Connectors library | `connectors-library.yaml` | no pod: two ConfigMaps and the default-deny policy | nothing | everything. Connectors are a library inside the host; skip the chart if you prefer |
| E | Chat | `chat.yaml` | chat-api, retrieval-api, bridge, migrate Job | PostgreSQL, cache, NATS, Centrifugo | Temporal, MinIO |
| F | Document pipeline | `document-pipeline.yaml` | retrieval-api, job-api, worker-interactive, worker-bulk, worker-ingest, worker-parse, migrate Job | PostgreSQL, Temporal, cache, MinIO or S3 for staging (Secret `aiplane-staging-s3`); `config.events: "off"` | NATS, Centrifugo |
| G | Everything | `everything.yaml` | all eight components, migrate Job, staging bucket | all of the above | nothing; same Deployments as `values-onprem.yaml` alone |

"Needs" and "Must not need" for A to C, E and F are what the shape tests assert (`tests/deploy/test_shapes.py`: exact components, no unneeded dependency) and what the local run showed (dependencies the shape must not need were scaled to 0 for the whole smoke run).

Source routes and sync also need `files.connectorManifests`; no shape sets it. Always needed: Secret `aiplane-host-api` (`token`) and, per component, its database Secret.

### Combining shapes

- Shape files are additive: `-f a -f b` gives the union of their components. 21 pairs (all pairs of the seven shapes) are tested as a render test (`tests/deploy/test_shapes.py`, `test_any_two_shapes_merge_into_the_union`); no pair was installed on the kind cluster.
- `config.events: "off"` (B, F) renders `AIPLANE_EVENTS=off`, no NATS Secret and no NATS egress for the workers, but only while the bridge is disabled. Add a bridge (C or E) to a job shape and NATS comes back through `config.events`. If your host consumes job events from NATS itself, keep `config.events` on (`docs/DECISIONS.md`, 2026-12-24).
- A shape without `worker-parse` (B) sets `allowWorkersWithoutParse`; add F to parse documents.

### Database roles that must exist before install

The migrate Job grants to roles that already exist and does not create them. Create them first (`docs/STAGING-RUNBOOK.md` section 5, role SQL; attributes `LOGIN NOSUPERUSER NOBYPASSRLS`), with a Secret `aiplane-<role>-db` (key `url`) for each component you enable:

| Role | Secret | Used by |
| --- | --- | --- |
| `aiplane_owner` | `aiplane-owner-db` | migrate Job |
| `aiplane_retrieval` | `aiplane-retrieval-db` | retrieval-api (A, E, F, G) |
| `aiplane_job` | `aiplane-job-db` | job-api (B, F, G); the Secret is optional in the chart, see the trap below |
| `aiplane_worker` | `aiplane-worker-db` | worker-interactive, worker-bulk, worker-ingest (B, F, G) |
| `aiplane_chat` | `aiplane-chat-db` | chat-api (E, G) |
| `aiplane_parse` | `aiplane-parse-db` | worker-parse (F, G) |

Fixed (T69): the chart injects `AIPLANE_PG_URL` into job-api and renders its PostgreSQL egress together, only with `files.connectorManifests` or `--set components.job-api.database=true`. Creating `aiplane-job-db` alone changes nothing (the chart cannot see a Secret); set the flag when you create it.

## Measured on the local kind run (v0.2.0)

kind on Docker Desktop (arm64), Calico, 8 GB node, one shape installed at a time, install with `--wait`. Time to ready from `deploy/local/smoke/shape-*.sh`:

| Shape | Time to ready | Smoke | What the smoke script showed |
| --- | --- | --- | --- |
| A | 15 s | PASS | alice sees `salaries`, bob does not, a user of another tenant sees nothing |
| B | 23 s | PASS | worker SIGKILLed mid-run; the same job id completed on the new pod (about 300 s later) |
| C | 6 s | PASS | WebSocket subscribe, NATS event to Centrifugo through the bridge, reconnect returned the 2 missed messages |
| D | 0 s | PASS | the connector harness example ran in the worker image: one call, one audit record |
| E | 11 s | PASS | answer over HTTP and over a Centrifugo WebSocket; bob's gateway requests never contained the salaries text; carol refused with 403 `not_a_session_member` |
| F | 30 s | PASS | docx, pptx and markdown parsed in worker-parse and indexed; alice sees 4 documents, bob 3, carol (other tenant) 0 |
| G | 156 s total, staged (migrate and worker-parse, other workers, APIs, bridge; one release) | PASS | F, E, B and C against the one install, plus the portability checks in `docs/RELEASE-0.1.md`, "Local kind run (v0.2.0)" |

Limits: not a cloud; Temporal `start-dev` in memory; a fake model gateway; a stub host; `StaticSessionContext` for E and G because there is no `session_context` HTTP adapter (T71). Details and gaps: `docs/RELEASE-0.1.md`.

## Library use

Not every use needs a deployment. `examples/` holds three standalone apps, each installable with one extra and each with its own test:

| Example | Extra |
| --- | --- |
| `examples/context-and-limiter` | `ctxbuild` |
| `examples/retrieval-inmemory` | `retrieval` |
| `examples/connector-harness` | `connectors` |

CI job `examples` installs aiplane with only that extra, runs `app.py` and the example's test (`.github/workflows/ci.yml`). It has not run on GitHub (README, "Checks"). Shape D is the cluster form of the connectors example.

## What differs per cloud

Read from `values-onprem.yaml`, `values-aws.yaml`, `values-azure.yaml` and the chart. All three say "never installed on a cluster".

| | On-premises | AWS (EKS) | Azure (AKS) |
| --- | --- | --- | --- |
| Identity | none. Secrets reach pods through the Secrets named in `values.yaml` | IRSA: you set `components.<name>.serviceAccountAnnotations: {eks.amazonaws.com/role-arn: <arn>}` per component; the file only documents it | workload identity: the file sets pod label `azure.workload.identity/use: "true"` on every pod except worker-parse (the chart removes it there); you set `{azure.workload.identity/client-id: <id>}` per component. worker-parse accepts no cloud identity on any platform (the chart fails if you set annotations on it) |
| Object storage for staging | S3-compatible, e.g. MinIO: `config.stagingS3Bucket` and `config.stagingS3Endpoint`, keys in Secret `aiplane-staging-s3` | S3: `config.stagingS3Bucket`, endpoint left empty (boto3 default); worker-parse has no cloud identity, so it uses static keys from `aiplane-staging-s3` | no Azure Blob adapter exists. The only staging implementation is `S3StagingBlobs` (boto3, `retrieval/sources/staging_s3.py`). On Azure, staging needs an S3-compatible endpoint (for example MinIO in the cluster); without a bucket, staged bytes stay in PostgreSQL |
| Ingress | `className: nginx`; API ingress allowed from namespace `ingress-nginx` | `className: alb` (AWS Load Balancer Controller, name unverified); API ingress allowed from the VPC CIDR placeholder `10.0.0.0/16` | `className: webapprouting.kubernetes.azure.com` (name unverified); API ingress allowed from namespace `app-routing-system`. In every case `ingress.enabled` is false by default and you list `ingress.routes` |
| Cache | Valkey (secret `aiplane-redis`, key `url`); Redis works too | Valkey (ElastiCache for Valkey or in cluster) | Redis (Azure Cache for Redis or Azure Managed Redis), e.g. `rediss://<name>.redis.cache.windows.net:6380` |
| Secrets | `externalSecrets.enabled: true`, `ClusterSecretStore` `vault`; set false for hand-made Secrets | ExternalSecrets, store `aws-secrets-manager` | ExternalSecrets, store `azure-key-vault` |
| NetworkPolicy peers | all examples; replace each | all examples; replace each | all examples; replace each |

The Valkey default and a Redis swap were both run on kind (see below); neither was run with a cloud's managed cache.

## Known gaps found by the local run

- Optional-secret trap (T69): fixed; `components.job-api.database` switches job-api's PostgreSQL URL and egress together.
- Slow worker recovery (T70): after a worker kill the job finishes about 300 s later, and `GET /v1/jobs/{id}` blocks while no worker pod is up.
- No HTTP adapter for the `session_context` port (T71): E and G pin the audience with `StaticSessionContext`.
- A source sync cannot be started through the job API against a local host (T72): upload sources are refused (422), link and connector sources need https and public IPs.
- Landlock, PDF and OCR, and the 3 GiB memory kill could not be run on Docker Desktop (T63).
- The Redis flavour was not run as one continuous smoke and the swap back to Valkey was not re-smoked (T74).
- Local-only: the stub host, `shapes/local.yaml` lowers worker requests so a rolling-update surge pod fits an 8 GB node.


Note: `shapes/local.yaml` defaults the image tag to `dev` (the `build.sh` default); the kind smoke scripts in `deploy/local/smoke/` pass `--set image.tag=local` because `deploy/local/build-images.sh` tags images `local`.
