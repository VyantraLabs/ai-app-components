# Pick your shape

A shape is a values file that turns on only the components one use needs. The chart installs nothing a shape does not name, and renders a dependency's settings, Secret references and NetworkPolicy egress only while an enabled component uses it. Chart mechanics (flags, Secrets, upgrade order): `deploy/README.md`, "Deployment shapes". Local kind test bed: `deploy/local/README.md`, smoke scripts: `deploy/local/smoke/README.md`.

Evidence: every shape was installed and smoke-tested on a local kind cluster (below); every command block in "Try a shape on the local kind cluster" was run as written for all seven shapes. No shape has run on a cloud cluster; the three platform files say "never installed on a cluster" and that is still true.

## The install command

```
helm install aiplane deploy/helm/aiplane -n aiplane --create-namespace \
  -f deploy/helm/aiplane/values-onprem.yaml \
  -f deploy/helm/aiplane/shapes/local.yaml \
  -f deploy/helm/aiplane/shapes/<shape file> \
  --set image.tag=local \
  --set-file files.platformConfig=config/default.yaml --wait
```

Run it from the repository root. It only works after the prerequisites in "Try a shape on the local kind cluster" below: the images (`deploy/local/build-images.sh`), the database roles and Secrets, and the stub host. Without them `--wait` ends in `ErrImageNeverPull` (no `:dev` image; the local build tags `local`) or in a Pod waiting for a missing Secret.

`shapes/local.yaml` is the local kind overlay (local images with `pullPolicy: Never`, dependencies in the `aiplane-deps` namespace, the stub host, plain Secrets, every component off). Shapes E and G also need `-f deploy/local/smoke/hostports-session.yaml` (the `session_context` port; without it a chat turn is refused). For a real cluster replace `local.yaml` with your own overlay: image repository and tag or digests, `config.gatewayUrl`, `config.temporalAddress`, `config.centrifugoApiUrl`, `files.hostPorts`, the `network.egress` peers, and `components.<name>.enabled: false` for every component (the shape files only switch components on). Use `values-aws.yaml` or `values-azure.yaml` instead of `values-onprem.yaml` on those clouds.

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

The migrate Job grants to roles that already exist and does not create them. Create them first (`docs/dev/STAGING-RUNBOOK.md` section 5, role SQL; attributes `LOGIN NOSUPERUSER NOBYPASSRLS`), with a Secret `aiplane-<role>-db` (key `url`) for each component you enable:

| Role | Secret | Used by |
| --- | --- | --- |
| `aiplane_owner` | `aiplane-owner-db` | migrate Job |
| `aiplane_retrieval` | `aiplane-retrieval-db` | retrieval-api (A, E, F, G) |
| `aiplane_job` | `aiplane-job-db` | job-api (B, F, G), only with `components.job-api.database=true` or connector manifests (below) |
| `aiplane_worker` | `aiplane-worker-db` | worker-interactive, worker-bulk, worker-ingest (B, F, G) |
| `aiplane_chat` | `aiplane-chat-db` | chat-api (E, G) |
| `aiplane_parse` | `aiplane-parse-db` | worker-parse (F, G) |

Fixed (T69): the chart injects `AIPLANE_PG_URL` into job-api and renders its PostgreSQL egress together, only with `files.connectorManifests` or `--set components.job-api.database=true`. Creating `aiplane-job-db` alone changes nothing (the chart cannot see a Secret): job-api stays Ready and serves `/v1/jobs`, but has no PostgreSQL URL and no transcript route. Set the flag when you want the URL (transcript route, connectors).

## Try a shape on the local kind cluster

Run every block from the repository root, in order. The cluster and its dependencies (`deploy/local/up.sh`, `deploy/local/deps.sh up`) and the images (`deploy/local/build-images.sh slim`, then `stubhost`; `parse` as well for F and G) must exist. One shape at a time: the node has 8 GB.

```bash step=variables
export CTX=kind-aiplane-local NS=aiplane DB=aiplane_demo
export SHAPE=retrieval-only        # a file name in deploy/helm/aiplane/shapes/ without .yaml
export EXTRA=""                    # E and G: EXTRA="-f deploy/local/smoke/hostports-session.yaml"
export ALICE_TOKEN=dev-alice CAROL_TOKEN=dev-carol   # the stub host's fixed dev tokens (deploy/stubhost), not credentials
kc() { kubectl --context "$CTX" "$@"; }
psql_su() { kc -n aiplane-deps exec -i postgres-0 -- psql -U aiplane -v ON_ERROR_STOP=1 -q "$@"; }
```

Roles are cluster-wide: create them once (idempotent). Password is the role name plus `-dev`, the public dev value.

```bash step=roles
for r in owner retrieval job worker chat parse; do
  psql_su -d aiplane -c "DO \$\$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='aiplane_$r') THEN CREATE ROLE aiplane_$r LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD 'aiplane_$r-dev'; END IF; END \$\$;"
done
```

Database, namespace, Secrets and the stub host (the host and gateway stand-in, `deploy/stubhost/README.md`). Every Secret is created for every shape; a shape reads only what its components use.

```bash step=prerequisites
psql_su -d aiplane -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB OWNER aiplane_owner"
psql_su -d $DB -c "CREATE EXTENSION IF NOT EXISTS vector"
kc create namespace $NS
for r in owner retrieval job worker chat parse; do
  kc -n $NS create secret generic aiplane-$r-db --from-literal=url="postgresql://aiplane_$r:aiplane_$r-dev@postgres.aiplane-deps.svc:5432/$DB"
done
kc -n $NS create secret generic aiplane-redis --from-literal=url=redis://valkey.aiplane-deps.svc:6379
kc -n $NS create secret generic aiplane-nats --from-literal=url=nats://nats.aiplane-deps.svc:4222
kc -n $NS create secret generic aiplane-centrifugo --from-literal=api-key=dev-api-key-change-me
kc -n $NS create secret generic aiplane-host-api --from-literal=token=stub-token
kc -n $NS create secret generic aiplane-staging-s3 --from-literal=access-key-id=aiplane --from-literal=secret-access-key=aiplane-dev-secret
kc -n $NS apply -f deploy/local/smoke/stubhost.yaml
kc -n $NS rollout status deploy/stubhost --timeout=120s
```

Install (the command above, with the variables):

```bash step=install
helm --kube-context $CTX install aiplane deploy/helm/aiplane -n $NS \
  -f deploy/helm/aiplane/values-onprem.yaml \
  -f deploy/helm/aiplane/shapes/local.yaml \
  -f deploy/helm/aiplane/shapes/$SHAPE.yaml $EXTRA \
  --set image.tag=local \
  --set-file files.platformConfig=config/default.yaml --wait --timeout 8m
kc -n $NS get pods
```

Check it answers. The token `dev-alice` belongs to tenant `acme` (stub host). Shape C has no HTTP service: look at the pod. Shape D has no pod.

```bash step=check-retrieval-api
kubectl --context $CTX -n $NS port-forward svc/aiplane-retrieval-api 8081:8080 >/dev/null & PF=$!; sleep 3
curl -s -o /dev/null -w "readyz %{http_code}\n" localhost:8081/readyz
curl -s -w "\nsearch %{http_code}\n" -X POST localhost:8081/v1/search -H "authorization: Bearer $ALICE_TOKEN" -H 'content-type: application/json' -d '{"query":"salary bands","k":3}'
kill $PF
```

```bash step=check-job-api
kubectl --context $CTX -n $NS port-forward svc/aiplane-job-api 8082:8080 >/dev/null & PF=$!; sleep 3
curl -s -o /dev/null -w "readyz %{http_code}\n" localhost:8082/readyz
curl -s -w "\njob %{http_code}\n" -X POST localhost:8082/v1/jobs -H "authorization: Bearer $ALICE_TOKEN" -H 'content-type: application/json' \
  -d '{"type":"translation","idempotency_key":"doc-check","inputs":{"artifacts":[{"artifact_id":"a1","tenant_id":"acme","type":"note","language":"en","content":{"title":"Hello","body":"World"}}],"language":"fr"}}'
curl -s -w "\nstatus %{http_code}\n" localhost:8082/v1/jobs/acme:translation:doc-check -H "authorization: Bearer $ALICE_TOKEN"
kill $PF
```

```bash step=check-chat-api
kubectl --context $CTX -n $NS port-forward svc/aiplane-chat-api 8083:8080 >/dev/null & PF=$!; sleep 3
curl -s -o /dev/null -w "readyz %{http_code}\n" localhost:8083/readyz
curl -s -w "\nchat %{http_code}\n" -X POST localhost:8083/v1/chat/turns -H "authorization: Bearer $ALICE_TOKEN" -H 'content-type: application/json' \
  -d '{"conversation_id":"c1","session_id":"s-acme","message":"hello"}'
curl -s -w "\nnon-member %{http_code}\n" -X POST localhost:8083/v1/chat/turns -H "authorization: Bearer $CAROL_TOKEN" -H 'content-type: application/json' \
  -d '{"conversation_id":"c2","session_id":"s-acme","message":"hello"}'
kill $PF
```

```bash step=check-pods
kc -n $NS get pods --no-headers
kc -n $NS get cm
```

Uninstall and clean up (the database and the namespace are yours, nothing else is touched):

```bash step=uninstall
helm --kube-context $CTX uninstall aiplane -n $NS --wait
kc delete namespace $NS --wait=true
psql_su -d aiplane -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)"
```

Which checks fit which shape: A `retrieval-api`; B `job-api`; C `check-pods` (bridge Ready, it has no service); D `check-pods` (two ConfigMaps, no pod); E `retrieval-api` and `chat-api` (EXTRA set); F `retrieval-api` and `job-api`; G all of them (EXTRA set). Shape F also needs `deploy/local/build-images.sh parse`; for the stub's PDF, OCR and memory-limit checks run `deploy/local/smoke/shape-f.sh`.

## Measured on the local kind run (v0.2.0)

kind on Docker Desktop (arm64), Calico, 8 GB node, one shape installed at a time, install with `--wait`. Time to ready from `deploy/local/smoke/shape-*.sh`:

| Shape | Time to ready | Smoke | What the smoke script showed |
| --- | --- | --- | --- |
| A | 15 s | PASS | alice sees `salaries`, bob does not, a user of another tenant sees nothing |
| B | 17 to 23 s | PASS | worker SIGKILLed mid model call; the same job id completed on the new pod 18, 19, 21, 23 s later (heartbeat timeout 15 s; was about 300 s). With no worker pod up, `GET /v1/jobs/{id}` answered in 2.1 to 2.4 s with `source: describe` |
| C | 6 s | PASS | WebSocket subscribe, NATS event to Centrifugo through the bridge, reconnect returned the 2 missed messages |
| D | 0 s | PASS | the connector harness example ran in the worker image: one call, one audit record |
| E | 11 to 41 s (41 s with a cold image) | PASS | audience from the stub through the `http` session adapter: answer over HTTP and over a Centrifugo WebSocket; bob's gateway requests never contained the salaries text; carol refused with 403 `not_a_session_member`; an empty-audience session and an unknown session 403, a session lookup answering 500 and the stub scaled to 0 give 503 (status only for the scaled-to-0 case); no gateway chat request for the other refused turns |
| F | 22 to 30 s | PASS | docx, pptx and markdown parsed in worker-parse and indexed; alice sees 4 documents, bob 3, carol (other tenant) 0. Also a text PDF (page anchors, heading paths), a scanned PDF through Docling OCR in the sandboxed child (pod egress has no internet; the models are in the image), found by alice and not by bob, and the memory kill: limit 1900 MiB, large scan item failed with `ParseLimitExceeded`, pod Ready, 0 restarts, next document parsed |
| G | 80 s total, staged (migrate and worker-parse, other workers, APIs, bridge; one release; first run 156 s) | PASS | F, E, B and C against the one install, plus the portability checks in `docs/releases/RELEASE-0.1.md`, "Local kind run (v0.2.0)" |

Limits: not a cloud; Temporal 1.33 on PostgreSQL, one pod; a fake model gateway; a stub host. E and G take the session audience from the stub through the `http` adapter of the `session_context` port (`StaticSessionContext` remains an option, `deploy/local/smoke/hostports-session.yaml`). Landlock did not run (kernel 6.10.14-linuxkit has none; the parse pod reports `landlock: False` and does not require it with `parseSlots` 1). Details and gaps: `docs/releases/RELEASE-0.1.md`.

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

- Optional-secret trap (T69): fixed; `components.job-api.database` switches job-api's PostgreSQL URL and egress together. Checked on B and F with an `aiplane-job-db` Secret present.
- Slow worker recovery (T70): fixed; model calls heartbeat (15 s timeout), a killed worker's job finishes 18 to 23 s later, and `GET /v1/jobs/{id}` answers from Temporal's record (`source: describe`, state and result refs only, no items) when no worker pod is up. The full status in PostgreSQL is T75.
- `session_context` (T71): HTTP adapter, fail closed (no audience 403, host error 503); `StaticSessionContext` is no longer the only option. The `principal_resolver` and `document_source` adapters do not yet refuse the ids `.` and `..` (T76).
- A source sync cannot be started through the job API against a local host (T72): upload sources are refused (422), link and connector sources need https and public IPs.
- Landlock, and the same checks on amd64, could not be run on Docker Desktop (T63). PDF parsing, Docling OCR and the parse memory kill did run (shape F, seccomp only).
- The Redis flavour was not run as one continuous smoke and the swap back to Valkey was not re-smoked (T74).
- Local-only: the stub host, `shapes/local.yaml` lowers worker requests so a rolling-update surge pod fits an 8 GB node.

Note: `shapes/local.yaml` defaults the image tag to `dev` (the `build.sh` default); `deploy/local/build-images.sh` tags images `local`, so the commands here and the smoke scripts pass `--set image.tag=local`.
