# Deploying aiplane

Images: `deploy/docker/`. Kubernetes: the chart in `deploy/helm/aiplane/`. Local development: `deploy/compose/`.

Step-by-step staging deployment on AKS (build, push, secrets, values, migration, install, smoke test): `docs/dev/STAGING-RUNBOOK.md`.

**Status (2026-12-20):** the images were built and their entrypoints run on Docker 27.4.0, linux/arm64 (the two worker images as they are now, the others before the worker split). The chart passes `helm lint` and `helm template` (helm v4.3.3) for the three platform files. Nothing was pushed or installed on a cluster, and no amd64 image was built. See "Checked" and "Not verified".

## Images

One `Dockerfile` and a build argument, not one Dockerfile per service. The seven images differ only in which optional-dependency groups they install (`EXTRAS`); the command comes from the chart, so a second Dockerfile would be a copy that can drift. `deploy/docker/build.sh` is the single place that lists image name and extras, and a test compares that list with the entrypoint table in `docs/DECISIONS.md`.

```
deploy/docker/build.sh 0.1.0      # builds aiplane-<name>:0.1.0 for every image, from the repository root
docker run --rm --name aiplane-worker --label com.docker.compose.project=aiplane aiplane-worker:0.1.0 aiplane.services.worker interactive   # aiplane-worker-parse for ingest and parse
```

| Image | Extras | Used by |
| --- | --- | --- |
| aiplane-retrieval-api | retrieval | retrieval API |
| aiplane-job-api | genflow, limiter, connectors | job API |
| aiplane-chat-api | agents, retrieval, ctxbuild, limiter, realtime, connectors | chat API |
| aiplane-worker | genflow, retrieval, ctxbuild, limiter, bus, connectors | interactive and bulk workers |
| aiplane-worker-parse | the same plus parsing, with the Docling models | ingest and parse workers |
| aiplane-bridge | realtime, bus, limiter | bridge |
| aiplane-migrate | retrieval, genflow, speech, connectors, agents | migration Job (it imports every component's schema module) |

Build stage installs with `uv` into `/opt/venv`, taking the CPU build of torch (`--torch-backend=cpu`, from download.pytorch.org; docling pulls torch, and the PyPI Linux wheel adds NVIDIA CUDA libraries); the final stage is a fresh `python:3.11-slim-bookworm` that receives only the venv. No compiler, no `uv`, no `pip` executable (the base image's copy is uninstalled, though its bytes remain in the base layer, as do the wheels bundled with `ensurepip`; torch brings `setuptools` into the parsing venv), no source tree; `apt-get` and `dpkg` from Debian remain. UID/GID 10001, `ENTRYPOINT ["python", "-m"]`, nothing writes outside `/tmp`. No configuration or secret is in the image.

Docling models: an image whose extras include `parsing` downloads the layout, table-structure and OCR models at build time (`docling-tools models download`) into `/opt/docling-models`; the image sets `DOCLING_ARTIFACTS_PATH` and `HF_HUB_OFFLINE=1`, so PDF parsing needs no egress and writes nothing. The build needs network access to Hugging Face and modelscope.cn. `all` pools need this image.

Token encodings: `tiktoken` downloads an encoding on first use with no timeout, so with restricted egress the chat API's start-up and each worker's first activity would stall. For every image whose extras include `ctxbuild`, the build stage fills a cache by calling `tiktoken.get_encoding` for each name in the `ENCODINGS` build argument (default `o200k_base`, the only tokenizer in `config/default.yaml`), the final image copies it to `/opt/tiktoken-cache` and sets `TIKTOKEN_CACHE_DIR` to it. The installed `tiktoken` source stores each file under the sha1 of its download URL, which is why the cache is filled by tiktoken and not by copying files. **A deployment whose platform config names models with other tokenizers must rebuild with `--build-arg ENCODINGS="o200k_base cl100k_base"`** (or whatever it uses); an encoding missing from the cache is still downloaded at first use and, with egress blocked, falls back to the conservative estimate (README item 6) after the wait. The build needs network access to `openaipublic.blob.core.windows.net`.

## Temporal server

A self-hosted Temporal server applies the tenant fairness keys only when its dynamic config enables `matching.enableFairness`. Merge `deploy/temporal/dynamicconfig.yaml` (the bulk, ingest and parse queues) into the server's dynamic config file. If you also constrain by namespace, add `namespace:` to each entry's `constraints`.

- The key exists from server 1.29 (absent in 1.28.4). In 1.29 to 1.32 it implies `matching.useNewMatcher`, so nothing else needs setting; 1.33 has no `useNewMatcher` key because the new matcher is the only one. Behaviour was tested on 1.33.0 only; run a current release.
- Upgrading from before 1.29 may need server schema upgrades: follow Temporal's upgrade notes (unverified here).
- Fairness is soft: it interleaves tenants' backlogs and caps no tenant's share of the workers. The cap is `config.tenantJobCap` (`AIPLANE_TENANT_JOB_CAP`, default 4, at least 1; `docs/GENFLOW.md`, "Tenant job cap"): run `migrate` first, it creates `ai_job_slots`, and set the same value on every worker.
- `tests/genflow/test_fairness_temporal.py` (`AIPLANE_TEST_TEMPORAL_FAIRNESS=1`) shows the effect on a dev server, with one partition per task queue.

## Chart

```
helm install aiplane deploy/helm/aiplane -f deploy/helm/aiplane/values-azure.yaml \
  --set image.repository=registry.example.com/aiplane --set image.tag=0.1.0 \
  --set migrate.embeddingDim=1536 \
  --set config.temporalAddress=temporal-frontend.temporal.svc:7233 \
  --set config.gatewayUrl=http://gateway.ai.svc \
  --set config.centrifugoApiUrl=http://centrifugo.realtime.svc:8000 \
  --set-file files.platformConfig=config/default.yaml
```

- One Deployment per row of the entrypoint table: `retrieval-api`, `job-api`, `chat-api`, `worker-interactive`, `worker-bulk`, `worker-ingest`, `worker-parse`, `bridge`. `worker-parse` polls only `aiplane-parse` (document parsing), reaches PostgreSQL, Redis, Temporal, NATS and the host API, and has no gateway key and no connectors. `config.parseTimeoutS` (180), `config.parseMemoryMib` (3072) and `config.parseSlots` (1) limit parsing: both pods request and are limited to 2 CPUs, and `config.parseThreads` (2, rendered as `OMP_NUM_THREADS` and `DOCLING_NUM_THREADS`) must stay equal to that request; the chart refuses to render other workers while `worker-parse` is disabled. A queued parse never times out, so **you must alert on the `aiplane-parse` task queue having no pollers, or a backlog that keeps growing**; nothing fails on its own. Keep `parseMemoryMib x parseSlots + 1024` within the memory limit of `worker-parse` (since T51 `worker-ingest` parses nothing: it uses the slim `aiplane-worker` image with 500m CPU and 1536Mi; deploy the parse pool before the ingest pool; each parse child is sandboxed, see the T56 decision, and a parse pod with a cloud token file or `parseSlots` above 1 needs Landlock on its nodes), and `parseTimeoutS + 20` below `worker-parse`'s grace period (240 s). Set `components.<name>.enabled=false` to leave one out. A pre-install/pre-upgrade Job runs `aiplane.services.migrate` with the owner DSN. `config.centrifugoApiUrl` is required while `components.bridge` is enabled; the render fails without it. The bridge builds the host ports (session membership for job notifications): it mounts `hostPorts`, may reach the host API and reads `aiplane-host-api`. `worker-parse` mounts `hostPorts` too, on purpose: the `fetch_and_parse` activity runs on the parse queue (`genflow/policies.py` `parse_opts`) and calls `deps.documents.fetch` (`genflow/activities.py`), the host `document_source` port, so the pod needs the host API (egress `hostApi`, token `aiplane-host-api`); `build_host_ports` reads the file at start-up and the worker refuses to start in production without `AIPLANE_HOST_PORTS_PATH` (`services/worker.py` `REQUIRED`).
- `AIPLANE_MODE=production` is written in the templates; there is no value for it.
- Domain packs: `config.packs` (default `aiplane_packs.meetings`) sets `AIPLANE_PACKS` for every service and the migrate job. The pack ships in the same wheel as `aiplane`, and its config is merged into `files.platformConfig`; a name defined twice stops the process at start-up.
- Database prerequisite: `migrate` runs `CREATE EXTENSION IF NOT EXISTS vector`. When the owner role is not a superuser, an administrator runs `CREATE EXTENSION vector` in the database before the first `migrate`, because pgvector is not a trusted extension.
- Temporal mTLS: set `temporalTlsSecret` to a Secret with `tls.crt`, `tls.key` and optionally `ca.crt` (the server's CA; when present it replaces the public roots). The values reach the job API and the workers as `AIPLANE_TEMPORAL_TLS_CERT`, `_KEY` and `_CA`, not as files, so a parse child cannot read them; restart the pods after rotating the Secret. Workload identity (Azure, AWS) projects a token file into a pod, which a parse child could read, so `worker-parse` gets none: no `azure.workload.identity/use` label, no `serviceAccount.annotations`, and the render fails if `components.worker-parse.serviceAccountAnnotations` is set. Its secret store is pinned to `env`, so every `secret_ref` in `files.hostPorts` must also be in its `secretEnv`. Do not associate its ServiceAccount with a role outside the chart (EKS Pod Identity). `worker-ingest` keeps its identity but parses nothing since T51 (T56).
- Development only, never in the chart: a production parse worker refuses to start off Linux because the parse sandbox is Linux only. `AIPLANE_PARSE_SANDBOX_UNSAFE_NON_LINUX=1` (exactly `1`) lets it start on macOS or Windows without a sandbox and logs a warning at start-up; on Linux it is ignored and the sandbox stays mandatory. `tests/deploy/test_services_stack.py` sets it only when `sys.platform != "linux"`. Never parse real documents with it.
- Upgrades: roll out workers before the job API, because old workers do not have the workflows a newer API starts. The commands are under "Upgrade order" below.
- Secrets are only references (`secretEnv` in `values.yaml`: variable, Secret name, key). Create these Secrets yourself, or let External Secrets Operator create them (`externalSecrets.items`). **First install ordering:** the migrate Job is a pre-install hook, so the Secret it reads (`aiplane-owner-db`) must exist before hooks run. With External Secrets enabled, the chart gives the ExternalSecret that provides a migrate Secret the hook annotations (`pre-install,pre-upgrade`, weight `-20`, delete policy `before-hook-creation`) so it is created first; the Job's pod then waits for the operator to sync the Secret. Without External Secrets, create the owner Secret in the namespace before `helm install`; the other Secrets are only needed by the Deployments, which are created after the Job. A hook ExternalSecret is not part of the release, so `helm uninstall` leaves it behind. Expected Secrets and keys: `aiplane-retrieval-db`, `aiplane-chat-db`, `aiplane-worker-db`, `aiplane-job-db`, `aiplane-bridge-db` (role `aiplane_bridge`, only with `components.bridge.database=true`, which also opens the bridge's postgres egress), `aiplane-parse-db`, `aiplane-owner-db` (key `url`, one PostgreSQL role each; the job API uses role `aiplane_job`; `worker-parse` alone uses `aiplane-parse-db`, role `aiplane_parse`, which the DBA creates before the upgrade that brings T53: LOGIN NOSUPERUSER NOBYPASSRLS, see `docs/dev/STAGING-RUNBOOK.md` section 5); `aiplane-redis`, `aiplane-nats` (`url`); `aiplane-gateway` (`api-key`, optional); `aiplane-centrifugo` (`api-key`); `aiplane-host-api` (`token`, resolved by `{secret_ref: host-api/token}`). Connector client secrets follow the `AIPLANE_SECRET_<REF>` rule of the env secret store: add them to `components.chat-api.secretEnv`, `components.worker-interactive.secretEnv`, `components.worker-bulk.secretEnv`, `components.worker-ingest.secretEnv` and, for the source routes, `components.job-api.secretEnv`. The three workers start from the same list in `values.yaml`, but an override of one does not reach the others.
- API pods sleep `apiPreStopSleepS` (default 5) seconds in a `preStop` hook before shutting down so rollouts do not refuse connections that are still in flight. APIs get an HPA on CPU (`autoscaling.cpuUtilization`), plus an optional per-pod custom metric (`components.<api>.autoscaling.customMetric`, needs a metrics adapter). Workers scale with KEDA on Temporal task-queue backlog when `keda.enabled=true`; bulk can reach zero, interactive keeps a floor of 2. KEDA is off by default because its CRDs must exist; see "Not verified".
- Ingress: `ingress.tls` takes the usual `{hosts, secretName}` entries and is omitted when empty.
- NetworkPolicy: all traffic to and from aiplane pods is denied, then each component may reach DNS and only the dependencies listed in its `egress` (`network.egress.<name>` gives the port and, in `to`, the peers). Only `chat-api`, `job-api` and the three workers may reach connector hosts, on 443 to non-private addresses, and only while `files.connectorManifests` is set (or `config.secretStore` names a vault). The job API's postgres rule needs the manifests too.
- Job API connectors: the job API runs the connector harness for source routes. Its egress includes connector hosts and the secret store, as listed above. All three workers mount connectors: the interactive and bulk workers search shared connections during generation (`settings.shared_in_artifacts`, see `docs/CONNECTORS.md`), the ingest worker also syncs sources. With per-component workload identity, the interactive and bulk service accounts need read-only access to the connector secrets of connections flagged `shared_in_artifacts`, and no others: `{secret_ref}/api_key` for an `api_key` connector; `{secret_ref}/private_key`, `{secret_ref}/client_id` and `{secret_ref}/client_secret` for a `client_credentials` one (grant `private_key` even when you use a client secret: it is read first, and a refused read fails the call instead of counting as absent; on Azure Key Vault with per-secret RBAC a role cannot be granted on a secret that does not exist, so a `client_credentials` connection used in generation must authenticate with a private key there). Never grant them `{secret_ref}/users/*` (per-user refresh tokens). Vault names are hashed (`{prefix}/{sha256(ref)}`; `{prefix}-{sha256(ref)}` on Azure, see `docs/CONNECTORS.md`, "Secret stores"), so a policy cannot match on those paths: list each allowed name, and do not grant the whole prefix. This is in addition to the host-port `secret_ref`s every worker resolves at start-up (`host-api/token` in the default values). With the `env` secret store the chart gives all three workers the same secret env list (one YAML anchor), so as shipped connector secrets are not split between them.
- Vaults: no image installs the `vaults` extra, so `azure_keyvault`, `aws_secrets_manager` and `vault` fail at startup until an image adds it to its `EXTRAS` and is rebuilt. A cloud vault endpoint is covered by the connector egress rule; a private or in-cluster vault also needs a `network.extraEgress` rule.
- Staged source-sync bytes (T62): set `config.stagingS3Bucket` (and `config.stagingS3Endpoint` for MinIO); both are written to the shared env ConfigMap as `AIPLANE_STAGING_S3_BUCKET` and `_ENDPOINT`. Unset, the bytes stay in PostgreSQL. `job-api`, `worker-ingest` and `worker-parse` (the pods that stage, parse and commit items) get an `s3` egress rule (`network.egress.s3`, port 443, 9000 for MinIO; the chart refuses to render without peers once a bucket is set) and optional `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from Secret `aiplane-staging-s3` (keys `access-key-id`, `secret-access-key`). Credentials are never values. `job-api` and `worker-ingest` may use workload identity instead of the Secret; `worker-parse` gets no cloud identity, so it always needs the static keys (give them a user scoped to `staging/` in that bucket). **Lifecycle rule (required, there is no sweeper):** expire objects under `staging/` after 8 days (more than the 7 days a run can live, `STALE_AFTER`), which catches runs that crashed or were cancelled before finishing. AWS: `aws s3api put-bucket-lifecycle-configuration --bucket <bucket> --lifecycle-configuration '{"Rules":[{"ID":"expire-staging","Status":"Enabled","Filter":{"Prefix":"staging/"},"Expiration":{"Days":8}}]}'`. MinIO: `mc ilm rule add --prefix staging/ --expire-days 8 <alias>/<bucket>`. Azure Blob has no S3 API: use an S3-compatible gateway or leave the bucket unset.
- The chart has no PersistentVolumes, so there is no storage class to set. `/tmp` is an `emptyDir`.
- Dependencies are not installed by the chart: PostgreSQL with pgvector, Redis or Valkey, Temporal, NATS and Centrifugo are addressed through settings and secrets. `values-onprem.yaml` and `values-aws.yaml` assume Valkey, `values-azure.yaml` Redis (Azure Cache for Redis or Azure Managed Redis). The network target, the Secret (`aiplane-redis`, key `url`) and the variable (`AIPLANE_REDIS_URL`) keep the name `redis` for both, because the code only needs the RESP protocol. Tested against Redis 7.4 and Valkey 8.1 single nodes; cluster, failover, replication, TLS and managed services were not tested (`docs/DECISIONS.md`, "Redis or Valkey").

Per-platform files differ only in: workload-identity pod label (Azure), the ServiceAccount annotation to add per component (Azure client id, AWS role ARN; shown as comments because the ids are yours), ingress class, and the External Secrets store.

### Deployment shapes

Which shape fits a use, the exact commands, the database roles and what the local kind run measured: `docs/SHAPES.md`.

`deploy/helm/aiplane/shapes/` installs only what a use needs. `local.yaml` is the on-premises, no-cloud base (local images `docker.io/library/aiplane-<name>:dev` with `pullPolicy: Never`, plain Secrets, dependencies at `*.aiplane-deps.svc`, the stub host at `stubhost.<release namespace>.svc:8080`) and turns every component off; a shape file turns on its own. Shape files are additive, so any combination works.

```
helm install aiplane deploy/helm/aiplane -n aiplane -f deploy/helm/aiplane/values-onprem.yaml \
  -f deploy/helm/aiplane/shapes/local.yaml -f deploy/helm/aiplane/shapes/<shape>.yaml [-f shapes/<other>.yaml] \
  --set-file files.platformConfig=config/default.yaml
```

| Shape | Components | Dependencies (and their Secrets) |
| --- | --- | --- |
| `retrieval-only` | retrieval-api, migrate | PostgreSQL |
| `durable-jobs` | job-api, worker-interactive, worker-bulk, migrate | PostgreSQL, Temporal, cache (`aiplane-redis`); no NATS (`config.events: off`) |
| `realtime` | bridge | NATS, cache, Centrifugo (`aiplane-centrifugo`); no PostgreSQL, no migrate |
| `connectors-library` | none | none: connectors are a library in the host. `helm install` renders two ConfigMaps and the default-deny policy; skip the chart if you prefer |
| `chat` | chat-api, retrieval-api, bridge, migrate | PostgreSQL, cache, NATS, Centrifugo |
| `document-pipeline` | retrieval-api, job-api, workers (interactive, bulk, ingest, parse), migrate | PostgreSQL, Temporal, cache, MinIO bucket (`aiplane-staging-s3`) |
| `everything` | all eight, migrate | all; same Deployments as `values-onprem.yaml` alone |

A dependency's ConfigMap settings, Secret references and NetworkPolicy egress appear only while an enabled component uses it. Always needed: the Secrets `aiplane-host-api` (`token`) and, per component, its `aiplane-<role>-db`; the migrate Job needs `aiplane-owner-db`. The migrate Job only grants to roles that already exist (it does not create them): create the roles of the components you enable (docs/dev/STAGING-RUNBOOK.md, role SQL) before the install. Source routes and sync also need `files.connectorManifests`. `config.events: off` (set by `durable-jobs` and `document-pipeline`) gives workers `AIPLANE_EVENTS=off`, no NATS Secret and no NATS egress; it is ignored while the bridge is enabled. `config.eventsDurability` (`jetstream` default, or `core`, rendered as `AIPLANE_EVENTS_DURABILITY`): in `jetstream` the bridge creates the JetStream stream `AIPLANE_DURABLE_EVENTS` and a durable consumer for the final job events, so NATS needs `-js` and a persistent volume (without one a NATS restart empties the stream); the bridge refuses to start when another stream keeps `ai.*.session.>` longer than 600 s. `core` keeps nothing and an event published while the bridge is down is lost. `/readyz` shows `events_durability`; see `docs/REALTIME.md`. `durable-jobs` sets `allowWorkersWithoutParse: true`, because a job that parses a document needs worker-parse (add `document-pipeline`).

### Pinning by digest

A tag can be moved; a digest cannot. Give the digest of each image and the pod runs `<image.repository>/<image>@sha256:...`; the tag is then ignored for that image.

```yaml
image:
  repository: registry.example.com/aiplane
  requireDigest: true              # production: fail the render when any enabled image has no digest
  digests:                         # by image name, the default for every component that uses the image
    aiplane-job-api: sha256:<64 lowercase hex>
    aiplane-worker: sha256:<64 hex>   # interactive, bulk and ingest
    # aiplane-retrieval-api, aiplane-chat-api, aiplane-worker-parse, aiplane-bridge, aiplane-migrate likewise
components:
  worker-bulk:
    digest: sha256:<64 hex>        # overrides image.digests for this component; migrate.digest does the same for the Job
```

A digest that is not `sha256:` plus 64 lowercase hex characters fails the render. With `image.requireDigest: true` the render also fails for any enabled component, or the migrate Job, that has no digest. The default is `false`, so tags still work.

Reading a digest after a push (the registry computes it): `docker buildx imagetools inspect <repository>/aiplane-job-api:<tag> --format '{{ .Manifest.Digest }}'`, or after `docker push` the line `digest: sha256:... size: ...`, or `docker inspect --format '{{ index .RepoDigests 0 }}' <repository>/aiplane-job-api:<tag>`, or on ACR `az acr repository show --name <acr> --image aiplane/aiplane-job-api:<tag> --query digest -o tsv` (the `az` and `docker buildx` forms are from general knowledge, not run here). Use the digest of the multi-platform index when you pushed one. `docker inspect` of a local image shows no digest until it was pushed.

### Node placement

`scheduling.nodeSelector`, `scheduling.tolerations` and `scheduling.affinity` apply to every pod the chart renders: each Deployment and the migrate Job (the chart has no CronJob). A component sets its own `nodeSelector`, `tolerations` and `affinity` (and `migrate.*` for the Job). All are empty by default and rendered only when set. Merge rule: `nodeSelector` merges key by key and the component wins on a clash; `tolerations` and `affinity` are replaced as a whole by the component's value when it sets one (lists and affinity terms cannot be merged without surprises).

**`worker-parse` needs Linux kernel 5.13 or newer with Landlock enabled on every node that can schedule it**, and a runtime profile that allows `landlock_*` (`docs/DECISIONS.md`, T56); it refuses to start otherwise. Label the qualifying nodes and select them:

```
kubectl label node <node> aiplane/landlock=true
```

```yaml
components:
  worker-parse:
    nodeSelector: {aiplane/landlock: "true"}
    # or, to allow several labels or a node pool:
    # affinity:
    #   nodeAffinity:
    #     requiredDuringSchedulingIgnoredDuringExecution:
    #       nodeSelectorTerms:
    #         - matchExpressions:
    #             - {key: aiplane/landlock, operator: In, values: ["true"]}
```

Which nodes have Landlock cannot be read from `kubectl`; the kernel version can (`kubectl get nodes -o custom-columns=NAME:.metadata.name,KERNEL:.status.nodeInfo.kernelVersion`). A `worker-parse` pod becoming Ready proves its node's sandbox probe passed.

### Upgrade order

Order: **migrate**, then **worker-parse**, then the other workers (`worker-ingest`, `worker-bulk`, `worker-interactive`), then the APIs and the bridge (`retrieval-api`, `chat-api`, `job-api`, `bridge`). The job API starts workflows that older workers do not have, and the ingest worker hands parsing to `worker-parse`, so the parse pool moves first.

What the chart does by itself: the migrate Job is a `pre-install,pre-upgrade` hook (weight 0; its ServiceAccount and NetworkPolicy are weight -10, a migrate ExternalSecret -20). Helm waits for the Job to finish before it applies anything else, so migrate always runs first, on every `helm upgrade`. Deployments have no ordering among themselves in one upgrade. Switching a component off with `enabled=false` would delete it, so the chart cannot stage an upgrade that way. It stages with the per-component digest instead: each step moves some components to the new digests and holds the others at the digest they run now. This needs a release that already uses digests (a tag-based release fails the render with the digest guard, which is intended).

**Prerequisite for the release that brings T53 (before step 1):** the DBA has created role `aiplane_parse` (LOGIN NOSUPERUSER NOBYPASSRLS) and the Secret `aiplane-parse-db` (key `url`) exists in the namespace. `apply_grants` skips a missing role with a warning, so without them `worker-parse` fails on its first query. SQL and checks: `docs/dev/STAGING-RUNBOOK.md`, section 5.

```bash
# NEW.yaml: your values with image.digests set to the new digests. NS and RELEASE as in your environment.
UP="helm upgrade $RELEASE deploy/helm/aiplane -n $NS -f NEW.yaml --wait --timeout 20m"
old_digest() { kubectl -n "$NS" get deploy "$RELEASE-$1" -o jsonpath='{.spec.template.spec.containers[0].image}' | sed 's/.*@//'; }
hold() { echo components:; for c in "$@"; do echo "  $c: {digest: $(old_digest "$c")}"; done; }
# write both hold files first, while every component still runs its old digest
hold worker-ingest worker-bulk worker-interactive retrieval-api chat-api job-api bridge > hold1.yaml
hold retrieval-api chat-api job-api bridge > hold2.yaml

# 1. migrate (hook) and worker-parse
$UP -f hold1.yaml
kubectl -n "$NS" rollout status deployment/"$RELEASE"-worker-parse --timeout=15m
# 2. the other workers
$UP -f hold2.yaml
kubectl -n "$NS" rollout status deployment/"$RELEASE"-worker-ingest --timeout=10m
kubectl -n "$NS" rollout status deployment/"$RELEASE"-worker-bulk --timeout=10m
kubectl -n "$NS" rollout status deployment/"$RELEASE"-worker-interactive --timeout=10m
# 3. the APIs and the bridge: no hold file
$UP
kubectl -n "$NS" rollout status deployment/"$RELEASE"-retrieval-api --timeout=10m
kubectl -n "$NS" rollout status deployment/"$RELEASE"-chat-api --timeout=10m
kubectl -n "$NS" rollout status deployment/"$RELEASE"-job-api --timeout=10m
kubectl -n "$NS" rollout status deployment/"$RELEASE"-bridge --timeout=10m
```

Notes:
- Write the hold files before step 1: `old_digest` reads the digest a Deployment runs now, and after a component has moved that is the new one.
- The migrate Job runs again at each of the three `helm upgrade` calls. It is idempotent (`CREATE ... IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`), so the repeats only cost a minute.
- `--wait` already blocks until each upgrade's Deployments are Ready; `rollout status` shows which one is slow. If you use KEDA or an HPA the replica count is theirs, nothing in this sequence changes it.
- Rollback: a failed step leaves the earlier steps in place, which is a safe state (new workers, old APIs). `helm rollback $RELEASE <revision>` returns every Deployment of that step to the previous revision; the hook Job does not run on rollback, and the schema changes of `migrate` are additive and stay. Add `--atomic` (helm v4: `--rollback-on-failure`) to `$UP` to roll a failed step back automatically. Do not roll the workers back while the new API is already live: the API would start workflows the old workers lack; roll the APIs back first (`helm rollback` to the revision before step 3), then the workers.
- Rollback of T53 alone: point `worker-parse` back at `aiplane-worker-db` in `components.worker-parse.secretEnv`; the new `ai_document_trees` columns are additive.

### Hardening you still have to do

An empty NetworkPolicy peer list allows the port from or to any address, so the chart refuses to render when `network.apiIngressFrom` is empty (unless `network.allowAnyIngress: true`) or when `network.egress.<name>.to` is empty for a target an enabled component uses, the migrate Job's postgres included (unless that target sets `allowAnyDestination: true`). The three platform values files carry placeholder peers (namespace selectors named `data`, `temporal`, `ai`, `host`, `realtime`, and an ingress controller); replace them with your real ingress controller, database, Redis, Temporal, NATS, gateway and host API destinations before production. A namespace selector allows every pod in that namespace; add a `podSelector` to the same peer to narrow it. The connector egress rule allows 443 to the internet except the RFC 1918 ranges, `100.64.0.0/10`, `169.254.0.0/16` (cloud metadata), and IPv6 `fc00::/7` and `fe80::/10`.

`AIPLANE_MODE` cannot be set through `secretEnv`; the render fails if any component's or the migrate Job's `secretEnv` contains it. There is no other free-form env map in the chart.

### Example Centrifugo values (not part of this chart)

Centrifugo is deployed separately. Environment and config follow `docs/REALTIME.md`; the key layout below assumes the upstream `centrifugal/centrifugo` chart and is UNVERIFIED, so check it against that chart's `values.yaml`.

```yaml
image: {tag: v6}
config:
  # contents of deploy/compose/centrifugo/config.json (no secrets in it)
secrets:
  # existing Secret holding the three CENTRIFUGO_* values below
  existingSecret: centrifugo-secrets
env:
  - name: CENTRIFUGO_CLIENT_TOKEN_HMAC_SECRET_KEY   # must equal the token issuer secret
    valueFrom: {secretKeyRef: {name: centrifugo-secrets, key: token-hmac}}
  - name: CENTRIFUGO_HTTP_API_KEY                   # must equal aiplane-centrifugo/api-key
    valueFrom: {secretKeyRef: {name: centrifugo-secrets, key: api-key}}
  - name: CENTRIFUGO_ENGINE_REDIS_ADDRESS
    value: redis://valkey.data.svc:6379   # Valkey on onprem and aws; Redis on azure (Valkey is a tested Centrifugo engine)
```

Then set `config.centrifugoApiUrl` to its in-cluster API address and keep the API off the public ingress.

## MCP drift check

- Run `migrate` before starting new services. Older processes keep allowing a blocked manifest until they are replaced.
- The ingest worker needs the same manifest directory as callers and network access to the MCP hosts.
- `AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S` sets the sweep interval (default 3600).

## Checked

`AIPLANE_TEST_STACK=1 .venv/bin/pytest tests/deploy/test_services_stack.py -q` starts every entrypoint against the compose stack. It sets the passwords of the cluster-wide `aiplane_*` database roles, so run it only against a throwaway local stack, never a shared PostgreSQL.

`.venv/bin/pytest tests/deploy -q` (no skips with `helm` installed): every `python -m` module and argument in the chart and Dockerfile is in the entrypoint table; image extras equal the table's and exist in `pyproject.toml`; every `.Values.` path used by a template exists in `values.yaml`; platform files only override existing keys; secrets are references only; `AIPLANE_MODE` is pinned; hardening fields are present; each image's entrypoint imports with every package outside its extras blocked; the platform files satisfy the network guards; `helm lint` and `helm template` run on all three values files and the render refuses open policies, an `AIPLANE_MODE` override and a missing bridge URL; the Dockerfile asks for CPU torch, removes `pip`, and bakes the encodings named in `config/default.yaml`.

Run by hand:

- `helm lint` and `helm template` for azure, aws and onprem, each with `keda.enabled` true and false, with the `--set` values under "Chart" plus `image.tag`: no failures, one INFO (`Chart.yaml: icon is recommended`). Every rendered Deployment and Job runs `python -m` from the table as UID 10001 with a read-only root and `/tmp` mounted.
- Images (same arguments as `build.sh`), size uncompressed arm64: retrieval-api 222 MB, job-api 249 MB, chat-api 256 MB, worker 301 MB, worker-parse 2.4 GB (models 731 MB), bridge 172 MB, migrate 339 MB. All run as uid/gid 10001.
- Containers with `--read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges`: every process without settings exits naming the missing variables. The three APIs, the four worker pools and the bridge serve `/healthz`; with real PostgreSQL (pgvector pg17), a Temporal dev server, NATS and Redis, the worker pools and bridge report ready in production mode. The retrieval API reported ready with PostgreSQL; the job and chat APIs were run without Redis and reported it. `migrate` completed against an empty PostgreSQL, skipping grants for the roles that did not exist. Host API, model gateway and Centrifugo were never reachable, so no request was served end to end.
- With `--network none`: `get_encoding('o200k_base')` works in the chat-api and worker images; the worker-parse image parses PDFs (below); DOCX, PPTX and XLSX were last parsed with `DoclingParser` in the earlier combined worker image.
- worker-parse with `--network none --read-only --tmpfs /tmp --user 10001:10001 --cap-drop ALL --memory 4g`, default parse limits, in-memory host: the `fetch_and_parse` activity parsed, at 2 CPUs and 2 threads, a hand-written two-page text PDF (42 s), a one-page image-only PDF with OCR (26 s), and generated plain-text PDFs of 13 pages (53 s) and 60 pages (98 s); at 1 CPU and 4 threads the 13-page one took 55 s. Review measured slower, denser pages: about 60 text pages reach the 180 s limit at 2 CPUs and 2 threads, about 13 at 1 CPU and 4 threads. Every document loads the models again. Container peak 2.3 GiB; the worker process itself stayed under 100 MiB.
- In the parse image as uid 10001 with all capabilities dropped, a parse child reading `/proc/<parent>/environ` gets `PermissionError`.
- `tests/retrieval/test_ret_isolation.py` in that image (current source mounted over the installed package, plus pytest and `ps`), uid 10001, read-only root, no network, capabilities dropped: 60 passed, including the child being undumpable; a text PDF and a DOCX parsed through the child with the baked models under its own `HOME`. torch leaves a `/tmp/perf-<pid>.map` (kernel symbol names) outside the per-parse directory.
- The four worker pools from their two images, same hardening, dev mode against a Temporal 1.11.0 dev server: each reported ready, a `pack_ingest` job's `fetch_and_parse` ran in the parse container (the document did not exist, so nothing was parsed there), each parent process used 107 to 116 MiB, and all exited 0 on SIGTERM.

## Not verified

- Python dependencies are resolved at build time with no lock file, so two builds of one tag can differ.
- Docling model revisions are not pinned, so two builds can bake different models. Large, scanned multi-page and real-world PDFs were not run in the image; parse times on the target nodes' CPUs are unmeasured.
- amd64 images: not built or run. Image scanning was not run, and the base image is not pinned by digest (the chart can pin the aiplane images, see "Pinning by digest").
- `vaults` is in no image (see above).
- A worker or bridge that cannot reach NATS takes about two minutes to exit, and does not stop on SIGTERM during that time (it was killed after the 15 s stop timeout).
- The tiktoken cache is read-only at run time, so a tokenizer missing from it is downloaded and then fails to be written; tiktoken's error is caught and the estimate is used (read from the source, not run).
- The chart was installed on a local kind cluster (v0.2.0, shapes A to G, see `docs/SHAPES.md` and `docs/releases/RELEASE-0.1.md` section 5), never on a cloud cluster. Digest pinning, `scheduling` and the staged upgrade sequence were rendered and tested offline only. No server-side validation, so CRD schemas (KEDA, External Secrets), NetworkPolicy behaviour, probes under default-deny and hook ordering are untested.
- The ExternalSecret hook: `before-hook-creation` deletes and recreates it on every upgrade, which recreates the Secret it owns. Pods already running keep their environment, but a pod started during that gap could fail to find the Secret. Not observed, only reasoned from the hook and operator documentation.
- KEDA: trigger type `temporal` and the metadata names `endpoint`, `namespace`, `taskQueue`, `queueTypes`, `targetQueueSize`, `activationTargetQueueSize` were read from https://keda.sh/docs/latest/scalers/temporal/ on 2026-12-18. The minimum KEDA version that ships the scaler and the effect of `queueTypes: workflow,activity` on scaling were not checked.
- ExternalSecret `apiVersion: external-secrets.io/v1` was read from the External Secrets docs; the installed operator version may not serve it.
- Ingress class names, Azure and AWS annotations, kube-dns labels in the NetworkPolicy.
- Resource requests, limits, replica counts, scaling thresholds and grace periods are starting guesses, not measurements.
