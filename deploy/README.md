# Deploying aiplane

Images: `deploy/docker/`. Kubernetes: the chart in `deploy/helm/aiplane/`. Local development: `deploy/compose/`.

**Status: nothing here was built, rendered or installed.** No Docker daemon was usable and `helm` could not be downloaded (the proxy refused get.helm.sh). What was checked is listed under "Checked offline" and "Not verified".

## Images

One `Dockerfile` and a build argument, not one Dockerfile per service. The six images differ only in which optional-dependency groups they install (`EXTRAS`); the command comes from the chart, so a second Dockerfile would be a copy that can drift. `deploy/docker/build.sh` is the single place that lists image name and extras, and a test compares that list with the entrypoint table in `docs/DECISIONS.md`.

```
deploy/docker/build.sh 0.1.0      # builds aiplane-<name>:0.1.0 for every image, from the repository root
docker run --rm aiplane-worker:0.1.0 aiplane.services.worker interactive
```

| Image | Extras | Used by |
| --- | --- | --- |
| aiplane-retrieval-api | retrieval | retrieval API |
| aiplane-job-api | genflow, limiter, connectors | job API |
| aiplane-chat-api | agents, retrieval, ctxbuild, limiter, realtime, connectors | chat API |
| aiplane-worker | genflow, retrieval, ctxbuild, limiter, bus, connectors, parsing | the three worker pools |
| aiplane-bridge | realtime, bus, limiter | bridge |
| aiplane-migrate | retrieval, genflow, speech, connectors, agents | migration Job (it imports every component's schema module) |

Build stage installs with `uv` into `/opt/venv`; the final stage is a fresh `python:3.11-slim-bookworm` that receives only the venv. No compiler, no `uv`, no source tree. UID/GID 10001, `ENTRYPOINT ["python", "-m"]`, nothing writes outside `/tmp`. No configuration or secret is in the image. 
Token encodings: `tiktoken` downloads an encoding on first use with no timeout, so with restricted egress the chat API's start-up and each worker's first activity would stall. For every image whose extras include `ctxbuild`, the build stage fills a cache by calling `tiktoken.get_encoding` for each name in the `ENCODINGS` build argument (default `o200k_base`, the only tokenizer in `config/default.yaml`), the final image copies it to `/opt/tiktoken-cache` and sets `TIKTOKEN_CACHE_DIR` to it. The installed `tiktoken` source stores each file under the sha1 of its download URL, which is why the cache is filled by tiktoken and not by copying files. **A deployment whose platform config names models with other tokenizers must rebuild with `--build-arg ENCODINGS="o200k_base cl100k_base"`** (or whatever it uses); an encoding missing from the cache is still downloaded at first use and, with egress blocked, falls back to the conservative estimate (README item 6) after the wait. The build needs network access to `openaipublic.blob.core.windows.net`.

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

- One Deployment per row of the entrypoint table: `retrieval-api`, `job-api`, `chat-api`, `worker-interactive`, `worker-bulk`, `worker-ingest`, `bridge`. Set `components.<name>.enabled=false` to leave one out. A pre-install/pre-upgrade Job runs `aiplane.services.migrate` with the owner DSN. `config.centrifugoApiUrl` is required while `components.bridge` is enabled; the render fails without it.
- `AIPLANE_MODE=production` is written in the templates; there is no value for it.
- Domain packs: `config.packs` (default `aiplane_packs.meetings`) sets `AIPLANE_PACKS` for every service and the migrate job. The pack ships in the same wheel as `aiplane`, and its config is merged into `files.platformConfig`; a name defined twice stops the process at start-up.
- Upgrades: roll out workers before the job API, because old workers do not have the workflows a newer API starts.
- Secrets are only references (`secretEnv` in `values.yaml`: variable, Secret name, key). Create these Secrets yourself, or let External Secrets Operator create them (`externalSecrets.items`). **First install ordering:** the migrate Job is a pre-install hook, so the Secret it reads (`aiplane-owner-db`) must exist before hooks run. With External Secrets enabled, the chart gives the ExternalSecret that provides a migrate Secret the hook annotations (`pre-install,pre-upgrade`, weight `-20`, delete policy `before-hook-creation`) so it is created first; the Job's pod then waits for the operator to sync the Secret. Without External Secrets, create the owner Secret in the namespace before `helm install`; the other Secrets are only needed by the Deployments, which are created after the Job. A hook ExternalSecret is not part of the release, so `helm uninstall` leaves it behind. Expected Secrets and keys: `aiplane-retrieval-db`, `aiplane-chat-db`, `aiplane-worker-db`, `aiplane-job-db`, `aiplane-owner-db` (key `url`, one PostgreSQL role each; the job API uses role `aiplane_job`); `aiplane-redis`, `aiplane-nats` (`url`); `aiplane-gateway` (`api-key`, optional); `aiplane-centrifugo` (`api-key`); `aiplane-host-api` (`token`, resolved by `{secret_ref: host-api/token}`). Connector client secrets follow the `AIPLANE_SECRET_<REF>` rule of the env secret store: add them to `components.chat-api.secretEnv`, `components.worker-interactive.secretEnv`, `components.worker-bulk.secretEnv`, `components.worker-ingest.secretEnv` and, for the source routes, `components.job-api.secretEnv`. The three workers start from the same list in `values.yaml`, but an override of one does not reach the others.
- API pods sleep `apiPreStopSleepS` (default 5) seconds in a `preStop` hook before shutting down so rollouts do not refuse connections that are still in flight. APIs get an HPA on CPU (`autoscaling.cpuUtilization`), plus an optional per-pod custom metric (`components.<api>.autoscaling.customMetric`, needs a metrics adapter). Workers scale with KEDA on Temporal task-queue backlog when `keda.enabled=true`; bulk can reach zero, interactive keeps a floor of 2. KEDA is off by default because its CRDs must exist; see "Not verified".
- Ingress: `ingress.tls` takes the usual `{hosts, secretName}` entries and is omitted when empty.
- NetworkPolicy: all traffic to and from aiplane pods is denied, then each component may reach DNS and only the dependencies listed in its `egress` (`network.egress.<name>` gives the port and, in `to`, the peers). Only `chat-api`, `job-api` and the three workers may reach connector hosts, on 443 to non-private addresses, and only while `files.connectorManifests` is set (or `config.secretStore` names a vault). The job API's postgres rule needs the manifests too.
- Job API connectors: the job API runs the connector harness for source routes. Its egress includes connector hosts and the secret store, as listed above. All three workers mount connectors: the interactive and bulk workers search shared connections during generation (`settings.shared_in_artifacts`, see `docs/CONNECTORS.md`), the ingest worker also syncs sources. With per-component workload identity, the interactive and bulk service accounts need read-only access to the connector secrets of connections flagged `shared_in_artifacts`, and no others: `{secret_ref}/api_key` for an `api_key` connector; `{secret_ref}/private_key`, `{secret_ref}/client_id` and `{secret_ref}/client_secret` for a `client_credentials` one (grant `private_key` even when you use a client secret: it is read first, and a refused read fails the call instead of counting as absent; on Azure Key Vault with per-secret RBAC a role cannot be granted on a secret that does not exist, so a `client_credentials` connection used in generation must authenticate with a private key there). Never grant them `{secret_ref}/users/*` (per-user refresh tokens). Vault names are hashed (`{prefix}/{sha256(ref)}`; `{prefix}-{sha256(ref)}` on Azure, see `docs/CONNECTORS.md`, "Secret stores"), so a policy cannot match on those paths: list each allowed name, and do not grant the whole prefix. This is in addition to the host-port `secret_ref`s every worker resolves at start-up (`host-api/token` in the default values). With the `env` secret store the chart gives all three workers the same secret env list (one YAML anchor), so as shipped connector secrets are not split between them.
- Vaults: no image installs the `vaults` extra, so `azure_keyvault`, `aws_secrets_manager` and `vault` fail at startup until an image adds it to its `EXTRAS` and is rebuilt. A cloud vault endpoint is covered by the connector egress rule; a private or in-cluster vault also needs a `network.extraEgress` rule.
- The chart has no PersistentVolumes, so there is no storage class to set. `/tmp` is an `emptyDir`.
- Dependencies are not installed by the chart: PostgreSQL with pgvector, Redis, Temporal, NATS and Centrifugo are addressed through settings and secrets.

Per-platform files differ only in: workload-identity pod label (Azure), the ServiceAccount annotation to add per component (Azure client id, AWS role ARN; shown as comments because the ids are yours), ingress class, and the External Secrets store.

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
    value: redis://redis.data.svc:6379
```

Then set `config.centrifugoApiUrl` to its in-cluster API address and keep the API off the public ingress.

## MCP drift check

- Run `migrate` before starting new services. Older processes keep allowing a blocked manifest until they are replaced.
- The ingest worker needs the same manifest directory as callers and network access to the MCP hosts.
- `AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S` sets the sweep interval (default 3600).

## Checked offline

`.venv/bin/pytest tests/deploy -q`: every `python -m` module and argument in the chart and Dockerfile is in the entrypoint table; image extras equal the table's and exist in `pyproject.toml`; every `.Values.` path used by a template exists in `values.yaml`; platform files only override existing keys; secrets are references only; `AIPLANE_MODE` is pinned; hardening fields are present; each image's entrypoint (and each migrate step module) imports in a subprocess with every package outside that image's extras blocked; the platform files satisfy the network guards and the templates contain those guards, the `AIPLANE_MODE` guard, the ExternalSecret hook annotations, the bridge `required`, `preStop` and Ingress TLS; the encodings baked into the Dockerfile equal the tokenizers in `config/default.yaml`; KEDA trigger fields are among those documented; template blocks are balanced. The tests that run `helm lint` and `helm template` (all three values files, plus one that checks the render refuses open policies, an `AIPLANE_MODE` override and a missing bridge URL) skip when `helm` is missing; they have not run. The template guards are checked as template text only.

## Not verified

- The tiktoken cache step in the Dockerfile was never run: whether the build stage can reach the download host, and whether `TIKTOKEN_CACHE_DIR` is honoured as read from the installed source, are unconfirmed in a real image. The cache directory is read-only at run time, so a tokenizer missing from it is downloaded and then fails to be written; tiktoken's error is caught and the estimate is used.
- The ExternalSecret hook: `before-hook-creation` deletes and recreates it on every upgrade, which recreates the Secret it owns. Pods already running keep their environment, but a pod started during that gap could fail to find the Secret. Not observed, only reasoned from the hook and operator documentation.
- No image was built; no entrypoint was started in an image. Whether `uv pip install ".[extras]"` resolves, whether `uv==0.11.32` is on PyPI, and whether the base image tag is current are unconfirmed. The base image is not pinned by digest.
- The chart was never rendered. Go-template errors and YAML indentation mistakes are possible; run `helm lint` and `helm template` first.
- KEDA: trigger type `temporal` and the metadata names `endpoint`, `namespace`, `taskQueue`, `queueTypes`, `targetQueueSize`, `activationTargetQueueSize` were read from https://keda.sh/docs/latest/scalers/temporal/ on 2026-12-18. The minimum KEDA version that ships the scaler and the effect of `queueTypes: workflow,activity` on scaling were not checked. Nothing was applied to a cluster.
- ExternalSecret `apiVersion: external-secrets.io/v1` was read from the External Secrets docs; the installed operator version may not serve it.
- Ingress class names, Azure and AWS annotations, kube-dns labels in the NetworkPolicy, and whether probes from the kubelet pass the default-deny policy on your CNI.
- Resource requests, limits, replica counts, scaling thresholds and grace periods are starting guesses, not measurements.
- Production start-up of the chat API and workers depends on T9 stores (`docs/DECISIONS.md`); until then they exit with `NotImplementedError` in production mode.
