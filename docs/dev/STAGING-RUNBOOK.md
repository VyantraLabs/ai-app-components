# Staging runbook: aiplane Helm chart on AKS

Target: the chart in `deploy/helm/aiplane` on a **staging** AKS cluster. Facts come from `deploy/README.md`, the chart (`templates/`, `values.yaml`, `values-azure.yaml`), `deploy/docker/build.sh` and `Dockerfile`, `deploy/temporal/dynamicconfig.yaml`, `src/aiplane/services/*.py` and `docs/*.md`. Each such fact was grepped against the repo. Commands for tools the repo does not own (`az`, `psql`, Temporal CLI, `nats`, `mc`) come from general knowledge and are marked **[external]**.

**Status: nothing in this file has been run against a cluster.** What was run: `helm lint` and `helm template` with the overlay of section 4 (helm v4.3.3, local), the stub host of section 8 against `curl` on localhost, `bash -n` on every script block, and `kubectl create secret ... --dry-run=client` for the secret helper. See "Not verified" at the end.

## What the repo does not have (read this first)

The smoke test you may expect does not exist as such. These are facts about the code:

- **The job API has no upload endpoint and no session-creation endpoint.** Its routes are `POST /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/cancel`, `POST /v1/jobs/{id}/retry-item` (`src/aiplane/genflow/api.py`), plus `/v1/sources*`, `/v1/connector-authorizations` and `/v1/sessions/{id}/transcript` (`services/job_api.py`). A source of kind `upload` is refused with 422 (`_REFUSED_KINDS`). Documents reach aiplane through the host's `document_source` port (`GET {base}/documents/{tenant}/{doc_id}`, `docs/HOST-INTEGRATION.md`), and a `pack_ingest` job with `doc_ids` makes aiplane fetch, parse and index them.
- **Sessions belong to the host.** The audience of a session comes from the `session_context` host port (`docs/HOST-INTEGRATION.md`, "Session context and audience"); a `session_id` is just an opaque string in the job request, and membership is checked against that port (403 `not_a_session_member`).
- **No token issuer ships.** Tokens are verified by the host's `POST {base}/verify` (`HttpTokenVerifier`). The only stand-in host in the repo is the `Fake` class inside `tests/deploy/test_services_stack.py`, which is a test, not a deployable. Section 8 therefore carries a stub host of about 60 lines (stdlib Python) modelled on it, which you deploy into the staging cluster for the smoke test and delete afterwards.
- **There is no `session_context` implementation in the images other than** `aiplane.agents:StaticSessionContext` (fixed audience, for tests and demos). A real host needs its own plugin class inside the image (not provided by any Dockerfile here). Importing `aiplane.agents` needs `fastapi`, which the `aiplane-bridge` image (extras `realtime,bus,limiter`) does not install; section 1 builds the staging bridge with the extra `agents` added. This is a staging-only deviation from `build.sh`.
- **Images are pinned by digest** (`image.digests`, `image.requireDigest`; `deploy/README.md`, "Pinning by digest"). Section 1 records the digests after the push and writes `values-digests.yaml`; the tag stays in the values only as a label for humans.
- **Node placement is in the chart** (`scheduling.*` and per component `nodeSelector`, `tolerations`, `affinity`; `deploy/README.md`, "Node placement"). Section 2 labels the nodes that can run `worker-parse` and section 4 selects them.

## 0. Prerequisites and the staging-only guard

Tools on the operator machine: `docker` with buildx, `kubectl` (>= 1.23 for `kubectl wait --for=jsonpath`), `helm` (v3 or v4: v4 renamed `--atomic` to `--rollback-on-failure` and still accepts `--atomic` as a deprecated alias, checked on v4.3.3), `az` **[external]**, `psql` **[external]**, `python3`, `curl`, `openssl`, and this repo's venv (`CLAUDE.md`, "Commands") for the websocket listener (`pyjwt` from the `realtime` extra, `websockets` from `dev`).

**Never run any step against production.** Every mutating block below starts with `guard`. It stops (non-zero exit) unless all of these hold: the current kubectl context is exactly `$STAGING_CONTEXT`; that context's API server URL is exactly `$STAGING_API_SERVER`; the `az` default subscription is exactly `$STAGING_SUBSCRIPTION_ID`; the cluster's resource id sits in that subscription; and neither context nor namespace names look like production. `k` and `helm` are always called with the explicit context, so a stray current-context cannot redirect them.

Run every block in a fresh `bash --noprofile --norc` shell, started with `set -euo pipefail`. Do not paste secrets into the shell history: export the secret variables from a password manager or a file you source.

```bash
export WORK="$HOME/aiplane-staging-work"; mkdir -p "$WORK"
cat > "$WORK/staging-env.sh" <<'EOF'
# Source this in every shell. All values are yours; none are in the repo.
: "${REPO:?path of the checkout}"             # e.g. ~/Documents/Claude/Projects/ai-platform-components
: "${STAGING_CONTEXT:?kubectl context of the staging cluster}"
: "${STAGING_API_SERVER:?its API server URL, from: kubectl config view --minify --context <ctx> -o jsonpath='{.clusters[0].cluster.server}'}"
: "${STAGING_SUBSCRIPTION_ID:?Azure subscription id of staging}"
: "${AKS_RG:?}" "${AKS_NAME:?}" "${ACR_NAME:?}"
: "${NS:=aiplane-staging}" "${RELEASE:=aiplane}"
export NS RELEASE

k() { kubectl --context "$STAGING_CONTEXT" "$@"; }
guard() {
  local cur server
  cur=$(kubectl config current-context)
  [ "$cur" = "$STAGING_CONTEXT" ] || { echo "REFUSED: kubectl context is '$cur', expected '$STAGING_CONTEXT'" >&2; return 1; }
  server=$(kubectl config view --minify --context "$STAGING_CONTEXT" -o jsonpath='{.clusters[0].cluster.server}')
  [ "$server" = "$STAGING_API_SERVER" ] || { echo "REFUSED: API server is '$server', expected '$STAGING_API_SERVER'" >&2; return 1; }
  [ "$(az account show --query id -o tsv)" = "$STAGING_SUBSCRIPTION_ID" ] || { echo "REFUSED: az subscription is not the staging one" >&2; return 1; }
  case "$(az aks show -g "$AKS_RG" -n "$AKS_NAME" --query id -o tsv)" in
    /subscriptions/"$STAGING_SUBSCRIPTION_ID"/*) ;;
    *) echo "REFUSED: $AKS_NAME is not in the staging subscription" >&2; return 1 ;;
  esac
  case "$STAGING_CONTEXT $NS $AKS_NAME" in
    *[Pp][Rr][Oo][Dd]*|*[Pp][Rr][Dd]*|*[Ll][Ii][Vv][Ee]*) echo "REFUSED: a name looks like production" >&2; return 1 ;;
  esac
  echo "guard ok: context=$cur namespace=$NS"
}
# Secret from an environment variable, never from a literal on the command line.
# usage: mk_secret <secret-name> <key> <ENV_VAR_NAME>
mk_secret() { k -n "$NS" create secret generic "$1" --from-file="$2"=<(printf %s "${!3:?$3 is not set}") --dry-run=client -o yaml | k -n "$NS" apply -f - >/dev/null && echo "secret $1/$2 applied"; }
# One-off pod in the release namespace from the aiplane-migrate image, with the owner DSN.
# usage: admin_pod <pod-name> <command as JSON array> <ConfigMap mounted at /work>
admin_pod() {
  k -n "$NS" delete pod "$1" --ignore-not-found --wait=true >/dev/null
  k -n "$NS" apply -f - <<POD >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: $1, labels: {aiplane-task: admin}}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 10001, runAsGroup: 10001, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: admin
      image: ${ACR_LOGIN_SERVER:?}/aiplane/aiplane-migrate:${IMAGE_TAG:?}
      command: $2
      env:
        - {name: AIPLANE_MODE, value: production}
        - {name: SMOKE_TENANT, value: "${SMOKE_TENANT:-}"}
        - {name: AIPLANE_PG_MIGRATE_URL, valueFrom: {secretKeyRef: {name: aiplane-owner-db, key: url}}}
      securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: tmp, mountPath: /tmp}, {name: work, mountPath: /work, readOnly: true}]
  volumes:
    - {name: tmp, emptyDir: {}}
    - {name: work, configMap: {name: $3}}
POD
  local phase=""
  for _ in $(seq 1 90); do
    phase=$(k -n "$NS" get pod "$1" -o jsonpath='{.status.phase}')
    case "$phase" in Succeeded|Failed) break ;; esac
    sleep 2
  done
  k -n "$NS" logs "$1" || true
  k -n "$NS" delete pod "$1" --wait=false >/dev/null
  [ "$phase" = Succeeded ]
}
EOF
```

Then, in each shell:

```bash
export REPO=...  STAGING_CONTEXT=...  STAGING_API_SERVER=...  STAGING_SUBSCRIPTION_ID=...
export AKS_RG=...  AKS_NAME=...  ACR_NAME=...
set -euo pipefail; source "$WORK/staging-env.sh"
```

Get credentials once **[external]**, then run `guard`:

```bash
az login                                   # then: az account set --subscription "$STAGING_SUBSCRIPTION_ID"
az aks get-credentials -g "$AKS_RG" -n "$AKS_NAME" --context "$STAGING_CONTEXT"
kubectl config use-context "$STAGING_CONTEXT"
guard
```

Variables used later (export them; the secret ones from your password manager):

| Variable | Meaning |
| --- | --- |
| `ACR_LOGIN_SERVER` | `<acr>.azurecr.io` (section 1 sets it) |
| `IMAGE_TAG` | a unique tag, never reused (section 1 sets it) |
| `PG_HOST`, `PG_ADMIN_URL` | PostgreSQL host; an admin DSN able to create roles, a database and `vector` |
| `PW_OWNER`, `PW_RETRIEVAL`, `PW_CHAT`, `PW_JOB`, `PW_WORKER`, `PW_PARSE`, `PW_BRIDGE` | passwords for the seven roles of section 5 (`PW_BRIDGE` only with `components.bridge.database`) |
| `REDIS_URL`, `NATS_URL` | full URLs, credentials inside |
| `GATEWAY_API_KEY` | model gateway key (optional) |
| `CENTRIFUGO_API_KEY`, `CENTRIFUGO_TOKEN_SECRET` | Centrifugo `http_api.key` and `client.token.hmac_secret_key` |
| `HOST_API_TOKEN` | the **full `Authorization` header value** sent to the host API, e.g. `Bearer <random>` (it is sent verbatim, `HttpTokenVerifier`) |
| `TEMPORAL_CA_FILE`, `TEMPORAL_CERT_FILE`, `TEMPORAL_KEY_FILE` | paths of the Temporal client TLS material |

## 1. Build and push the amd64 images

`build.sh` lists the seven images and their extras and runs a plain `docker build` for the host platform. On Apple Silicon that gives arm64, which AKS x64 nodes cannot run, so the loop below reads the same list from `build.sh` and builds with buildx for `linux/amd64`. Local names carry the `aiplane-` prefix and the `com.docker.compose.project=aiplane` label (repo `CLAUDE.md`).

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard      # the push below targets a staging registry
cd "$REPO"
export IMAGE_TAG="0.1.0-$(git rev-parse --short HEAD)"       # unique per build; never push the same tag twice
export ACR_LOGIN_SERVER=$(az acr show -n "$ACR_NAME" --query loginServer -o tsv)   # [external]

grep '^build ' deploy/docker/build.sh | while read -r _ name extras; do
  # staging only: the bridge loads the session_context plugin from aiplane.agents, which imports fastapi
  [ "$name" = bridge ] && extras="$extras,agents"
  docker buildx build --platform linux/amd64 --load \
    -f deploy/docker/Dockerfile --build-arg "EXTRAS=$extras" \
    --label com.docker.compose.project=aiplane -t "aiplane-$name:$IMAGE_TAG" .
done

for name in retrieval-api job-api chat-api worker worker-parse bridge migrate; do
  arch=$(docker image inspect "aiplane-$name:$IMAGE_TAG" --format '{{.Architecture}}')
  [ "$arch" = amd64 ] && echo "PASS aiplane-$name is amd64" || { echo "FAIL aiplane-$name is $arch"; exit 1; }
done
```

Notes:

- The seven names are what the chart uses: `retrieval-api`, `job-api`, `chat-api` (each Deployment), `worker` (interactive, bulk, ingest), `worker-parse`, `bridge`, `migrate` (hook Job). Section 7 re-derives the list from the rendered chart.
- The Dockerfile downloads Docling models (`docling-tools models download`) and tiktoken encodings at build time and needs network access to Hugging Face, modelscope.cn and `openaipublic.blob.core.windows.net` (`deploy/README.md`). Building amd64 on arm64 runs these steps under emulation: expect it to be slow (not measured).
- If your `config/default.yaml` names models with tokenizers other than `o200k_base`, add `--build-arg ENCODINGS="o200k_base <others>"` to the loop (`deploy/README.md`, "Token encodings").
- Tag and push to ACR, then record the digests:

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
az acr login --name "$ACR_NAME"                                   # [external]
for name in retrieval-api job-api chat-api worker worker-parse bridge migrate; do
  remote="$ACR_LOGIN_SERVER/aiplane/aiplane-$name:$IMAGE_TAG"      # <image.repository>/<component image>:<image.tag>
  docker tag "aiplane-$name:$IMAGE_TAG" "$remote"
  docker push "$remote"
  echo "$name $(docker image inspect "$remote" --format '{{index .RepoDigests 0}}')" >> "$WORK/digests-$IMAGE_TAG.txt"
done
cat "$WORK/digests-$IMAGE_TAG.txt"
```

- **Pinning by digest:** the loop above recorded `repository@sha256:...` per image. Write them as a values file; the chart then runs `<repository>/<image>@sha256:...` and ignores the tag, so a moved or re-pushed tag cannot change what runs. Optionally make the tags immutable in ACR **[external]** too: `az acr repository update --name "$ACR_NAME" --image "aiplane/aiplane-worker:$IMAGE_TAG" --write-enabled false` per image.

```bash
set -euo pipefail; source "$WORK/staging-env.sh"
{ echo "image:"; echo "  requireDigest: true"; echo "  digests:"
  while read -r name ref; do echo "    aiplane-$name: ${ref##*@}"; done < "$WORK/digests-$IMAGE_TAG.txt"
} > "$WORK/values-digests.yaml"
cat "$WORK/values-digests.yaml"       # seven lines of sha256:<64 hex>; the render refuses anything else
```

  `docker image inspect` on a local `--load` image has no `RepoDigests` until it was pushed, which is why this runs after the push. If your registry shows the digest of a multi-platform index and you pushed a single platform, use the one the registry shows (`az acr repository show --name "$ACR_NAME" --image "aiplane/aiplane-worker:$IMAGE_TAG" --query digest -o tsv` **[external]**).
- **Image pull on AKS:** attach the registry to the cluster **[external]** (`az aks update -g "$AKS_RG" -n "$AKS_NAME" --attach-acr "$ACR_NAME"`, a cluster change: after `guard`), or create a pull secret and list it in `image.pullSecrets` (a values key that exists).

## 2. Cluster prerequisites

None of these are installed by the chart ("Dependencies are not installed by the chart", `deploy/README.md`).

| Need | Requirement (source) | Check |
| --- | --- | --- |
| Node kernel | `worker-parse` needs libseccomp and, when it has a token file, `/var/run/secrets`, or `parseSlots` above 1, Landlock: kernel >= 5.13 with Landlock enabled and a runtime profile allowing `landlock_*` (`docs/DECISIONS.md`, T56). The shipped `worker-parse` sets none of those triggers, but start-up runs a probe and refuses to start if a required layer is missing. **Every node that can schedule `worker-parse` must qualify**: label the qualifying nodes `kubectl label node <node> aiplane/landlock=true` (a cluster change: after `guard`) and select them in section 4 (`components.worker-parse.nodeSelector`). Without the selector it may land on any node. | `k get nodes -o custom-columns=NAME:.metadata.name,KERNEL:.status.nodeInfo.kernelVersion,ARCH:.status.nodeInfo.architecture` must show amd64 and >= 5.13. Landlock being enabled is not shown there: the signal is `worker-parse` becoming Ready (section 7). |
| Parse capacity | `worker-parse`: request and limit 2 CPU, 4Gi (`values.yaml`) | a node with that free |
| Temporal | server >= 1.29 (key absent in 1.28.4); merge `deploy/temporal/dynamicconfig.yaml` into the server's dynamic config; the namespace named by `config.temporalNamespace` (default `default`) must exist; mTLS secret of section 3 | `deploy/README.md`, "Temporal server". Merge this: `matching.enableFairness: true` for task queues `aiplane-bulk`, `aiplane-ingest`, `aiplane-parse`. |
| PostgreSQL | pgvector; a database; five roles (section 5); `CREATE EXTENSION vector` by an administrator unless the owner role may (pgvector is not a trusted extension) | section 5 |
| Redis or Valkey | reachable by job-api, chat-api, workers, bridge | `AIPLANE_REDIS_URL` |
| NATS | the bus code uses core NATS publish/subscribe (`core/bus.py`); workers publish, the bridge subscribes in queue group `aiplane-bridge` | `AIPLANE_NATS_URL` |
| Centrifugo | deploy separately (`deploy/README.md`, "Example Centrifugo values"); config from `deploy/compose/centrifugo/config.json` (namespaces `durable` and `ephemeral`, Redis engine, which takes Redis or Valkey), but replace `client.allowed_origins` with your staging origins; its `http_api.key` must equal secret `aiplane-centrifugo/api-key`; keep its API off the public ingress | `config.centrifugoApiUrl` |
| Object storage | optional. `config.stagingS3Bucket` holds staged source-sync bytes. **Azure Blob has no S3 API** (`deploy/README.md`): either leave the bucket unset (bytes stay in PostgreSQL, the staging default below) or use an S3-compatible server such as MinIO. If set, **there is no sweeper**: add an 8-day expiry on prefix `staging/`: MinIO `mc ilm rule add --prefix staging/ --expire-days 8 <alias>/<bucket>`, then confirm with `mc ilm rule ls <alias>/<bucket>` (`docs/releases/RELEASE-0.1.md` item 6). Also set `network.egress.s3` peers (the chart refuses to render without them once a bucket is set) and create secret `aiplane-staging-s3`. | |
| Ingress and TLS | AKS application routing add-on with class `webapprouting.kubernetes.azure.com` (name **UNVERIFIED** in `values-azure.yaml`); a TLS Secret for the host name; the add-on's namespace `app-routing-system` is the `network.apiIngressFrom` peer in `values-azure.yaml` | `k get ingressclass` |
| Identity and Key Vault | The chart supports: pod label `azure.workload.identity/use` (`values-azure.yaml`), per-component `serviceAccountAnnotations` with `azure.workload.identity/client-id`, and External Secrets (`externalSecrets.items`, store `azure-key-vault`). `config.secretStore=azure_keyvault` needs the `vaults` extra, which **no image installs**. Staging here uses the `env` secret store and plain Kubernetes Secrets, and no per-component identity. `worker-parse` never gets an identity (the chart fails the render if you annotate it). | |
| Host API | the base URLs in `files.hostPorts` must answer (`docs/HOST-INTEGRATION.md`). For the smoke test the stub of section 8 is that host. | |
| Model gateway | workers require `AIPLANE_GATEWAY_URL`; ingest calls an embeddings endpoint and generation a chat endpoint, with the models named in `config/default.yaml` (`embed_model: text-embedding-3-small`) | `config.gatewayUrl` |

## 3. Secrets to create

The chart reads only references; create these in `$NS` **before** `helm install` (the migrate Job runs as a pre-install hook, so `aiplane-owner-db` must exist first; the others are needed when the Deployments start). A required secret key that is missing leaves the pod in `CreateContainerConfigError`.

| Secret | Key(s) | Read by | Needed |
| --- | --- | --- | --- |
| `aiplane-owner-db` | `url` | migrate Job (`AIPLANE_PG_MIGRATE_URL`) | yes, before install |
| `aiplane-retrieval-db` | `url` | retrieval-api | yes |
| `aiplane-chat-db` | `url` | chat-api | yes |
| `aiplane-worker-db` | `url` | worker-interactive, -bulk, -ingest | yes |
| `aiplane-parse-db` | `url` | worker-parse only (role `aiplane_parse`, not optional) | yes, before the upgrade that brings T53; a missing Secret leaves the pod in `CreateContainerConfigError` |
| `aiplane-job-db` | `url` | job-api (`optional`) | **only with connector manifests or `components.job-api.database=true`.** Without either the chart neither injects the DSN nor renders the job API's postgres egress rule, so the Secret is ignored. Do not create it for the first staging install. |
| `aiplane-bridge-db` | `url` | bridge (`optional`, role `aiplane_bridge`, read on `ai_job_watch` only) | **only with `components.bridge.database=true`** (together with `components.job-api.database=true`, which writes the table): without them a cache restart that loses the "who asked" record drops the job's notifications. Without the switch the chart neither injects the DSN nor renders the bridge's postgres egress rule. |
| `aiplane-redis` | `url` | job-api, chat-api, workers, bridge | yes |
| `aiplane-nats` | `url` | workers, bridge | yes |
| `aiplane-gateway` | `api-key` | retrieval-api, chat-api, interactive/bulk/ingest workers (all `optional`) | if the gateway wants a key |
| `aiplane-centrifugo` | `api-key` | bridge (required), chat-api (optional) | yes |
| `aiplane-host-api` | `token` | every component; `{secret_ref: host-api/token}` resolves to `AIPLANE_SECRET_HOST_API_TOKEN` | yes |
| `aiplane-temporal-tls` | `tls.crt`, `tls.key`, optional `ca.crt` | every pod that reaches Temporal, as `AIPLANE_TEMPORAL_TLS_CERT`, `_KEY`, `_CA`. **`ca.crt` must be the CA of the Temporal server's certificate: when present it replaces the public roots.** The name comes from `temporalTlsSecret`; skip it only if Temporal has no mTLS. Restart pods after rotating it. | yes for mTLS |
| `aiplane-staging-s3` | `access-key-id`, `secret-access-key` | job-api, worker-ingest, worker-parse (`optional`); `worker-parse` always needs the static keys, scoped to `staging/` | only if `config.stagingS3Bucket` is set |
| `aiplane-staging-tls` | `tls.crt`, `tls.key` | the Ingress (`ingress.tls`) | for the public host name |

There are no aiplane signing keys: the realtime tokens are signed by the host with the Centrifugo HMAC secret (`docs/REALTIME.md`), so `CENTRIFUGO_TOKEN_SECRET` belongs to Centrifugo and your host (here: the smoke script), not to a chart secret. Vault settings: none in staging (`config.secretStore` empty means `env`). Connector client secrets (`AIPLANE_SECRET_<REF>`) go into `components.<name>.secretEnv` of chat-api, the three workers and job-api (`deploy/README.md`); they are out of scope for the smoke test.

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
k create namespace "$NS" --dry-run=client -o yaml | k apply -f -

# DSNs, built from the passwords in your environment (role names: section 5). sslmode is an assumption for a managed server.
export OWNER_DB_URL="postgresql://aiplane_owner:${PW_OWNER}@${PG_HOST}:5432/aiplane?sslmode=require"
export RETRIEVAL_DB_URL="postgresql://aiplane_retrieval:${PW_RETRIEVAL}@${PG_HOST}:5432/aiplane?sslmode=require"
export CHAT_DB_URL="postgresql://aiplane_chat:${PW_CHAT}@${PG_HOST}:5432/aiplane?sslmode=require"
export WORKER_DB_URL="postgresql://aiplane_worker:${PW_WORKER}@${PG_HOST}:5432/aiplane?sslmode=require"
export BRIDGE_DB_URL="postgresql://aiplane_bridge:${PW_BRIDGE}@${PG_HOST}:5432/aiplane?sslmode=require"   # only with components.bridge.database=true
export PARSE_DB_URL="postgresql://aiplane_parse:${PW_PARSE}@${PG_HOST}:5432/aiplane?sslmode=require"

mk_secret aiplane-owner-db     url OWNER_DB_URL
mk_secret aiplane-retrieval-db url RETRIEVAL_DB_URL
mk_secret aiplane-chat-db      url CHAT_DB_URL
mk_secret aiplane-worker-db    url WORKER_DB_URL
mk_secret aiplane-parse-db     url PARSE_DB_URL
# only with components.bridge.database=true:
mk_secret aiplane-bridge-db    url BRIDGE_DB_URL
mk_secret aiplane-redis        url REDIS_URL
mk_secret aiplane-nats         url NATS_URL
mk_secret aiplane-gateway      api-key GATEWAY_API_KEY          # skip if the gateway needs none
mk_secret aiplane-centrifugo   api-key CENTRIFUGO_API_KEY
mk_secret aiplane-host-api     token HOST_API_TOKEN

# Temporal mTLS: omit the ca.crt line if the server's CA is a public one.
k -n "$NS" create secret generic aiplane-temporal-tls \
  --from-file=tls.crt="$TEMPORAL_CERT_FILE" --from-file=tls.key="$TEMPORAL_KEY_FILE" \
  --from-file=ca.crt="$TEMPORAL_CA_FILE" --dry-run=client -o yaml | k -n "$NS" apply -f -

# Ingress certificate (bring your own; cert-manager is not part of this chart)
k -n "$NS" create secret tls aiplane-staging-tls --cert="$TLS_CERT_FILE" --key="$TLS_KEY_FILE" --dry-run=client -o yaml | k -n "$NS" apply -f -

# Only if config.stagingS3Bucket is set (one command: a second apply of the same name would drop the first key):
# k -n "$NS" create secret generic aiplane-staging-s3 \
#   --from-file=access-key-id=<(printf %s "$STAGING_S3_ACCESS_KEY_ID") \
#   --from-file=secret-access-key=<(printf %s "$STAGING_S3_SECRET_ACCESS_KEY") --dry-run=client -o yaml | k -n "$NS" apply -f -
```

Check that every required key exists before installing:

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
for pair in aiplane-owner-db:url aiplane-retrieval-db:url aiplane-chat-db:url aiplane-worker-db:url aiplane-parse-db:url \
            aiplane-redis:url aiplane-nats:url aiplane-centrifugo:api-key aiplane-host-api:token \
            aiplane-temporal-tls:tls.crt aiplane-temporal-tls:tls.key aiplane-staging-tls:tls.crt; do
  name=${pair%%:*}; key=${pair#*:}
  k -n "$NS" get secret "$name" -o go-template='{{range $k,$v := .data}}{{$k}} {{end}}' | tr ' ' '\n' | grep -qx "$key" \
    && echo "PASS $name/$key" || { echo "FAIL $name/$key missing"; exit 1; }
done
```

**Alternative with External Secrets** (instead of the `mk_secret` calls; operator and a `ClusterSecretStore` named `azure-key-vault` must exist, not installed by the chart): set `externalSecrets.enabled: true` and list items in the overlay, for example `items: [{secretName: aiplane-owner-db, data: {url: aiplane-staging-owner-db-url}}]` (secret key to remote key, `templates/externalsecrets.yaml`). The ExternalSecret that provides the migrate Secret gets hook annotations so it exists before the Job; it is not removed by `helm uninstall`.

## 4. Values file for staging

`values-staging.yaml` is an overlay on `values-azure.yaml` (which supplies the Azure workload-identity pod label, the ingress class, External Secrets store name and placeholder network peers). It sets every value the render requires (`image.repository`, `migrate.embeddingDim`, `config.centrifugoApiUrl` while the bridge is on, non-empty `network` peers for every target in use, `files.platformConfig` by `--set-file`), and replaces the placeholder peers with staging ones. The shell expands the variables when the file is written, so no secret is in it.

```bash
set -euo pipefail; source "$WORK/staging-env.sh"
: "${ACR_LOGIN_SERVER:?}" "${IMAGE_TAG:?}" "${API_HOST:?}" "${PG_CIDR:?}" "${TEMPORAL_ADDRESS:?}" "${GATEWAY_URL:?}" "${CENTRIFUGO_API_URL:?}" "${EMBEDDING_DIM:?}"
# API_HOST: public host name of the staging job API. PG_CIDR: the PostgreSQL server's address range (a /32 for a private endpoint).
# TEMPORAL_ADDRESS host:port, GATEWAY_URL http(s) URL, CENTRIFUGO_API_URL in-cluster API URL (README example: http://centrifugo.realtime.svc:8000).
# EMBEDDING_DIM must equal the output size of the embedding model the gateway serves for embed_model in config/default.yaml.
export SMOKE_USER=smoke-user
cat > "$WORK/values-staging.yaml" <<EOF
image:
  repository: ${ACR_LOGIN_SERVER}/aiplane
  tag: "${IMAGE_TAG}"      # a label only: values-digests.yaml (section 1) pins every image by digest
config:
  temporalAddress: ${TEMPORAL_ADDRESS}
  temporalNamespace: default
  gatewayUrl: ${GATEWAY_URL}
  centrifugoApiUrl: ${CENTRIFUGO_API_URL}
  # staging bucket (see section 2): leave unset on Azure unless you run an S3-compatible server
  # stagingS3Bucket: <bucket>
  # stagingS3Endpoint: <https://minio.example:9000>
temporalTlsSecret: aiplane-temporal-tls
migrate:
  embeddingDim: "${EMBEDDING_DIM}"
files:
  # The shipped default sends an Authorization header on token_verifier only; the other ports are given
  # the same host token here, and session_context is added (it is absent from the default).
  # SMOKE ONLY: replace session_context and the host URLs with your host's real ones.
  hostPorts: |
    token_verifier:     {adapter: http, base_url: "http://host-api.host.svc:8080/ai/auth",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    principal_resolver: {adapter: http, base_url: "http://host-api.host.svc:8080/ai",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    document_source:    {adapter: http, base_url: "http://host-api.host.svc:8080/ai",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    result_sink:        {adapter: http, base_url: "http://host-api.host.svc:8080/ai",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    notification_sink:  {adapter: http, base_url: "http://host-api.host.svc:8080/ai",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    session_context:    {adapter: plugin, class: "aiplane.agents:StaticSessionContext",
                         options: {context: null, audience: [${SMOKE_USER}]}}
components:
  worker-parse:
    nodeSelector: {aiplane/landlock: "true"}   # kernel >= 5.13 with Landlock; label the nodes in section 2
externalSecrets:
  enabled: false            # section 3 creates the Secrets with kubectl
ingress:
  enabled: true
  className: webapprouting.kubernetes.azure.com   # from values-azure.yaml; verify with: kubectl get ingressclass
  tls:
    - {hosts: [${API_HOST}], secretName: aiplane-staging-tls}
  routes:
    - {host: ${API_HOST}, path: /, component: job-api}
network:
  # Lists replace the ones in values-azure.yaml. Replace every peer with the real staging destination.
  egress:
    postgres:   {to: [{ipBlock: {cidr: ${PG_CIDR}}}]}
    # redis, nats, temporal, gateway, hostApi, centrifugo, s3: values-azure.yaml puts namespace selectors
    # data / data / temporal / ai / host / realtime (s3: ipBlock 10.0.0.0/16). Override each one that differs, e.g.
    #   redis: {to: [{ipBlock: {cidr: 10.30.0.0/28}}]}
EOF
```

Render it (needs no cluster) and keep the output:

```bash
cd "$REPO/deploy/helm/aiplane"
helm lint . -f values-azure.yaml -f "$WORK/values-staging.yaml" -f "$WORK/values-digests.yaml" --set-file files.platformConfig="$REPO/config/default.yaml"
helm template "$RELEASE" . -n "$NS" -f values-azure.yaml -f "$WORK/values-staging.yaml" -f "$WORK/values-digests.yaml" \
  --set-file files.platformConfig="$REPO/config/default.yaml" > "$WORK/rendered.yaml"
```

This exact overlay (with example values) was rendered by `helm lint` (0 failed, one INFO about the icon) and `helm template` (helm v4.3.3). The seven images that came out: `aiplane-bridge`, `aiplane-chat-api`, `aiplane-job-api`, `aiplane-migrate`, `aiplane-retrieval-api`, `aiplane-worker-parse`, and `aiplane-worker` three times (interactive, bulk, ingest).

Things the render does **not** check: the real destinations of the placeholder peers, whether `webapprouting.kubernetes.azure.com` exists, and whether `aiplane.agents:StaticSessionContext` loads in each image (it does in the staging bridge only because of the added `agents` extra, section 1).

Connectors (optional, needed for section 6): add `--set-file 'files.connectorManifests.m365\.yaml=config/connectors/m365.yaml'` (rendered into ConfigMap `<release>-connectors`, checked with `helm template`) and then also create `aiplane-job-db` (`url`, role `aiplane_job`); the job API's postgres egress rule and its `AIPLANE_PG_URL` only apply while manifests are set. Connector hosts are reached on 443 to non-private addresses.

## 5. Migration

**Mechanism:** a Helm hook. `templates/migrate.yaml` renders a ServiceAccount, a NetworkPolicy (egress: DNS and PostgreSQL only) and a Job `aiplane-migrate` as `pre-install,pre-upgrade` hooks. The Job runs `python -m aiplane.services.migrate` from the `aiplane-migrate` image with `AIPLANE_PG_MIGRATE_URL` (secret `aiplane-owner-db`), `AIPLANE_EMBEDDING_DIM` (`migrate.embeddingDim`) and `AIPLANE_PACKS`. The command (`services/migrate.py`) loads the packs, checks that every component's extra is importable, then applies in this order: `retrieval.pgstore` (chunks, with the vector dimension), `retrieval.sources.pgstore`, `genflow.cache`, `genflow.pgstore` (`ai_document_trees`, `ai_job_slots`), `agents.pgstore`, `connectors.pgstores`, `speech.pgstore`, then `apply_grants` (`services/grants.py`). It is idempotent. The schema files (`retrieval/schema.sql`, `genflow/schema.sql`, ...) are applied by those steps; there is no separate `psql -f`. The hook Job is deleted on success (`hook-succeeded`) and kept on failure, so follow its logs while the install runs, or read them from the failed Job. Success logs `schema is up to date`.

**Before the first install, a DBA creates the database and roles.** `apply_grants` only grants to roles that exist; for a missing role it logs `role <name> does not exist; skipped its grants` and the services then get "permission denied". The roles must not be superusers or have `BYPASSRLS` (row-level security would not bind them; `retrieval/schema.sql`). The role names are fixed in `grants.py`: `aiplane_retrieval`, `aiplane_chat`, `aiplane_job`, `aiplane_worker`, `aiplane_parse`, `aiplane_bridge`. The owner role name is yours (`aiplane_owner` below). `psql` is **[external]**; the SQL is plain PostgreSQL.

```bash
set -euo pipefail; source "$WORK/staging-env.sh"
# PG_ADMIN_URL: an administrator DSN for the staging server only. Check the host before running it.
psql "$PG_ADMIN_URL" -v ON_ERROR_STOP=1 \
  -v pw_owner="$PW_OWNER" -v pw_retrieval="$PW_RETRIEVAL" -v pw_chat="$PW_CHAT" -v pw_job="$PW_JOB" -v pw_worker="$PW_WORKER" -v pw_parse="$PW_PARSE" -v pw_bridge="$PW_BRIDGE" <<'SQL'
CREATE ROLE aiplane_owner     LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_owner';
CREATE ROLE aiplane_retrieval LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_retrieval';
CREATE ROLE aiplane_chat      LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_chat';
CREATE ROLE aiplane_job       LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_job';
CREATE ROLE aiplane_worker    LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_worker';
CREATE ROLE aiplane_parse     LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_parse';
CREATE ROLE aiplane_bridge    LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'pw_bridge';
CREATE DATABASE aiplane OWNER aiplane_owner;
SQL
psql "${PG_ADMIN_URL%/*}/aiplane" -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION IF NOT EXISTS vector'   # assumes PG_ADMIN_URL ends in /<db> and has no ?options
```

On a managed Azure server the extension may first need to be allowed in the server's extension allow-list (`azure.extensions`) **[external, unverified]**.

**Order:** (1) migration (hook, runs inside `helm upgrade --install` before anything else is created); (2) the workers and (3) the job API are created in the same release. On first install there is nothing old to conflict with. **On upgrades**, workers must roll out before the job API (old workers lack workflows a newer API starts), and `worker-parse` before the other workers. Use the staged `helm upgrade` sequence in `deploy/README.md`, "Upgrade order" (it holds components at their running digests; never run). **Before an upgrade that brings T53 the role `aiplane_parse` and the Secret `aiplane-parse-db` must already exist** (the SQL above, then `mk_secret` in section 3); `apply_grants` would otherwise skip the role with a warning and `worker-parse` would fail on its first query. Each document is parsed once more after that upgrade.

Check the result (owner DSN needs no pod: use the pod helper):

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
cat > "$WORK/check_schema.py" <<'PY'
import os, psycopg
with psycopg.connect(os.environ["AIPLANE_PG_MIGRATE_URL"]) as c:
    for role, table, priv in [("aiplane_worker", "ai_chunks", "INSERT"), ("aiplane_retrieval", "ai_chunks", "SELECT"),
                              ("aiplane_chat", "ai_conversations", "INSERT"), ("aiplane_job", "ai_sources", "INSERT"),
                              ("aiplane_worker", "ai_job_slots", "DELETE")]:
        ok = c.execute("SELECT has_table_privilege(%s, %s, %s)", (role, table, priv)).fetchone()[0]
        print(("PASS" if ok else "FAIL"), role, priv, table)
    # aiplane_parse (T53): it can store a tree but not read one back, and cannot reach the activity cache
    checks = [("SELECT has_column_privilege('aiplane_parse', 'ai_document_trees', 'tree', 'SELECT')", False, "aiplane_parse cannot SELECT ai_document_trees.tree"),
              ("SELECT has_column_privilege('aiplane_parse', 'ai_document_trees', 'tree', 'INSERT')", True, "aiplane_parse can INSERT ai_document_trees.tree"),
              ("SELECT has_table_privilege('aiplane_parse', 'ai_activity_cache', 'SELECT')", False, "aiplane_parse cannot SELECT ai_activity_cache"),
              ("SELECT has_table_privilege('aiplane_parse', 'ai_chunks', 'SELECT')", False, "aiplane_parse cannot SELECT ai_chunks"),
              ("SELECT has_table_privilege('aiplane_parse', 'ai_source_staging', 'DELETE')", False, "aiplane_parse cannot DELETE ai_source_staging"),
              ("SELECT NOT rolsuper AND NOT rolbypassrls FROM pg_roles WHERE rolname = 'aiplane_parse'", True, "aiplane_parse is NOSUPERUSER NOBYPASSRLS")]
    for query, expected, label in checks:
        print(("PASS" if c.execute(query).fetchone()[0] is expected else "FAIL"), label)
PY
k -n "$NS" create configmap schema-check --from-file=check_schema.py="$WORK/check_schema.py" --dry-run=client -o yaml | k -n "$NS" apply -f -
admin_pod aiplane-schema-check '["python","/work/check_schema.py"]' schema-check
k -n "$NS" delete configmap schema-check
```

(Run it after the first install: the tables do not exist before.)

## 6. Connector approval

A fresh install approves nothing: every connector call is denied with `manifest_not_approved` until an administrator approves the manifest (`docs/CONNECTORS.md`). The data-plane roles can only read `ai_manifest_approvals`; approval is `python -m aiplane.services.approve`, run with the owner DSN (`AIPLANE_PG_MIGRATE_URL`) from an image that has the `connectors` extra (the migrate image does). The command validates the manifest like the services do and writes the row; services re-read the table every `AIPLANE_CONNECTOR_APPROVAL_TTL_S` (default 60) seconds, so no restart is needed.

The image contains no manifests, so mount them from a ConfigMap. Use the same file the release serves (`files.connectorManifests`): any edit changes the fingerprint and the file is then denied (`manifest_changed`) until approved again. Name and version are in the file (`m365`, version `"1"` for `config/connectors/m365.yaml`).

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
: "${ACR_LOGIN_SERVER:?}" "${IMAGE_TAG:?}" "${APPROVER:?name recorded with the approval}"
grep -E '^(name|version):' "$REPO/config/connectors/m365.yaml"

# approve and print the fingerprint (compare it with your review record)
k -n "$NS" create configmap approve-manifests --from-file=m365.yaml="$REPO/config/connectors/m365.yaml" --dry-run=client -o yaml | k -n "$NS" apply -f -
admin_pod aiplane-approve \
  '["python","-m","aiplane.services.approve","/work/m365.yaml","--approved-by","'"$APPROVER"'"]' approve-manifests
# expected log line:  approved m365 1 fingerprint <64 hex> by <APPROVER>

# revoke (exits non-zero when there is no such approval; the log then says: no approval for m365 1)
admin_pod aiplane-approve '["python","-m","aiplane.services.approve","--revoke","m365","1"]' approve-manifests
# expected:  revoked m365 1

k -n "$NS" delete configmap approve-manifests
```

The scheduled MCP drift check can block an approval later (`docs/CONNECTORS.md`); approving the unchanged manifest again clears the block.

## 7. Install and upgrade

Pre-checks, no cluster mutation (`helm template` is local):

```bash
set -euo pipefail; source "$WORK/staging-env.sh"
cd "$REPO"
helm lint deploy/helm/aiplane -f deploy/helm/aiplane/values-azure.yaml -f "$WORK/values-staging.yaml" -f "$WORK/values-digests.yaml" --set-file files.platformConfig=config/default.yaml
helm template "$RELEASE" deploy/helm/aiplane -n "$NS" -f deploy/helm/aiplane/values-azure.yaml -f "$WORK/values-staging.yaml" -f "$WORK/values-digests.yaml" \
  --set-file files.platformConfig=config/default.yaml > "$WORK/rendered.yaml"
# every image the chart uses is one you pushed, by digest (requireDigest refuses the render otherwise)
grep -E '^\s+image:' "$WORK/rendered.yaml" | sed 's/.*image: //' | sort -u
grep -c "value: production" "$WORK/rendered.yaml"          # AIPLANE_MODE is pinned in every pod and the migrate Job
```

Install or upgrade (`--atomic` rolls the release back, or removes it on a failed first install; on helm v4 write `--rollback-on-failure`, `--atomic` still works there as a deprecated alias). Image pulls (`aiplane-worker-parse` is about 2.4 GB for arm64) and the hook Job count against `--timeout`:

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard
cd "$REPO"
# Optional first: server-side validation (checks the Ingress and, with External Secrets, the CRD schemas). Needs cluster access.
# helm upgrade --install "$RELEASE" deploy/helm/aiplane --kube-context "$STAGING_CONTEXT" -n "$NS" ... --dry-run=server

# in a second terminal, while this runs:  kubectl --context "$STAGING_CONTEXT" -n "$NS" logs -f job/$RELEASE-migrate
helm upgrade --install "$RELEASE" deploy/helm/aiplane \
  --kube-context "$STAGING_CONTEXT" --namespace "$NS" \
  -f deploy/helm/aiplane/values-azure.yaml -f "$WORK/values-staging.yaml" -f "$WORK/values-digests.yaml" \
  --set-file files.platformConfig=config/default.yaml \
  --atomic --timeout 20m
```

The chart name is `aiplane`, so the Deployments are `$RELEASE-retrieval-api`, `-job-api`, `-chat-api`, `-worker-interactive`, `-worker-bulk`, `-worker-ingest`, `-worker-parse`, `-bridge` and the API Services have the same names on port 8080.

Post-install checks:

```bash
set -euo pipefail; source "$WORK/staging-env.sh"; guard

# 1. pods Ready, one Deployment at a time
k -n "$NS" get pods
for d in retrieval-api job-api chat-api worker-interactive worker-bulk worker-ingest worker-parse bridge; do
  k -n "$NS" rollout status "deploy/$RELEASE-$d" --timeout=300s
done

# 2. readiness endpoints, from inside each pod (the images have python, no curl). APIs: 8080. Workers and bridge: 8081.
probe() { k -n "$NS" exec "deploy/$RELEASE-$1" -- python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:$2/readyz', timeout=5).read().decode())"; }
for d in retrieval-api chat-api; do probe $d 8080; done
probe job-api 8080
for d in worker-interactive worker-bulk worker-ingest worker-parse bridge; do probe $d 8081; done
```

Expected body of each (from `services/health.py` and the checks asserted in `tests/deploy/test_services_stack.py`): `{"status":"ready","checks":{...},"mode":"production","in_memory":[]}` with these check names, all `"ok"`: retrieval-api `pg`; job-api `pg`, `redis`, `temporal` (with no `aiplane-job-db` secret: `redis`, `temporal` only; the stack test's `pg` came from a DSN that this chart does not give it without connectors); chat-api `pg`, `redis`; the four workers `pg`, `redis`, `temporal`, `nats`; bridge `redis`, `nats`. `"in_memory": []` must be empty: a non-empty list means a stand-in is in use. `worker-parse` Ready is also the signal that the parse sandbox probe passed on that node (seccomp, and Landlock where required).

```bash
# 3. the images that run are the ones you pushed: the pod spec carries the digest, imageID is what the node resolved
k -n "$NS" get pods -o jsonpath='{range .items[*]}{.metadata.name}{"  "}{.status.containerStatuses[0].imageID}{"\n"}{end}'
cat "$WORK/values-digests.yaml"             # the sha256 values must match, per image

# 4. a worker is polling each task queue: aiplane-interactive, aiplane-bulk, aiplane-ingest, aiplane-parse
# [external, Temporal CLI; flags UNVERIFIED, from memory of the CLI]. Add TLS flags for mTLS.
temporal task-queue describe --address "$TEMPORAL_ADDRESS" --namespace default --task-queue aiplane-parse
```

For step 4 the repo has no command. The first smoke jobs (section 8) are the evidence that matters: `pack_ingest` runs on `aiplane-ingest` and its `fetch_and_parse` activity on `aiplane-parse` (`genflow/workflows.py`), `agenda` on the interactive queue and `translation` on the bulk queue (`config/default.yaml`, `recipe_config`). A queue with no poller leaves a job `queued` forever: nothing times out (`deploy/README.md`: alert on `aiplane-parse` having no pollers).

**Fairness active:** the server applies `matching.enableFairness` per task queue from its dynamic config; the job API sends a per-tenant fairness key with every start (`tenant_priority`, `genflow/policies.py`). Nothing in the repo reports from a live server that fairness is on. Evidence has to come from the server (confirm your merged dynamic config file contains the three entries of `deploy/temporal/dynamicconfig.yaml` and the server version is >= 1.29) and from behaviour: two tenants' backlogs on `aiplane-bulk` interleave (`docs/releases/RELEASE-0.1.md` item 11). `tests/genflow/test_fairness_temporal.py` runs against a locally downloaded dev server, not against staging. The smoke test uses one tenant and cannot show it.

Ingress: `k -n "$NS" get ingress` and then `curl -sS https://$API_HOST/v1/jobs/x -o /dev/null -w '%{http_code}\n'` must print `401` (missing bearer token), proving TLS, ingress class and routing to the job API.

Rollback of a bad upgrade (the ordered upgrade has its own notes in `deploy/README.md`, "Upgrade order"): `helm rollback "$RELEASE" <revision> --kube-context "$STAGING_CONTEXT" -n "$NS"`. The migrate Job is idempotent and additive, so schema is not rolled back (not tested).

## 8. Smoke test

Preconditions: sections 1 to 7 done; the overlay's `hostPorts` points at `host-api.host.svc:8080` (the stub the script deploys); the gateway answers embeddings and chat requests; a Centrifugo service you can port-forward; `$HOST_API_TOKEN` is the value in secret `aiplane-host-api`; `CENTRIFUGO_TOKEN_SECRET` is Centrifugo's `client.token.hmac_secret_key`.

What each part does (mapped to what the repo actually offers):

| Step | Done by |
| --- | --- |
| (a) tokens | The stub host verifies two random tokens (`POST /ai/auth/verify`): one for `smoke-user`, one for `outsider`. The script checks 401 for no and bad tokens and 404 (not 401) for a good token on an unknown job id. |
| (b) session with audience | No endpoint exists. The audience is `[smoke-user]`, fixed in `hostPorts` (`StaticSessionContext`). The script shows that `outsider` gets 403 `not_a_session_member` when starting a job in the session, and `smoke-user` gets 202. |
| (c) "upload" | The stub serves one markdown document `smoke-doc`; `POST /v1/jobs` type `pack_ingest` with `doc_ids: ["smoke-doc"]` makes the platform fetch it from the host and index it. |
| (d) artifact | Poll `GET /v1/jobs/{id}` until `state` is `completed` (`JobStatus`: `job_id`, `type`, `tenant_id`, `state`, `percent`, `items[{item_id,state,error}]`, `result_refs`, plus `events_job_id`). The artifact itself is delivered to the host's result sink: the stub records every `POST /ai/artifacts` and the script reads it back. Jobs run: `agenda` (interactive queue, personal), `translation` of that artifact (bulk queue), `agenda` inside the session (audience path). |
| (e) notification | The listener subscribes to `durable:{tenant}.user.{user}` on Centrifugo with a subscription JWT and waits for message type `job.completed` whose payload `job_id` is the job id (`job.{kind}` from `JobEvent.kind`, `realtime/publisher.py`). NATS subject for the same event: `ai.{tenant}.job.{events_job_id}.completed` (`core/events.py`); the optional NATS check is below the script. |
| (f) cleanup | On exit, always: delete the stub, port-forwards, and the smoke tenant's rows (`ai_chunks`, `ai_sections`, `ai_documents`, `ai_document_trees`, `ai_activity_cache`). Row-level security is forced for the owner, so the delete sets `aiplane.tenant_id` first. There is no delete API. Left behind by design: Temporal workflow histories (namespace retention), Redis job-watch keys (7-day TTL) and Centrifugo history (12 h, `config.json`). |

The script is bash. It needs the venv at `$REPO/.venv` for `pyjwt` and `websockets`. Set `CENTRIFUGO_NS` and `CENTRIFUGO_SVC` to where Centrifugo runs.

```bash
#!/usr/bin/env bash
set -euo pipefail
source "$WORK/staging-env.sh"
: "${ACR_LOGIN_SERVER:?}" "${IMAGE_TAG:?}" "${HOST_API_TOKEN:?}" "${CENTRIFUGO_TOKEN_SECRET:?}" "${CENTRIFUGO_NS:?}" "${CENTRIFUGO_SVC:?}"
guard

PASSED=0
pass() { echo "PASS: $*"; PASSED=$((PASSED + 1)); }
fail() { echo "FAIL: $*" >&2; exit 1; }
jget() { python3 -c 'import json,sys; print(json.loads(sys.argv[1])[sys.argv[2]])' "$1" "$2"; }
code() { curl -sS -o /dev/null -w '%{http_code}' "$@"; }

API=http://127.0.0.1:18080; STUB=http://127.0.0.1:18081; WS=ws://127.0.0.1:18000/connection/websocket
SMOKE_TENANT="smoke-$(openssl rand -hex 4)"; export SMOKE_TENANT
SMOKE_SESSION="smoke-session-$(openssl rand -hex 4)"
USER_TOKEN=$(openssl rand -hex 16); OUTSIDER_TOKEN=$(openssl rand -hex 16)
PYTHON="$REPO/.venv/bin/python"
PIDS=(); CREATED_NS=0

cleanup() {
  set +e
  echo "--- cleanup"
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  # (f) the smoke tenant's rows; RLS is forced for the owner, so set the tenant first
  cat > "$WORK/clean.py" <<'PY'
import os, psycopg
tenant = os.environ["SMOKE_TENANT"]
with psycopg.connect(os.environ["AIPLANE_PG_MIGRATE_URL"]) as c:
    c.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
    for table in ("ai_chunks", "ai_sections", "ai_documents", "ai_document_trees"):
        print("deleted", c.execute(f"DELETE FROM {table}").rowcount, "from", table)
    print("deleted", c.execute("DELETE FROM ai_activity_cache WHERE tenant_id = %s", (tenant,)).rowcount, "from ai_activity_cache")
PY
  k -n "$NS" create configmap smoke-clean --from-file=clean.py="$WORK/clean.py" --dry-run=client -o yaml | k -n "$NS" apply -f - >/dev/null
  admin_pod aiplane-smoke-clean '["python","/work/clean.py"]' smoke-clean && echo "cleanup: tenant rows removed" || echo "WARN: tenant rows of $SMOKE_TENANT not removed; delete them by hand"
  k -n "$NS" delete configmap smoke-clean --ignore-not-found >/dev/null
  k -n host delete deploy/host-api svc/host-api secret/stub-host configmap/stub-host-code --ignore-not-found >/dev/null
  [ "$CREATED_NS" = 1 ] && k delete namespace host --wait=false >/dev/null
  echo "cleanup done"
}
trap cleanup EXIT

# ---- stub host (stands in for the host application; section 8 of the runbook)
cat > "$WORK/stub_host.py" <<'PY'
"""Staging stand-in for the host application: the five HTTP ports of docs/HOST-INTEGRATION.md. Stdlib only."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST_TOKEN = os.environ["STUB_HOST_TOKEN"]  # the full Authorization header value that secret host-api/token holds
TOKENS = {os.environ["STUB_USER_TOKEN"]: "smoke-user", os.environ["STUB_OUTSIDER_TOKEN"]: "outsider"}
TENANT = os.environ["STUB_TENANT"]
DOC_ID = "smoke-doc"
DOC = b"# Budget\n\nThe marketing budget for next year is 40 thousand.\n"
seen = {"artifacts": [], "notifications": []}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, body, content_type="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/healthz":
            return self.reply(200, {})
        if self.headers.get("authorization") != HOST_TOKEN:
            return self.reply(403, {})
        parts = self.path.strip("/").split("/")  # ai / <resource> / ...
        if self.path == "/seen":
            return self.reply(200, seen)
        if parts[:2] == ["ai", "principals"] and len(parts) == 4:
            return self.reply(200, {"principals": [f"user:{parts[3]}"]})
        if parts[:2] == ["ai", "documents"] and parts[2:] == [TENANT, DOC_ID]:
            return self.reply(200, {
                "filename": "smoke.md", "media_type": "text/markdown", "collection_id": None,
                "acl_principals": [], "metadata": {}, "download_url": f"/ai/files/{DOC_ID}",
            })
        if parts == ["ai", "files", DOC_ID]:
            return self.reply(200, DOC, "text/markdown")
        self.reply(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        if self.headers.get("authorization") != HOST_TOKEN:
            return self.reply(403, {})
        if self.path == "/ai/auth/verify":
            user = TOKENS.get(body.get("token"))
            if user is None:
                return self.reply(401, {})
            return self.reply(200, {"tenant_id": TENANT, "user_id": user, "roles": ["member"]})
        if self.path in ("/ai/artifacts", "/ai/notifications"):
            seen[self.path.rsplit("/", 1)[1]].append(body)
            return self.reply(200, {})
        self.reply(404, {})


ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
PY

# refuse to touch a namespace `host` that holds a real host-api
if k get namespace host >/dev/null 2>&1; then
  if k -n host get svc host-api >/dev/null 2>&1 && ! k -n host get svc -l aiplane-smoke=stub -o name | grep -qx service/host-api; then
    fail "namespace host already has a host-api Service that is not the smoke stub; use that host instead"
  fi
else
  k create namespace host >/dev/null; CREATED_NS=1
fi
k -n host create secret generic stub-host \
  --from-file=host-token=<(printf %s "$HOST_API_TOKEN") --from-file=user-token=<(printf %s "$USER_TOKEN") \
  --from-file=outsider-token=<(printf %s "$OUTSIDER_TOKEN") --dry-run=client -o yaml | k -n host apply -f - >/dev/null
k -n host create configmap stub-host-code --from-file=stub_host.py="$WORK/stub_host.py" --dry-run=client -o yaml | k -n host apply -f - >/dev/null
k -n host apply -f - <<YAML >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: {name: host-api, labels: {aiplane-smoke: stub}}
spec:
  replicas: 1
  selector: {matchLabels: {app: host-api, aiplane-smoke: stub}}
  template:
    metadata: {labels: {app: host-api, aiplane-smoke: stub}}
    spec:
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 10001, runAsGroup: 10001, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: stub
          image: ${ACR_LOGIN_SERVER}/aiplane/aiplane-worker:${IMAGE_TAG}
          command: ["python", "/stub/stub_host.py"]
          env:
            - {name: STUB_HOST_TOKEN, valueFrom: {secretKeyRef: {name: stub-host, key: host-token}}}
            - {name: STUB_USER_TOKEN, valueFrom: {secretKeyRef: {name: stub-host, key: user-token}}}
            - {name: STUB_OUTSIDER_TOKEN, valueFrom: {secretKeyRef: {name: stub-host, key: outsider-token}}}
            - {name: STUB_TENANT, value: "${SMOKE_TENANT}"}
          ports: [{containerPort: 8080}]
          readinessProbe: {httpGet: {path: /healthz, port: 8080}}
          securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
          volumeMounts: [{name: code, mountPath: /stub}]
      volumes: [{name: code, configMap: {name: stub-host-code}}]
---
apiVersion: v1
kind: Service
metadata: {name: host-api, labels: {aiplane-smoke: stub}}
spec:
  selector: {app: host-api, aiplane-smoke: stub}
  ports: [{port: 8080, targetPort: 8080}]
YAML
k -n host rollout status deploy/host-api --timeout=180s
pass "stub host running (tenant $SMOKE_TENANT)"

# ---- port-forwards
k -n "$NS" port-forward "svc/$RELEASE-job-api" 18080:8080 >/dev/null 2>&1 & PIDS+=($!)
k -n host port-forward svc/host-api 18081:8080 >/dev/null 2>&1 & PIDS+=($!)
k -n "$CENTRIFUGO_NS" port-forward "svc/$CENTRIFUGO_SVC" 18000:8000 >/dev/null 2>&1 & PIDS+=($!)
for url in "$API/healthz" "$STUB/healthz" "http://127.0.0.1:18000/health"; do
  for _ in $(seq 1 30); do curl -fsS "$url" >/dev/null 2>&1 && continue 2; sleep 1; done
  fail "$url did not answer through the port-forward"
done
[ "$(code "$API/readyz")" = 200 ] || fail "job API /readyz is not 200"
pass "job API ready"

# ---- (a) tokens, verified by the stub through the HttpTokenVerifier
[ "$(code "$API/v1/jobs/nojob")" = 401 ] || fail "no token should be 401"
[ "$(code -H "Authorization: Bearer wrong" "$API/v1/jobs/nojob")" = 401 ] || fail "a bad token should be 401"
[ "$(code -H "Authorization: Bearer $USER_TOKEN" "$API/v1/jobs/nojob")" = 404 ] || fail "a good token on an unknown job should be 404"
pass "(a) token verification: none 401, bad 401, good accepted (404 on unknown job)"

# ---- listener for (e): subscribe before any job runs
cat > "$WORK/listen.py" <<'PY'
import asyncio, json, os, time
import jwt
from websockets.asyncio.client import connect


async def main():
    tenant, user, secret = os.environ["SMOKE_TENANT"], "smoke-user", os.environ["CENTRIFUGO_TOKEN_SECRET"]
    channel = f"durable:{tenant}.user.{user}"
    now = int(time.time())
    connection = jwt.encode({"sub": user, "iat": now, "exp": now + 900}, secret, "HS256")
    subscription = jwt.encode({"sub": user, "channel": channel, "iat": now, "exp": now + 900}, secret, "HS256")
    async with connect(os.environ["WS_URL"]) as ws:
        await ws.send(json.dumps({"id": 1, "connect": {"token": connection}}))
        await ws.send(json.dumps({"id": 2, "subscribe": {"channel": channel, "token": subscription}}))
        deadline = time.time() + float(os.environ.get("LISTEN_S", "900"))
        while time.time() < deadline:
            frame = await asyncio.wait_for(ws.recv(), timeout=120)
            for line in frame.splitlines():
                if not line:
                    continue
                if line == "{}":  # Centrifugo ping; the JSON protocol answers with an empty command
                    await ws.send("{}")
                    continue
                message = json.loads(line)
                if message.get("id") == 2:
                    if "error" in message:
                        print("SUBSCRIBE_ERROR", message["error"], flush=True)
                        return
                    print("SUBSCRIBED", channel, flush=True)
                publication = message.get("push", {}).get("pub")
                if publication:
                    data = publication["data"]
                    print("EVENT", data["type"], data["payload"].get("job_id"), flush=True)


asyncio.run(main())
PY
CENTRIFUGO_TOKEN_SECRET="$CENTRIFUGO_TOKEN_SECRET" WS_URL="$WS" "$PYTHON" "$WORK/listen.py" > "$WORK/listen.log" 2>&1 & PIDS+=($!)
for _ in $(seq 1 30); do grep -q SUBSCRIBED "$WORK/listen.log" && break; grep -q SUBSCRIBE_ERROR "$WORK/listen.log" && break; sleep 1; done
grep -q SUBSCRIBED "$WORK/listen.log" || { cat "$WORK/listen.log"; fail "could not subscribe to the user channel on Centrifugo"; }
pass "(e) subscribed to the user's durable channel"

# ---- job helper: create, poll, return JOB_ID and STATUS
run_job() {  # type session_id inputs_json [token]
  local body created url i token="${4:-$USER_TOKEN}"
  body=$(JT="$1" JS="$2" JI="$3" JK="smoke-$(openssl rand -hex 6)" python3 -c '
import json, os
b = {"type": os.environ["JT"], "idempotency_key": os.environ["JK"], "inputs": json.loads(os.environ["JI"])}
if os.environ["JS"]:
    b["session_id"] = os.environ["JS"]
print(json.dumps(b))')
  created=$(curl -sS --fail-with-body -X POST "$API/v1/jobs" -H "Authorization: Bearer $token" -H 'content-type: application/json' -d "$body")
  JOB_ID=$(jget "$created" job_id); url=$(jget "$created" status_url)
  for i in $(seq 1 90); do
    STATUS=$(curl -sS --fail-with-body "$API$url" -H "Authorization: Bearer $token")
    case "$(jget "$STATUS" state)" in
      completed) return 0 ;;
      failed|cancelled|completed_with_gaps) echo "$STATUS"; fail "$1 job ended as $(jget "$STATUS" state)" ;;
    esac
    sleep 5
  done
  echo "$STATUS"; fail "$1 job did not finish in 7.5 minutes (is a worker polling its queue?)"
}
seen_artifact() {  # type [language]  -> prints the newest matching artifact JSON, empty if none
  curl -sS "$STUB/seen" -H "Authorization: $HOST_API_TOKEN" | python3 -c '
import json, sys
want_type, want_lang = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else ""
found = [a for a in json.load(sys.stdin)["artifacts"] if a.get("type") == want_type and (not want_lang or a.get("language") == want_lang)]
print(json.dumps(found[-1]) if found else "")' "$@"
}

# ---- (b) the audience: outsider is refused, the member is accepted
body='{"type":"agenda","idempotency_key":"smoke-outsider","session_id":"'"$SMOKE_SESSION"'","inputs":{"doc_ids":["smoke-doc"]}}'
status=$(code -X POST "$API/v1/jobs" -H "Authorization: Bearer $OUTSIDER_TOKEN" -H 'content-type: application/json' -d "$body")
[ "$status" = 403 ] || fail "(b) a non-member starting a session job should get 403, got $status"
pass "(b) non-member refused with 403 (audience is [smoke-user])"

# ---- (c)+(d) ingest the document the host serves, then generate
run_job pack_ingest "" '{"doc_ids":["smoke-doc"]}'; INGEST_JOB_ID="$JOB_ID"
[ "$(python3 -c 'import json,sys; print([i["state"] for i in json.loads(sys.argv[1])["items"]])' "$STATUS")" = "['done']" ] || { echo "$STATUS"; fail "(c) smoke-doc was not ingested"; }
pass "(c) pack_ingest completed, smoke-doc done (ingest and parse queues have pollers): $INGEST_JOB_ID"

run_job agenda "" '{"doc_ids":["smoke-doc"]}'
ARTIFACT=$(seen_artifact agenda); [ -n "$ARTIFACT" ] || fail "(d) no agenda artifact reached the host result sink"
pass "(d) personal agenda completed and its artifact reached the host (interactive queue): $JOB_ID"

run_job translation "" "$(python3 -c 'import json,sys; print(json.dumps({"artifacts":[json.loads(sys.argv[1])],"language":"ar"}))' "$ARTIFACT")"
[ -n "$(seen_artifact translation ar)" ] || fail "(d) no translation artifact reached the host"
pass "(d) translation completed and its artifact reached the host (bulk queue): $JOB_ID"

run_job agenda "$SMOKE_SESSION" '{"doc_ids":["smoke-doc"]}'; SESSION_JOB_ID="$JOB_ID"
curl -sS "$STUB/seen" -H "Authorization: $HOST_API_TOKEN" | python3 -c '
import json, sys
a = [x for x in json.load(sys.stdin)["artifacts"] if x.get("session_id") == sys.argv[1]]
sys.exit(0 if a else 1)' "$SMOKE_SESSION" || fail "(d) no session artifact reached the host"
pass "(d) session agenda completed and its artifact reached the host: $SESSION_JOB_ID"

# ---- (e) the event reached the user's channel through worker -> NATS -> bridge -> Centrifugo
for _ in $(seq 1 30); do grep -qF "EVENT job.completed $INGEST_JOB_ID" "$WORK/listen.log" && break; sleep 2; done
grep -qF "EVENT job.completed $INGEST_JOB_ID" "$WORK/listen.log" || { cat "$WORK/listen.log"; fail "(e) no job.completed event for $INGEST_JOB_ID on the user channel"; }
pass "(e) job.completed received on durable:$SMOKE_TENANT.user.smoke-user"
curl -sS "$STUB/seen" -H "Authorization: $HOST_API_TOKEN" | python3 -c '
import json, sys
n = json.load(sys.stdin)["notifications"]
sys.exit(0 if any(x.get("tenant_id") == sys.argv[1] for x in n) else 1)' "$SMOKE_TENANT" || fail "(e) the host notification sink got no event"
pass "(e) host notification sink received job events"

echo "ALL $PASSED CHECKS PASSED (cleanup follows)"
```

Optional second route for (e), the bus itself **[external; nats CLI flags from memory, UNVERIFIED]**: from a pod in the cluster that can reach NATS, `nats sub "ai.$SMOKE_TENANT.job.>" --server "$NATS_URL"` shows `ai.<tenant>.job.<events_job_id>.<kind>` with `kind` of `progress` or `completed` and a `JobEvent` JSON body (`tenant_id`, `job_id`, `kind`, `percent`, `detail`, `correlation_id`). `events_job_id` is in the job status response (the workflow id has `:` and cannot be a subject token).

Expected output ends with `ALL 11 CHECKS PASSED (cleanup follows)` and then `cleanup: tenant rows removed`; the exact count was never observed (this script never ran). A failure prints one `FAIL:` line and the cleanup still runs.

Things the smoke test cannot show: more than one tenant (fairness), PDFs or Office files (the one document is markdown; Docling is not exercised by a `.md` file), connectors, the chat API and retrieval API (not called), sources, the public ingress.

## Not verified

**Everything in this runbook is unverified against a real cluster.** No AKS cluster, ACR, Temporal, PostgreSQL, Redis, NATS, Centrifugo or model gateway was reachable while it was written. Specifically:

1. `helm lint` and `helm template` were the only chart checks (local, helm v4.3.3). The chart has never been installed. NetworkPolicy behaviour, probes under default-deny, hook ordering (migrate Job, ExternalSecret hook), `--atomic` with a failing hook, ingress class name, and the Azure workload-identity label on pods that have no `client-id` annotation were not exercised (`deploy/README.md`, "Not verified").
2. No amd64 image was built. The Docling and tiktoken download steps under amd64 emulation on Apple Silicon were not run. ACR login, push, `--attach-acr`, tag immutability and the digest comparison are `az` and Docker usage from general knowledge.
3. The seccomp and Landlock sandbox on AKS node images (x86_64, kernel version, containerd `RuntimeDefault` and `landlock_*`) is open: backlog T63, `docs/releases/RELEASE-0.1.md` items 7 to 9. `worker-parse` being Ready is the only signal this runbook gives.
4. Temporal: version >= 1.29, dynamic config merge, namespace existence, mTLS with the `ca.crt` behaviour, and the `temporal task-queue describe` flags were not run. Fairness being active on a server has no in-repo check.
5. The overlay's `hostPorts` (extra `Authorization` headers, `session_context`) renders but was never loaded by a running service. `aiplane.agents:StaticSessionContext` in the bridge needs the `agents` extra added to its build (a `build.sh` deviation); the other images were not run with that plugin either, only reasoned from their extras (`genflow`, `retrieval`, `agents` all install `fastapi`).
6. The stub host was tested with `curl` on localhost only. The smoke script was checked with `bash -n`, not run; the Centrifugo listener (JWT claims and frames copied from `tests/deploy/test_compose_stack.py`, the reply to the `{}` ping from memory of Centrifugo's protocol) was never run against a server; the port names and `kubectl port-forward` to Centrifugo are assumptions.
7. Section 5 SQL (roles, database, `vector`) and the Azure `azure.extensions` note were never run. The `sslmode=require` in the DSNs is an assumption for a managed server. The `aiplane_parse` role SQL, its Secret and the privilege checks in section 5 were not run (T53 tested the grants against a local PostgreSQL only).
8. Approve and revoke through the one-off pod: the command is from `services/approve.py` and its test; the pod manifest was never applied. The migrate image has the `connectors` extra by `build.sh`, not by a run.
9. Upgrades: the staged sequence (per-component digest holds, `helm upgrade --wait`, `rollout status`) and the digest and `nodeSelector` rendering were tested with `helm template` only; the sequence was never run on a cluster, and `old_digest` reading a running Deployment's image was not tried.
10. Cleanup deletes by SQL because no API exists; the table list comes from `schema.sql` files and `grants.py`, and the delete as owner with `set_config('aiplane.tenant_id', ...)` was not run. A future table with tenant rows would be missed.
11. Real model output may fail the `agenda` recipe's schema, the gateway must serve the embedding and chat models of `config/default.yaml`, and the 7.5-minute poll limit is a guess.
