# Release 0.1

Runbook for a lead. Every statement comes from `README.md` (verification list, numbered "R-n" below), `docs/BACKLOG.md` ("T-n"), `docs/DECISIONS.md`, `deploy/README.md` or the named test. Nothing here was run for this page.

## 1. What is in 0.1

Images are tagged `0.1.0` in `deploy/README.md` (`deploy/docker/build.sh 0.1.0`).

| Component | Done (ticked in BACKLOG) |
| --- | --- |
| Core, generic modules | Contracts and domain-noun guard (T33), recipe-driven generation and the `meetings` reference pack (T34), generic session context (T35), speech and retrieval wording (T36), adopter docs (T37) |
| Generation (genflow) | Temporal workflows on a server (T2), pass-through identity (T27), per-tenant job cap `AIPLANE_TENANT_JOB_CAP` (T50), tenant fairness (T49), per-item source sync through the parse queue (T51), dedicated parse queue and pool (T38) |
| Retrieval, parsing | PostgreSQL stores with row-level security (T3, T9), Docling parser (T16), PowerPoint and Word memory caps (T31), every document parsed in a limited child (T38), parse image with baked models (T45), refusal of an image without Docling (T54), seccomp per parse child (T56) |
| Sources | App-only identity (T22), scheduled sync in the ingest worker (T23), source endpoints (T24), sync correctness (T29), removal during sync (T39), staged bytes in an S3-compatible bucket (T62) |
| Connectors | Vault adapters (T13), MCP binding and drift check (T18, T26), A2A binding (T19), app-only conformance profile (T28), Google authorisation completion (T30), shared connections in generation (T17, T25, T43) |
| Agents, access | Audience access for shared artifacts (T40), job session membership (T41), job ownership (T57), member removed mid-job (T59) |
| Real-time, speech | Centrifugo config and compose stack (T4), LiveKit ingest and engine bindings (T20, fakes only), excluded speech recall and history hold (T47, T58) |
| Deploy | Service entrypoints (T6, T7), HTTP retriever (T8), Dockerfile (T10), Helm chart (T11), unattended-sync decision (T21), housekeeping (T32) |

Test baseline (measured on the macOS dev machine):

- Full suite against the compose stack (real PostgreSQL with pgvector, Redis, NATS, Temporal 1.33, Centrifugo, MinIO bucket): 2177 passed, 23 skipped, 0 failed in 7:00.
- Offline, CI-equivalent run (no services): 1975 passed, 225 skipped, 0 failed in about 4:00.
- The 23 skips: Linux-only sandbox 12, no Landlock 4, `/proc` (Linux) 2, vault backends 3, LiveKit 1, whisperx 1.
- `ruff check` clean.
- `helm lint` exit 0 on `values.yaml`, `values-aws.yaml`, `values-azure.yaml`, `values-onprem.yaml`; warnings only for required values.
- Gitleaks (`.github/workflows/ci.yml`) found nothing in the git history.
- `tests/services/test_svc_grants.py`: 20/20 pass after the role passwords were added to the test fixtures (shared helper in `tests/support/pg.py`).

CI (`.github/workflows/ci.yml`) runs gitleaks over the full history and, offline, ruff plus `pytest tests -q`. README: "CI has never run on GitHub yet". Repo docs name three platform files (azure, aws, onprem); the fourth is `values.yaml`.

## 2. Unverified, and how to verify on a real cluster

Skipped tests do not fail; a run is only evidence when the named tests report passed, not skipped. Start with `docker compose -p aiplane -f deploy/compose/docker-compose.yml up -d --wait` for the local services.

| # | Item (source) | How to verify |
| --- | --- | --- |
| 1 | Temporal workflows only on the time-skipping test server; no cluster run (R1) | `AIPLANE_TEST_TEMPORAL=host:port .venv/bin/pytest tests/genflow/test_source_sync_server.py tests/packs/meetings/test_workflows_temporal.py -q` against the cluster's Temporal. BACKLOG T2 names `tests/genflow/test_workflows_temporal.py`, which does not exist; the file is under `tests/packs/meetings/`. |
| 2 | Full stack entrypoints with the real gateway and host (R3) | `AIPLANE_TEST_STACK=1 AIPLANE_TEST_PG_URL=... AIPLANE_TEST_REDIS_URL=... AIPLANE_TEST_NATS_URL=... AIPLANE_TEST_TEMPORAL_ADDRESS=... pytest tests/deploy/test_services_stack.py -q`. That test sets passwords of cluster-wide `aiplane_*` roles: throwaway database only. It uses a fake gateway and host ports, so also send one request through the real gateway and host by hand. Not covered at all: PDF and Office parsing through a worker, map_reduce, per_item, session-scoped jobs, connectors and sync, amd64. |
| 3 | Helm chart never installed; KEDA, External Secrets, NetworkPolicy, probes, hook order, ExternalSecret hook recreation (R12, deploy "Not verified") | Install in a staging namespace with the `helm install` command in `deploy/README.md`, then check: `kubectl get pods`, the migrate Job completed, `/healthz` and `/readyz`, KEDA scaling the `aiplane-bulk` queue, NetworkPolicy blocks an unlisted destination. Placeholder peers (`data`, `temporal`, `ai`, `host`, `realtime`, ingress) in the three platform files must be replaced first. |
| 4 | S3 egress peers are placeholders (`s3:` rule in `values-aws.yaml`, `values-azure.yaml`: `10.0.0.0/16`; `values-onprem.yaml`: namespace `storage`) | Replace with the bucket endpoint, install with `config.stagingS3Bucket` set, and confirm `job-api`, `worker-ingest`, `worker-parse` reach the bucket under default-deny. |
| 5 | Staging bucket and PostgreSQL `data_key` path never run on a real S3 or MinIO (R11, T62) | `AIPLANE_TEST_S3_ENDPOINT=... AIPLANE_TEST_S3_BUCKET=... AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... pytest tests/sources/test_src_staging_blobs.py -q`; then `AIPLANE_TEST_PG_URL=... pytest tests/genflow/test_source_sync_items.py tests/sources/test_src_staging_pg.py -q` (never run for T62; need pgvector). |
| 6 | MinIO lifecycle rule never applied to a real bucket | AWS: `aws s3api put-bucket-lifecycle-configuration ...` and `get-bucket-lifecycle-configuration`; MinIO: `mc ilm rule add --prefix staging/ --expire-days 8 <alias>/<bucket>` then `mc ilm rule ls`. Exact commands are in `deploy/README.md`. |
| 7 | Landlock layer never run locally (T63, R16). The first Linux CI run (ubuntu-26.04, x86_64) is the only run on a Landlock kernel: it exposed the `/etc/mime.types` gap, fixed 2026-12-23, rerun pending. Docker Desktop kernel 6.10.14-linuxkit (aarch64) has no Landlock: its 4 Landlock tests skip | On a Linux VM with Landlock (Ubuntu or Lima), uid 10001, the chart's securityContext: `pytest tests/retrieval/test_ret_sandbox.py -q`; the four Landlock tests must pass, not skip. Fix what fails. |
| 8 | seccomp filter tested on arm64 only (2026-12-23: python:3.11-slim container, user `runner`, Docker Desktop kernel 6.10.14-linuxkit aarch64, default Docker seccomp profile: `check_sandbox` gives seccomp true, landlock false; the sandbox and isolation tests pass except the 4 Landlock skips; x86_64 not run); whether containerd RuntimeDefault allows `landlock_*`; libseccomp older than 2.5; Docling OCR under the filter (R16) | Run the same file on an x86_64 node image (AKS, EKS) in a pod with RuntimeDefault, with a text PDF and a scanned PDF. Start-up of `worker-parse` runs a probe and refuses to start when a layer is missing (DECISIONS 2026-12-21, T56): a ready pod is the first signal. |
| 9 | Parse sandbox on Linux tested off Linux only by patching the platform (T54 `find_spec` patch, non-Linux tests) | Run `tests/retrieval/test_ret_sandbox.py` and a real PDF parse in the `aiplane-worker-parse` image on a Linux node; start a `parse` pool on the slim `aiplane-worker` image and confirm it refuses to start. |
| 10 | Large, scanned and real-world PDFs; parse times on target CPUs (R4, deploy "Not verified") | Parse representative documents through a `worker-parse` pod; compare to 180 s limit (`config.parseTimeoutS`). Review: about 60 text pages hit 180 s at 2 CPUs. |
| 11 | Temporal fairness shown on server 1.33.0 only, one partition per queue, stand-in activities (R4) | `AIPLANE_TEST_TEMPORAL_FAIRNESS=1 pytest tests/genflow/test_fairness_temporal.py -q` against a dev server with dynamic config `deploy/temporal/dynamicconfig.yaml`; then check two tenants interleave on the production server. |
| 12 | Tenant job cap: PostgreSQL slot store against a real Temporal, worker crash not tried (R4) | `AIPLANE_TEST_TEMPORAL_SLOTS=1 pytest tests/genflow/test_job_slots_temporal.py -q`; kill a worker mid-job by hand and check the slot is released. |
| 13 | Microsoft 365 and Google connectors never run against real tenants (R8, T14, T15) | Use a real app registration and OAuth client; settle the `UNVERIFIED` items in `docs/CONNECTORS.md` (Graph file search body, folder-scoped delta, reader-token permissions, SharePoint download host, Drive query escaping); record results, fix with tests. |
| 14 | Vault backends (AWS, Azure, HashiCorp) tested against fakes only (R10) | `tests/connectors/test_connectors_vaults.py` with `AIPLANE_TEST_AZURE_KEYVAULT_URL`, or `AIPLANE_TEST_AWS_REGION`, or `AIPLANE_TEST_VAULT_ADDR` plus `AIPLANE_TEST_VAULT_TOKEN_FILE` (optional `AIPLANE_TEST_VAULT_MOUNT`, default `secret`). No image installs the `vaults` extra: add it to `EXTRAS` and rebuild first. |
| 15 | Centrifugo with browser clients; `history_remove` path inferred (R2, R5) | `AIPLANE_TEST_CENTRIFUGO_URL=... AIPLANE_TEST_CENTRIFUGO_API_KEY=... AIPLANE_TEST_CENTRIFUGO_TOKEN_SECRET=... pytest tests/deploy/test_compose_stack.py -q` against the deployed Centrifugo; test `test_history_remove_empties_a_durable_channels_history` skips without it. Browser SDKs: by hand. |
| 16 | LiveKit and WhisperX against fakes only; WhisperLiveKit not written (R5, T20) | `AIPLANE_TEST_LIVEKIT_URL` and `AIPLANE_TEST_LIVEKIT_TOKEN` for `tests/speech/test_speech_livekit_ingest.py`; `AIPLANE_TEST_HF_TOKEN` and `AIPLANE_TEST_AUDIO` for `tests/speech/test_speech_whisperx.py`. Also LiveKit ingest with the 2 s hold (T58). |
| 17 | Real gateway, real Redis, NATS bus (R7) | `AIPLANE_TEST_REDIS_URL` and `AIPLANE_TEST_NATS_URL` with `tests/services/test_svc_integration.py`; the gateway by hand through `AIPLANE_GATEWAY_URL`. |
| 18 | MCP and A2A against in-process fakes; drift check only against a fake (R9) | Point a manifest at a real MCP server (2026-07-28 revision) and an A2A 1.0 agent; confirm drift blocks. A server that makes the check fail is never blocked (README). |
| 19 | Exact token counts offline; tiktoken cache for non-default tokenizers (R6, deploy) | In the image with `--network none`, `tiktoken.get_encoding(<name>)`; rebuild with `--build-arg ENCODINGS=...` for other tokenizers. |
| 20 | Connector search in generation, audience access, reranker fallback, scheduled sync caveats (R11, R13, R14, R15) | R13 and R14: run on a real tenant, host, identity provider and Centrifugo. R15 is a known limit (T48, section 3). R11: a scheduled sync keeps running after its registrant loses `AIPLANE_SOURCE_ADMIN_ROLES`; a freeze can still finish an in-flight item; removing a source mid-sync can bring it back (T39). |
| 21 | Images: amd64 not built, no scan, no pinned base digest, no lock file, unpinned Docling models, resource numbers are guesses (deploy "Not verified") | Build amd64, scan, measure on target nodes. |

## 3. Open backlog

| Group | Task | What it needs | Why here |
| --- | --- | --- | --- |
| Before first customer | T14 Microsoft 365, real tenant | App registration from the user; settle three unknowns in `docs/CONNECTORS.md` | Connectors do not work until proven |
| | T15 Google Workspace, real domain | OAuth client from the user | Same |
| | T60 Revoke open channel subscriptions of a removed member | Architect decision; call Centrifugo unsubscribe/disconnect API from the host; real-server test | Revocation: a removed member reads live data up to 900 s |
| | T44 Orphaned documents after a crash or failed clean-up | Pending item row or sweep, failing test first | Data exposure: document stays searchable and `remove` cannot find it |
| | T53 Least privilege for `worker-parse` | Architect decision; own database role; decision on mounted files | Credentials: it uses the worker role |
| | T63 Run Landlock tests on a Landlock kernel | Linux VM, uid 10001, chart securityContext; also x86_64 and OCR | Isolation of untrusted documents unproven |
| | T42 Channel names for email-style user ids | Architect decision; one unnameable id also makes the bridge skip the remaining users' notifications | Users with `.` `:` `*` `>` `#` or space in the id get no answers or notifications |
| | Bridge image cannot load the shipped `session_context` plugin | Decide whether `deploy/docker/build.sh` adds the `agents` extra to the bridge (staging does, as a deviation); then rebuild | `aiplane.agents` imports `fastapi`, which the bridge image (extras `realtime,bus,limiter`) does not install (STAGING-RUNBOOK, "What the repo does not have") |
| | No deployable stub host or token issuer; no upload or session-creation endpoint in the job API | Host integration: the host answers `POST {base}/verify`, serves documents through the `document_source` port and supplies audience through `session_context` | Documents come from the host and audience from `session_context`; nothing in the repo does this (STAGING-RUNBOOK, "What the repo does not have") |
| | Chart cannot pin images by digest; no `nodeSelector`, `tolerations` or `affinity` | Digest pinning per image and scheduling fields for `worker-parse`; until then kernel 5.13+ with Landlock must hold on every schedulable pool | The template uses one global `image.tag`; `worker-parse` cannot be pinned to a node pool (STAGING-RUNBOOK, "What the repo does not have") |
| | Workers-before-API upgrade order has no chart support | Chart-level ordering, or a written manual sequence that is tested on an upgrade | Old workers lack the workflows a newer job API starts (`deploy/README.md`; STAGING-RUNBOOK, "Not verified" item 9) |
| Before scale | T52 Model-preloading fork server for parsing | Architect; only if model loading is over about 40% of parse-pool CPU | Throughput and cost |
| | T55 Heartbeats during the host fetch | Failing test first | A host fetch over 60 s times out; large documents |
| Later | T46 NATS outage shutdown | Exit promptly on SIGTERM (now about two minutes) | Slow shutdown, no data effect |
| | T48 Reranker failure refuses every answer | Architect decision on what scores mean | Answers are refused, not leaked; fails safe |
| | T61 Transcript paging and OpenAPI | Paging; fix unresolved `JSONResponse` reference in `app.openapi()` | Size and tooling, no isolation effect |

BACKLOG "Open decisions that need the user": voice enrolment acceptable to customers and legal; which identity provider issues user tokens; HTTP endpoints or SQL mapping for the six host ports (default taken: HTTP).

## 4. Rollout checks

| Check | Action and source |
| --- | --- |
| Temporal server | 1.29 or later; behaviour tested on 1.33.0 only; the key is absent in 1.28.4. Upgrading from before 1.29 may need schema upgrades (unverified). `deploy/README.md`, "Temporal server". |
| Fairness | Merge `deploy/temporal/dynamicconfig.yaml` into the server's dynamic config: `matching.enableFairness` true for task queues `aiplane-bulk`, `aiplane-ingest`, `aiplane-parse`. Add `namespace:` to each `constraints` if you also constrain by namespace. Fairness is soft; the cap is `AIPLANE_TENANT_JOB_CAP` (chart `config.tenantJobCap`, default 4, at least 1): run `migrate` first (creates `ai_job_slots`) and set the same value on every worker. |
| Temporal TLS `ca.crt` | `deploy/README.md`: "`ca.crt` (the server's CA; when present it replaces the public roots)". `values.yaml`: "A ca.crt key, if present, must be the CA of the Temporal server's certificate: it replaces the public roots." Settings table in DECISIONS: `AIPLANE_TEMPORAL_TLS_CA`, none = public roots. So the Secret's `ca.crt` must be the CA of the server's certificate; leave the key out if Temporal uses a publicly trusted certificate. Restart pods after rotating the Secret. |
| Landlock nodes | Kernel 5.13 or later with Landlock and a RuntimeDefault profile that allows `landlock_*`, for a parse pod that sees a token env var (`AZURE_FEDERATED_TOKEN_FILE`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`, `AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE`, `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_SHARED_CREDENTIALS_FILE`), has `/var/run/secrets`, or runs `parseSlots` above 1. A pod without it refuses to start (fail closed). The chart's `worker-parse` sets no token and `parseSlots` 1, but README R16 notes `/var/run/secrets` triggers the requirement too: check the pod on your nodes. DECISIONS 2026-12-21 (T56). |
| Order | Roll out workers before the job API, "because old workers do not have the workflows a newer API starts" (`deploy/README.md`). Deploy `worker-parse` before `worker-ingest`. Run `migrate` before new services. Alert on `aiplane-parse` having no pollers or a growing backlog: nothing fails on its own. |
| Session audience | A session with no audience principals gets no shared artifact: batch jobs fail `no_audience`, live insights skip with `no_audience`, and a non-member is refused (DECISIONS 2026-12-20, T40, T41; `docs/HOST-INTEGRATION.md`). The host must implement `SessionAudience.audience`, listing every identity that acts for the session. If the port fails the APIs answer 503. |
| Staging bucket | Set `config.stagingS3Bucket` (and `stagingS3Endpoint` for MinIO) on every pod in one release, only after every pod runs T62 code: an older parse pod cannot read a row that has `data_key` and no `data` (`docs/SOURCES.md`, "Rollout"). Create the lifecycle rule yourself: expire `staging/` after 8 days (`STALE_AFTER` is 7 days); there is no sweeper. `worker-parse` has no cloud identity, so give it static keys in Secret `aiplane-staging-s3` scoped to `staging/`. Replace the placeholder S3 egress peers. |
| GitHub secret scanning | Not available on the private repo (release owner's statement; no repo file records it). Only the gitleaks CI job and the `pre-commit` hook (README, "Checks") cover secrets. |
| CI on GitHub | `.github/workflows/ci.yml` has never run on GitHub (README, "CI has never run on GitHub yet"). Confirm the first run is green before tagging customers. |
