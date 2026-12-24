# Release 0.1

Runbook for a lead. Every statement comes from `README.md` (verification list, numbered "R-n" below), `docs/BACKLOG.md` ("T-n"), `docs/DECISIONS.md`, `deploy/README.md` or the named test. Nothing here was run for this page; each statement says what evidence exists.

## Before upgrading: DBA steps

Do these before `helm upgrade`. A pod started without them fails.

1. Create role `aiplane_parse` (LOGIN NOSUPERUSER NOBYPASSRLS, password from the secret) and the Secret `aiplane-parse-db` (key `url`, the `aiplane_parse` connection URL) in the namespace. `apply_grants` skips a missing role with a warning, and `worker-parse` then fails on its first query. SQL and checks: `docs/STAGING-RUNBOOK.md` section 5; `deploy/README.md`, "Upgrade order".
2. Run `migrate` first (the chart's pre-upgrade hook does; it adds `ai_document_trees.parse_key` and `parsed_ref` columns, table `ai_source_tenants` and its grants).
3. If staged bytes go to a bucket: set `AIPLANE_STAGING_S3_BUCKET` (and the endpoint) through `config.stagingS3Bucket` and `config.stagingS3Endpoint`, on every pod in one release, and create a lifecycle rule that expires `staging/` after 8 days. No sweeper does it.
4. Names changed: every session channel name has a `.session.` segment now (`docs/DECISIONS.md` 2026-12-23). Durable history under the old names is unreachable. Deploy the token issuer, the publisher and the clients together. Ids of 79 or 80 characters are hashed now.
5. Each document is parsed once more after the switch to `aiplane_parse` (the old outline lived in the activity cache).

## 1. What is in 0.1

Images are tagged `0.1.0` in `deploy/README.md` (`deploy/docker/build.sh 0.1.0`). Final tag and run: see "Baseline" below.

| Component | Done (ticked in BACKLOG) |
| --- | --- |
| Core, generic modules | Contracts and domain-noun guard (T33), recipe-driven generation and the `meetings` reference pack (T34), generic session context (T35), speech and retrieval wording (T36), adopter docs (T37) |
| Names | Ids in channel names and subjects (T42); typed segments `session`, `user`, `job`, `audit` so user and session channels cannot collide (T64); audit subject through `core.events` (T65); 78-character id limit (`docs/DECISIONS.md` 2026-12-22 and 2026-12-23) |
| Generation (genflow) | Temporal workflows on a server (T2), pass-through identity (T27), per-tenant job cap `AIPLANE_TENANT_JOB_CAP` (T50), tenant fairness (T49), per-item source sync through the parse queue (T51), dedicated parse queue and pool (T38) |
| Retrieval, parsing | PostgreSQL stores with row-level security (T3, T9), Docling parser (T16), PowerPoint and Word memory caps (T31), every document parsed in a limited child (T38), parse image with baked models (T45), refusal of an image without Docling (T54), seccomp per parse child (T56), own database role `aiplane_parse` for `worker-parse` (T53) |
| Sources | App-only identity (T22), scheduled sync in the ingest worker (T23), source endpoints (T24), sync correctness (T29), removal during sync (T39), staged bytes in an S3-compatible bucket (T62), documents without a committed item unreadable plus a sweep (T44), hourly `source-sweep` Temporal Schedule (T66) |
| Connectors | Vault adapters (T13), MCP binding and drift check (T18, T26), A2A binding (T19), app-only conformance profile (T28), Google authorisation completion (T30), shared connections in generation (T17, T25, T43) |
| Agents, access | Audience access for shared artifacts (T40), job session membership (T41), job ownership (T57), member removed mid-job (T59) |
| Real-time, speech | Centrifugo config and compose stack (T4), LiveKit ingest and engine bindings (T20, fakes only), excluded speech recall and history hold (T47, T58) |
| Valkey | Default in `values-onprem.yaml` and `values-aws.yaml`; Redis in `values-azure.yaml`. The Centrifugo docs state that Valkey works; a real compose Centrifugo on Valkey passed 10 realtime tests. A compose Valkey service and a CI matrix run the Redis-dependent tests on both. |
| Deploy | Service entrypoints (T6, T7), HTTP retriever (T8), Dockerfile (T10), Helm chart (T11), unattended-sync decision (T21), housekeeping (T32). Chart: image digest pinning, scheduling fields per component (`nodeSelector`, `tolerations`, `affinity`), a documented and render-tested upgrade order (migrate, `worker-parse`, workers, job API). Installed and smoke-tested on a local kind cluster (section 5); never on a cloud cluster. |
| CI | Landlock is required on the CI runner (`AIPLANE_REQUIRE_LANDLOCK=1`, see below) |

Baseline (measured on the macOS dev machine):

- Last full run against the compose stack (real PostgreSQL with pgvector, Redis, NATS, Temporal 1.33, Centrifugo, MinIO bucket): 2303 passed, 23 skipped at `41cbe1b`. Commits since then (T64, T65, T66, review fixes) are not covered by that run.
- Last offline run (no services) at `fcab380`: 2084 passed, 263 skipped. It is not the final commit either.
- Final real-stack run at 7521757: 2352 passed, 1 failed, 24 skipped (10:22). The one failure was `test_the_s3_blobs_against_a_real_bucket`: the harness had not created the MinIO bucket (compose creates none). With the bucket created, `tests/sources/test_src_staging_blobs.py` gave 21 passed against real MinIO. Not re-run as one combined suite. The gated Centrifugo/NATS, `test_svc_grants` (incl. `ai_source_tenants`) and `test_source_sweep` tests did not skip. Skips: 12 Linux-only sandbox, 4 no Landlock (macOS/Docker Desktop), 1 `AIPLANE_REQUIRE_LANDLOCK` unset, 2 `/proc`, 3 vault env, 1 LiveKit, 1 whisperx.
- Real-stack run at f041de6 on a fresh stack, one pytest run (compose created the `aiplane-staging` bucket itself): 2354 passed, 25 skipped, 0 failed (10:37), ruff clean. One skip was a harness mistake (`AIPLANE_TEST_TEMPORAL` set to `1`, so `tests/genflow/test_source_sync_server.py` skipped); I re-ran that file with the stack up and `AIPLANE_TEST_TEMPORAL=127.0.0.1:7233` together with `test_source_sweep.py`, `test_svc_migrate_backfill.py` and `test_svc_grants.py`: 36 passed, 0 skipped. So that file was covered by a second run, not by the single run. Remaining skips: 12 Linux-only sandbox, 4 no Landlock (macOS Docker host), 1 `AIPLANE_REQUIRE_LANDLOCK` unset, 2 `/proc`, 3 vault env, 1 LiveKit, 1 whisperx.
- Earlier checks, not repeated for this page: `ruff check` clean, `helm lint` exit 0 on the four values files (warnings only for required values), gitleaks CI job found nothing in the history.

Landlock in CI: observed on a GitHub `ubuntu-latest` runner on 2026-12-23: kernel 7.0.0-1024-azure, `landlock` in `/sys/kernel/security/lsm`, `sandbox._landlock_abi()` = 8 (probe run 51244731821). The `test` job sets `AIPLANE_REQUIRE_LANDLOCK=1`, so the Landlock tests cannot skip. A future runner image without Landlock turns CI red on purpose. This shows the runner has Landlock; it does not show that the Landlock tests passed on the final commit (section 2, row 7).

CI (`.github/workflows/ci.yml`) runs gitleaks over the full history and, offline, ruff plus `pytest tests -q`.

## 2. Unverified, and how to verify on a real cluster

CI run 51414898511 on 781df21 (main): all four jobs green; `test` 2094 passed, 254 skipped with `AIPLANE_REQUIRE_LANDLOCK=1`. The Landlock tests cannot skip under that flag (`tests/support/landlock.py`), and `test_the_required_landlock_is_present` runs only under it, so they ran and passed on the runner kernel (ABI 8). CI does not print per-test results, so this is inferred from the mechanism plus the green run. T63 stays open: it also needs a Linux VM run with uid 10001 and the chart's securityContext, the x86_64 filter and Docling OCR.

Skipped tests do not fail; a run is only evidence when the named tests report passed, not skipped. Start with `docker compose -p aiplane -f deploy/compose/docker-compose.yml up -d --wait` for the local services.

| # | Item (source) | How to verify |
| --- | --- | --- |
| 1 | Temporal workflows on the time-skipping server and on a local 1.33.0 dev server (the per-item sync and `source-sweep` tests); no cluster run (R1) | `AIPLANE_TEST_TEMPORAL=host:port .venv/bin/pytest tests/genflow/test_source_sync_server.py tests/packs/meetings/test_workflows_temporal.py -q` against the cluster's Temporal. BACKLOG T2 names `tests/genflow/test_workflows_temporal.py`, which does not exist; the file is under `tests/packs/meetings/`. |
| 2 | Full stack entrypoints with the real gateway and host (R3) | `AIPLANE_TEST_STACK=1 AIPLANE_TEST_PG_URL=... AIPLANE_TEST_REDIS_URL=... AIPLANE_TEST_NATS_URL=... AIPLANE_TEST_TEMPORAL_ADDRESS=... pytest tests/deploy/test_services_stack.py -q`. That test sets passwords of cluster-wide `aiplane_*` roles: throwaway database only. It uses a fake gateway and host ports, so also send one request through the real gateway and host by hand. Not covered at all: PDF and Office parsing through a worker, map_reduce, per_item, session-scoped jobs, connectors and sync, amd64. |
| 3 | Helm chart installed on a local kind cluster for all seven shapes (section 5); never installed on a cloud cluster. Including the digest pinning, scheduling fields and upgrade order added since; KEDA, External Secrets, NetworkPolicy, probes, hook order, ExternalSecret hook recreation (R12, deploy "Not verified"). Render tests plus the local run (KEDA and External Secrets were off locally; NetworkPolicy was enforced by Calico). | Install in a staging namespace with the `helm install` command in `deploy/README.md`, then check: `kubectl get pods`, the migrate Job completed, `/healthz` and `/readyz`, KEDA scaling the `aiplane-bulk` queue, NetworkPolicy blocks an unlisted destination. Placeholder peers (`data`, `temporal`, `ai`, `host`, `realtime`, ingress) in the three platform files must be replaced first. |
| 4 | S3 egress peers are placeholders (`s3:` rule in `values-aws.yaml`, `values-azure.yaml`: `10.0.0.0/16`; `values-onprem.yaml`: namespace `storage`) | Replace with the bucket endpoint, install with `config.stagingS3Bucket` set, and confirm `job-api`, `worker-ingest`, `worker-parse` reach the bucket under default-deny. Locally the `s3` peer was MinIO in `aiplane-deps` and staging worked, and a probe from worker-bulk to MinIO timed out as the policy intends. |
| 5 | Staging bucket and PostgreSQL `data_key` path: run on MinIO in the local kind run (section 5) and in the real-stack run above; never on real S3 (R11, T62) | `AIPLANE_TEST_S3_ENDPOINT=... AIPLANE_TEST_S3_BUCKET=... AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... pytest tests/sources/test_src_staging_blobs.py -q`; then `AIPLANE_TEST_PG_URL=... pytest tests/genflow/test_source_sync_items.py tests/sources/test_src_staging_pg.py -q` (never run for T62; need pgvector). |
| 6 | The 8-day lifecycle rule applied to MinIO through its API and read back in the local kind run; never applied to real S3 | AWS: `aws s3api put-bucket-lifecycle-configuration ...` and `get-bucket-lifecycle-configuration`; MinIO: `mc ilm rule add --prefix staging/ --expire-days 8 <alias>/<bucket>` then `mc ilm rule ls`. Exact commands are in `deploy/README.md`. |
| 7 | Landlock layer never run locally (T63, R16). CI's runner has Landlock (kernel 7.0.0-1024-azure, ABI 8, 2026-12-23). The first Linux CI run exposed the `/etc/mime.types` gap, fixed 2026-12-23. CI result: see RELEASE-0.1 section 2 (result on the final commit: see the Landlock paragraph above). Docker Desktop kernel 6.10.14-linuxkit (aarch64) has no Landlock: its 4 Landlock tests skip, and the kind pod reports landlock False (section 5) | On a Linux VM with Landlock (Ubuntu or Lima), uid 10001, the chart's securityContext: `pytest tests/retrieval/test_ret_sandbox.py -q`; the four Landlock tests must pass, not skip; also the x86_64 filter and Docling OCR. Fix what fails. |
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
| 22 | Typed and hashed names (T42, T64, T65) against a real Centrifugo and NATS: the gated tests in `tests/deploy/test_compose_stack.py` never ran on a stack; the kind smoke C used only ordinary ids | Cluster proof item 6 and 7. |
| 23 | T66 end to end with the PostgreSQL chunk store plus Temporal together; the `source-sweep` schedule on a cluster (exists on kind, hourly SKIP, 0 runs yet) | Cluster proof item 8; locally `AIPLANE_TEST_PG_URL=... pytest tests/genflow/test_source_sweep.py -q` with a Temporal dev server. |
| 24 | `ai_source_tenants`: rows are never deleted, so an offboarded tenant stays listed (the backfill of older tenants is done by migrate, T67) | Harmless: the sweep finds nothing to do. |
| 25 | `hostPorts` mount on `worker-parse`: needed because `fetch_and_parse` runs on the parse queue and uses the host `document_source` port; run on kind against the stub host (F: parse jobs fetched documents through `worker-parse`); never with a real host | Cluster proof item 1 and 3: a parse job through `worker-parse` fetches a document from the host. |
| 26 | `aiplane_parse` stack test (`worker-parse` as that role against the compose stack) is gated and was not run; on kind `worker-parse` ran as `aiplane_parse` and parsed (checklist item 2) | Cluster proof item 2. |
| 27 | Chart and `docs/STAGING-RUNBOOK.md` never executed on a cloud cluster; the chart ran on kind (section 5), the runbook's AKS steps did not | Cluster proof, all items. |

## 3. Open backlog

| Group | Task | What it needs | Why here |
| --- | --- | --- | --- |
| Before first customer | T14 Microsoft 365, real tenant | App registration from the user; settle three unknowns in `docs/CONNECTORS.md` | Connectors do not work until proven |
| | T15 Google Workspace, real domain | OAuth client from the user | Same |
| | T60 Revoke open channel subscriptions of a removed member | Architect decision; call the Centrifugo unsubscribe or disconnect API from the host; real-server test | A removed member reads live data up to 900 s |
| | T63 Run Landlock tests on a Landlock kernel locally | Linux VM with Landlock, uid 10001, chart securityContext; also x86_64, Docling OCR (PDF) and the 3 GiB parse memory kill (not exercised on kind) | Isolation of untrusted documents; CI result: see section 2 |
| | T69 Optional-secret trap: `aiplane-job-db` without connector manifests leaves job-api unready | Chart fix or a render-time check | Hit twice in the kind run |
| | T71 HTTP adapter for the `session_context` port | Implementer; E and G use `StaticSessionContext` | A host cannot supply the audience over HTTP |
| | T67 Clean-up of `ai_source_tenants` for offboarded tenants (the backfill is done) | Small | A stale row costs one empty sweep |
| | Bridge image cannot load the shipped `session_context` plugin | Decide whether `deploy/docker/build.sh` adds the `agents` extra to the bridge | `aiplane.agents` imported `fastapi`, which the bridge image does not install; the exports load lazily since 2026-12-24 (`docs/DECISIONS.md`), a pod load was not checked (STAGING-RUNBOOK, "What the repo does not have"; not rechecked for this page) |
| | No deployable stub host or token issuer; no upload or session-creation endpoint in the job API | Host integration: the host answers `POST {base}/verify`, serves documents through `document_source`, supplies audience through `session_context` | Nothing in the repo does this (STAGING-RUNBOOK) |
| Before scale | T70 Slow worker recovery: job finishes about 300 s after a worker kill and `GET /v1/jobs/{id}` blocks while no worker pod is up | Measure; tune query timeouts, read status from the database | Seen in the kind run |
| | T52 Model-preloading fork server for parsing | Architect; only if model loading is over about 40% of parse-pool CPU | Throughput and cost |
| | T55 Heartbeats during the host fetch | Failing test first | A host fetch over 60 s times out |
| Later | T46 NATS outage shutdown | Exit promptly on SIGTERM (now about two minutes) | Slow shutdown, no data effect |
| | T48 Reranker failure refuses every answer | Architect decision on what scores mean | Answers are refused, not leaked |
| | T61 Transcript paging and OpenAPI | Paging; fix the unresolved `JSONResponse` reference in `app.openapi()` | Size and tooling |
| | T72 A source-sync start path usable without https and public hosts (dev, local), or document how a host starts it | Small | The kind run could not start a sync through the job API |
| | T74 Smoke on Redis as one continuous run, and the swap back to Valkey | Run the shape G scripts | Only partial runs exist |
| | T68 Hand-built-name scan covers string constants only | Names assembled from variables are not caught | Defence in depth |

BACKLOG "Open decisions that need the user": voice enrolment acceptable to customers and legal; which identity provider issues user tokens; HTTP endpoints or SQL mapping for the six host ports (default taken: HTTP).

## What a real cluster run must prove

Each item names the check and the expected result. None of it has run on a cloud cluster. The status after the local kind run (v0.2.0, section 5) follows each item; `not run` means not tried even locally.

1. Helm install and upgrade order. Run `helm upgrade --install ... --wait --timeout 20m` on a clean namespace, then the staged upgrade in `deploy/README.md` "Upgrade order". Expect: the migrate Job completes first, every Deployment becomes Ready, and the order is migrate, `worker-parse`, other workers, APIs and bridge. Status: proven locally in part: install order on one release, `--wait` per stage (shape G, 156 s). The digest-staged upgrade and the 20m timeout were not run.
2. `aiplane_parse` role. Submit a document through `worker-parse`: the parse job completes. Then `psql` as `aiplane_parse`: `SELECT tree FROM ai_document_trees` and `SELECT * FROM ai_activity_cache` and `SELECT * FROM ai_chunks` fail with permission denied; `DELETE FROM ai_source_staging` fails. Status: proven locally: the parse job completed; as `aiplane_parse`, SELECT on `ai_document_trees`, `ai_activity_cache` and `ai_chunks` and DELETE on `ai_source_staging` were denied.
3. Landlock and seccomp in the `worker-parse` pod on the cluster kernel. Expect a Ready pod (start-up probe passed) and a parsed docx, pptx and pdf (text and scanned). A hostile document (memory bomb, oversize grid) is killed with `parse_limit_exceeded`, and the pod keeps serving. Status: partly. seccomp proven locally (`Seccomp: 2`, `NoNewPrivs 1` on the worker and the parse children); docx, pptx and a hostile pptx proven. Landlock cannot be proven locally (kernel 6.10.14-linuxkit has none; the pod reports landlock False and does not require it with `parseSlots` 1); CI proves ABI 8 only. PDF and Docling OCR not tried.
4. Staging bytes in S3. Run a sync and look at the bucket: objects under `staging/<tenant>/...`, deleted after commit; `ai_source_staging.data` empty. `get-bucket-lifecycle-configuration` (or `mc ilm rule ls`) shows an 8-day expiry on `staging/`. Status: proven locally on MinIO (not real S3): object under `staging/<tenant>/` during a held commit, deleted after commit, rejection and a failed run with retries exhausted; DB `data` NULL with `data_key` set; the 8-day lifecycle rule applied through the MinIO API and read back.
5. Valkey or Redis flavour per cloud with Centrifugo: onprem and aws on Valkey, azure on Redis. Run `tests/deploy/test_compose_stack.py` against the deployed Centrifugo; expect passed, not skipped. Status: partly. Valkey default and a Redis swap with Centrifugo `broker=redis` proven (`server: redis 7.4.12`; Redis holds `aiplane:*` and `centrifugo.*` keys); F and E in one run, B and C in a second, not one continuous run; the swap back to Valkey was not re-smoked; `tests/deploy/test_compose_stack.py` was not run against the kind Centrifugo.
6. Typed and hashed names against real Centrifugo and NATS. For ids containing `.`, `:`, `*`, `>`, `#`, a space, and of 78, 79 and 80 characters: publish a notification and subscribe with the issued token; expect delivery on Centrifugo and on the NATS subject, and no refusal for name length. Status: not run beyond smoke C's ordinary ids.
7. A user channel and a session channel cannot cross: a token for `durable:{t}.session.user.{x}` does not subscribe to `durable:{t}.user.{x}`, and the reverse; expect refusal. Status: not run; only a cross-tenant channel refusal was seen in smoke C.
8. The `source-sweep` schedule exists (`temporal schedule describe --schedule-id source-sweep`), runs hourly with overlap SKIP, and removes a crash orphan: kill a worker mid-sync, wait for the next run, expect the orphan document unreadable and removed. Status: partly. The schedule exists, hourly, overlap SKIP, 0 runs yet. The kill-mid-sync orphan removal was not done.
9. NetworkPolicy egress. From each pod, a destination not in the policy times out; the listed ones (PostgreSQL, Redis or Valkey, Temporal, NATS, S3, host API) answer. Replace placeholder peers first. Status: partly. Enforced by Calico, two pods probed: worker-bulk reached PostgreSQL 5432, Temporal 7233 and the stub host 8080, and timed out to Centrifugo 8000, MinIO 9000 and 1.1.1.1:443; retrieval-api reached PostgreSQL and timed out to Redis 6379.
10. Digests pin: `kubectl get deploy -o jsonpath` shows `@sha256:` images matching `values`. Status: not run (`requireDigest` is false locally).
11. `nodeSelector` and `tolerations` land: `kubectl get pod -o wide` puts `worker-parse` on the intended pool, and that pool's kernel is 5.13 or newer with Landlock. Status: not run.
12. Upgrade rollback: `helm rollback`, or pointing `worker-parse` back at `aiplane-worker-db` (`deploy/README.md`); expect Ready pods and a completed parse job. Status: partly. `helm rollback` gave Ready pods and a completed `pack_ingest`; the `aiplane-worker-db` variant was not tried.
13. Token and secret rotation: rotate the Centrifugo token secret, the Temporal TLS Secret and a database password; restart pods; expect working connections and no 401 loop. Status: not run.
14. No credentials in logs: grep the logs of every pod for the DSN passwords, API keys, tokens and bucket keys; expect no match. Status: partly. 1384 log lines of the current shape-G pods contain no DSN password, API key, token, bucket key or Bearer; the logs of earlier pods were gone.

## 4. Rollout checks

| Check | Action and source |
| --- | --- |
| Temporal server | 1.29 or later; behaviour tested on 1.33.0 only; the key is absent in 1.28.4. Upgrading from before 1.29 may need schema upgrades (unverified). `deploy/README.md`, "Temporal server". |
| Fairness | Merge `deploy/temporal/dynamicconfig.yaml` into the server's dynamic config: `matching.enableFairness` true for task queues `aiplane-bulk`, `aiplane-ingest`, `aiplane-parse`. Add `namespace:` to each `constraints` if you also constrain by namespace. Fairness is soft; the cap is `AIPLANE_TENANT_JOB_CAP` (chart `config.tenantJobCap`, default 4, at least 1): run `migrate` first (creates `ai_job_slots`) and set the same value on every worker. |
| Temporal TLS `ca.crt` | `deploy/README.md`: "`ca.crt` (the server's CA; when present it replaces the public roots)". `values.yaml`: "A ca.crt key, if present, must be the CA of the Temporal server's certificate: it replaces the public roots." Settings table in DECISIONS: `AIPLANE_TEMPORAL_TLS_CA`, none = public roots. So the Secret's `ca.crt` must be the CA of the server's certificate; leave the key out if Temporal uses a publicly trusted certificate. Restart pods after rotating the Secret. |
| Landlock nodes | Kernel 5.13 or later with Landlock and a RuntimeDefault profile that allows `landlock_*`, for a parse pod that sees a token env var (`AZURE_FEDERATED_TOKEN_FILE`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`, `AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE`, `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_SHARED_CREDENTIALS_FILE`), has `/var/run/secrets`, or runs `parseSlots` above 1. A pod without it refuses to start (fail closed). The chart's `worker-parse` sets no token and `parseSlots` 1, but README R16 notes `/var/run/secrets` triggers the requirement too: check the pod on your nodes. DECISIONS 2026-12-21 (T56). |
| Order | `migrate` (chart hook, runs on every upgrade), then `worker-parse`, then the other workers, then the APIs and bridge, because old workers lack the workflows a newer API starts (`deploy/README.md`, "Upgrade order"; staged by per-component digest; render-tested, never run on a cluster). Alert on `aiplane-parse` having no pollers or a growing backlog: nothing fails on its own. |
| Session audience | A session with no audience principals gets no shared artifact: batch jobs fail `no_audience`, live insights skip with `no_audience`, and a non-member is refused (DECISIONS 2026-12-20, T40, T41; `docs/HOST-INTEGRATION.md`). The host must implement `SessionAudience.audience`, listing every identity that acts for the session. If the port fails the APIs answer 503. |
| Parse role | Create `aiplane_parse` and Secret `aiplane-parse-db` before the upgrade (see "Before upgrading: DBA steps"). |
| Staging bucket | Set `config.stagingS3Bucket` (and `stagingS3Endpoint` for MinIO) on every pod in one release, only after every pod runs T62 code: an older parse pod cannot read a row that has `data_key` and no `data` (`docs/SOURCES.md`, "Rollout"). Create the lifecycle rule yourself: expire `staging/` after 8 days (`STALE_AFTER` is 7 days); there is no sweeper. `worker-parse` has no cloud identity, so give it static keys in Secret `aiplane-staging-s3` scoped to `staging/`. Replace the placeholder S3 egress peers. |
| GitHub secret scanning | Not available on the private repo (release owner's statement; no repo file records it). Only the gitleaks CI job and the `pre-commit` hook (README, "Checks") cover secrets. |
| CI on GitHub | `.github/workflows/ci.yml` has never run on GitHub (README, "CI has never run on GitHub yet"). Confirm the first run is green before tagging customers. |

## 5. Local kind run (v0.2.0)

The chart, the seven shapes and the smoke scripts (`deploy/local/smoke/`, `docs/SHAPES.md`) ran on a local kind cluster. The statements below come from that run's output as reported to the release owner; the scripts are in the repo, the run logs are not.

Limits: kind on Docker Desktop (arm64), not a cloud. Temporal `start-dev` in memory. A fake model gateway. A stub host. `StaticSessionContext`, because no `session_context` HTTP adapter exists (T71). A source sync could not be started through the job API against the stub (upload refused, link and connector sources need https and public IPs), so the staging check wrote the source rows itself and ran the deployed `SourceSyncWorkflow`.

| Shape | Time to ready | Result |
| --- | --- | --- |
| A retrieval-only | 15 s | PASS |
| B durable-jobs | 23 s | PASS |
| C realtime | 6 s | PASS |
| D connectors-library | 0 s | PASS |
| E chat | 11 s | PASS |
| F document-pipeline | 30 s | PASS |
| G everything | 156 s total, staged | PASS |

Observed:
- Hostile pptx: the item failed with `ParseLimitExceeded: office file has more than 1000000 XML elements` (the element cap path; the 3 GiB memory kill was NOT exercised). The pod stayed Ready and the next document parsed.
- B: the worker was SIGKILLed mid-run; the same job id completed about 300 s later (T70).
- C: after a reconnect the 2 missed messages came back.
- E: bob's gateway requests never contained the salaries text; carol got 403 `not_a_session_member`.
- F: alice sees 4 documents, bob 3, carol (other tenant) 0.
- The 14-point checklist statuses are on each item in section 3.

Open items from the run: T69, T70, T71, T72, T74 and the extended T63 (`docs/BACKLOG.md`).
