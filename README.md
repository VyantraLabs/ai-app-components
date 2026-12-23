# aiplane: portable AI platform components

Building blocks for agentic AI applications: retrieval, durable generation, agents, real-time, speech and connectors. Each module installs and runs on its own, carries no application logic, and reaches the host only through six small ports. What is specific to one application (its artifact types, prompts, personas and plug-ins) lives in a pack. `src/aiplane_packs/meetings` is the reference pack.

| Component | Package | What it does |
| --- | --- | --- |
| Contracts and ports | `aiplane.core` | Data models, host ports, adapters (in-memory, HTTP, SQL mapping, plugin), gateway LLM client, config |
| Context builder | `aiplane.ctxbuild` | Builds prompts that always fit the model budget; evidence labelling and citation checks |
| Limiter | `aiplane.limiter` | Per-tenant, per-model token bucket (Redis or Valkey, or in-memory); callers wait instead of failing |
| Retrieval | `aiplane.retrieval` | Structure-aware ingestion, hybrid search with access rules inside the query |
| Generation | `aiplane.genflow` | Temporal workflows: pack ingest and four configurable recipes (extract-or-generate, map-reduce, per-item, translate); idempotent activities |
| Agents | `aiplane.agents` | Chat turns, personas, live insights, session budgets |
| Real-time | `aiplane.realtime` | Centrifugo configuration, token issuer, publisher, bus bridge |
| Speech | `aiplane.speech` | Transcript logic around adopted engines: excluded spans, voice matching, corrected pass |
| Connectors | `aiplane.connectors` | Secure connector harness: manifests, pinned approval, OAuth broker, egress guard, audit; Microsoft 365 and Google Workspace connectors |
| Sources | `aiplane.retrieval.sources` | Adapter-based ingestion: uploads, SharePoint and Drive links, object storage; mirrored access, sync, freeze |

`aiplane.wiring` composes them. Components import `aiplane.core`, and no other component except these edges, which a test allows (`tests/services/test_svc_boundaries.py`): agents, genflow and speech use ctxbuild and limiter; limiter uses ctxbuild; retrieval uses `connectors.contracts`.

## Choose your modules

Install only the extras a module needs. Extras are in `pyproject.toml`.

| Module | Extra | Needs at run time | Other aiplane modules it imports | Gives you |
| --- | --- | --- | --- | --- |
| `aiplane.core` | none (base); `bus` for NATS | nothing; NATS for `NatsBus`; psycopg for the SQL-mapped adapter | none | models, ports, HTTP / SQL / plugin adapters, gateway LLM client, config loader, correlation id |
| `aiplane.ctxbuild` | `ctxbuild` | nothing; without tiktoken offline, counts are estimates | none | prompts that fit the token budget, evidence labels, citation checks |
| `aiplane.limiter` | `limiter` | Redis or Valkey for a limit shared across processes; in-memory otherwise | ctxbuild | per-tenant, per-model token budget; `guarded_chat` |
| `aiplane.retrieval` | `retrieval`; `parsing` for Docling (PDF) | PostgreSQL with pgvector | connectors (contracts only) | structure-aware ingestion, hybrid search with access rules in the query, sources (uploads, linked folders) |
| `aiplane.genflow` | `genflow` | Temporal server; PostgreSQL for stores (fakes exist) | ctxbuild, limiter | four configurable recipes, job API, worker |
| `aiplane.agents` | `agents` | model gateway (`AIPLANE_GATEWAY_URL`); PostgreSQL for conversations (in-memory exists) | ctxbuild, limiter | chat turns, routing, personas, live insights, session budgets |
| `aiplane.realtime` | `realtime` | Centrifugo v6 (Redis engine, which also takes Valkey; Redis in the local stack by default); NATS only for the bus bridge | none | connection and subscription tokens, publisher, channel policy |
| `aiplane.speech` | `speech` | PostgreSQL for segments (in-memory exists); an adopted engine, not bundled | ctxbuild, limiter | transcript segments, excluded spans, voice matching, corrected pass |
| `aiplane.connectors` | `connectors`; `vaults` for Azure, AWS or Vault secrets | PostgreSQL for approvals and connections (in-memory exists); the services a connector calls | none | harness with manifests, pinned approval, OAuth broker, egress guard, audit; Microsoft 365 and Google Workspace connectors |
| `aiplane_packs.meetings` (reference pack) | none of its own | the genflow and agents modules it configures | core, genflow, agents | example pack: artifact types, prompts, personas, agenda extractor, session context |

Every service also needs the extras of the modules it runs (`aiplane.services`). How to write a pack: `docs/PACKS.md`.

## Adopted, not rebuilt

Centrifugo (real-time), Temporal (durable execution), Docling (parsing), PostgreSQL with pgvector (search), LiveKit, WhisperLiveKit and WhisperX (audio and speech), openWakeWord (wake word), Envoy AI Gateway (model gateway, already in the host).

## Run the tests

```
uv venv .venv
uv pip install -p .venv/bin/python -e ".[ctxbuild,limiter,retrieval,genflow,agents,realtime,speech,livekit,whisperx,connectors,dev]"
.venv/bin/pytest tests -q
```

Integration tests skip themselves when PostgreSQL with pgvector or a Temporal server is absent.

## Local stack

`deploy/compose/docker-compose.yml` starts PostgreSQL with pgvector, Redis, Valkey (port 6380, an alternative to Redis), Temporal, Centrifugo, NATS and MinIO.

```
docker compose -p aiplane -f deploy/compose/docker-compose.yml up -d --wait
```

## Plugging in a host application

See `docs/HOST-INTEGRATION.md`. Implement or configure six ports: `TokenVerifier`, `PrincipalResolver`, `DocumentSource`, `ResultSink`, `NotificationSink`, `ToolProvider`. Application outputs are artifact types in a pack, loaded with `AIPLANE_PACKS`; see `docs/PACKS.md`.

## Checks

`.github/workflows/ci.yml` runs on every push and pull request: a gitleaks scan of the full history (pinned binary, checksum verified, config in `.gitleaks.toml`) and, offline, `ruff check src tests` plus `pytest tests -q` (integration tests skip without services).
Locally, `pre-commit install` adds the same gitleaks scan as a commit hook.
CI has never run on GitHub yet; see the verification list for what the offline suite does not cover.

## Verification status

Verified here by automated tests: all component logic with fakes, the PostgreSQL store including row-level security against a real PostgreSQL 16 with pgvector (build workspace, and the developer-machine run of 2026-12-19 in BACKLOG T1), the Redis limiter script under fakeredis, an end-to-end path from ingested documents to an agenda extracted by the meetings pack and access-filtered search, and a path from a SharePoint folder link through the connector harness to indexed content whose access follows the source's permissions, including revocation on sync.

Items 2 and 3 are verified against the compose stack; the rest are not, or only in part:

1. **Temporal workflows on a real server.** The recipe workflows are exercised through an in-process shim and sandbox import checks. On 2026-12-19 `tests/packs/meetings/test_workflows_temporal.py` passed on the Temporal time-skipping test server (2 passed), not on a full Temporal cluster; a cluster run is still open.
2. **Centrifugo configuration.** `centrifugo checkconfig` passes, and the smoke test in `tests/deploy/test_compose_stack.py` passes against the compose stack: a subscribe or connect without a token is refused, a token for another channel closes the connection, and a durable channel recovers after reconnect. Browser and other client SDKs were not run.
3. **Docker compose file.** The stack comes up healthy with `docker compose -p aiplane up -d --wait`, and `tests/deploy/test_services_stack.py` (opt-in, `AIPLANE_TEST_STACK=1`) starts every entrypoint in production mode against it. Redis, Valkey, Temporal, Centrifugo and NATS are pinned by tag and MinIO by Chainguard digest; PostgreSQL stays on the pg16 tag. The services run with a local fake gateway and host ports, so the real gateway and host were not tried. The stack test runs agenda, translation and pack ingest jobs and one chat turn; not run: PDF and Office parsing through a worker, map_reduce, per_item and session-scoped jobs, connectors and source sync, and amd64.
4. **Docling parser.** XLSX (and DOCX/PPTX through `prefer_docling`) tested on generated samples. PDF tested on one hand-written two-page text PDF. Scanned pages, multi-column layouts and real-world documents are untested. DOCX, PPTX and XLSX are capped at 1,000,000 XML elements and 50 MB uncompressed, and workbooks also at 200,000 cells and similar items; PDF has no element cap. Every document is parsed in a child process (180 s, 3 GiB, one at a time per process), on its own `aiplane-parse` queue for jobs; a file over a limit, including large table grids or `gridSpan` within the caps, is rejected with `parse_limit_exceeded`. In review, text PDFs over about 60 pages exceeded the time limit at 2 CPUs; multi-page scans were not measured at the chart's settings. Workflows carry per-tenant fairness keys: interleaving of two tenants was shown on a local Temporal 1.33.0 server with fairness on, one partition per queue and stand-in activities; nothing was run on production. A per-tenant cap on running bulk and ingest jobs (`AIPLANE_TENANT_JOB_CAP`, default 4) backs it up: its job slot tests use the in-memory store against a real Temporal server, the PostgreSQL store is tested separately, and a worker crash was not tried.
5. **Speech engine adapters.** LiveKit ingest, a LiveKit Agents STT binding and a WhisperX binding are written and tested against fakes only; no real server, provider or model has been run. WhisperLiveKit is not written. See `docs/SPEECH.md`. Recall of late-excluded speech (T47) is tested offline and on PostgreSQL, not against Centrifugo, NATS, LiveKit or WhisperX; multi-process behaviour was only simulated, and no client handles the retraction messages yet. Not verified for T58: Centrifugo `history_remove` (path inferred; the compose test skips without Centrifugo), the transcript route as `aiplane_job` on PostgreSQL end to end, LiveKit ingest with the hold.
6. **Exact token counts.** tiktoken is in the `ctxbuild` extra and is used when its encoding loads. Where the encoding cannot be downloaded (offline), counts fall back to the conservative estimate, so exact counts are not verified here.
7. **Real gateway, NATS bus, Redis or Valkey.** The gateway and the NATS bus were tested with mock transports and fakes only. Redis or Valkey: `tests/services/test_svc_integration.py` (readiness, limiter script, job watch) passed against Redis 7.4.12 and against Valkey 8.1.13 (`AIPLANE_TEST_REDIS_URL` picks the server; the run logs which one), and the job-watch script ran on single cluster-mode nodes of both (no CROSSSLOT). Centrifugo v6.10.6 ran its realtime smoke test (`tests/deploy/test_compose_stack.py`) with Valkey 8.1.13 as its engine. Not run: a multi-node Redis or Valkey Cluster, failover, replication, TLS, managed services (ElastiCache, Memorystore, Azure Cache).
8. **Microsoft 365 and Google Workspace connectors.** Never run against the real services. Tests use fake servers shaped like the documented responses. Unconfirmed points are listed in `docs/CONNECTORS.md`; the main ones are the Graph search request for files, folder-scoped delta on SharePoint, and whether a reader's token may list permissions.
9. **MCP and A2A bindings.** Built (MCP 2026-07-28, A2A 1.0 blocking SendMessage) and tested against in-process fakes only; never run against a real MCP server or A2A agent. MCP servers on 2025-11-25 or older are not supported. Only reviewed tool definitions are ever used; the ingest worker checks approved MCP manifests on a schedule (default hourly) and blocks a drifted one until it is re-approved. The check has only run against a fake server; a server that makes the check itself fail is never blocked.
10. **Secret stores.** In-memory, environment and encrypted-file stores exist. The Azure Key Vault, AWS Secrets Manager and HashiCorp Vault adapters now exist, tested against fakes only.
11. **Scheduled source sync.** Registered on the ingest queue under an app-only identity; the job API creates and removes schedules. Source grants become provider-prefixed principals (`docs/HOST-INTEGRATION.md`). Sources with assigned access are synced on a schedule only if registered by a holder of an `AIPLANE_SOURCE_ADMIN_ROLES` role; removing the role later does not stop them. Authorisation is completed through `POST /v1/connector-authorizations`. An item being indexed when a freeze lands is still completed; removing a source mid-sync can bring it back (T39). Per-item sync (T51) is verified offline with a fake library and in-memory staging, and on a local Temporal dev server (CLI 1.11.0, server 1.33.0: the 450-item continue-as-new test and the replay test of a history recorded before the change). Staged document bytes (T62) go to an S3-compatible bucket when `AIPLANE_STAGING_S3_BUCKET` is set: verified with an in-memory blob store and a fake boto3 client (commit, reject, replan, finish and drop delete the object; keys are tenant-prefixed; the DB row holds no bytes); not verified: a real S3 or MinIO bucket (`tests/sources/test_src_staging_blobs.py`, gated on `AIPLANE_TEST_S3_ENDPOINT` and `AIPLANE_TEST_S3_BUCKET`), the PostgreSQL path with `data_key`, the Helm chart (passes the settings, never installed). The PostgreSQL staging tests (`tests/genflow/test_source_sync_items.py`, `tests/sources/test_src_staging_pg.py`) skip without pgvector and were not run for this entry. Not verified: a real SharePoint, Drive or Docling; the PostgreSQL staging path through compose with a real pool; replay of a history recorded by the new workflow; concurrent race windows (simulated only). Never run against a real Temporal server, Microsoft 365, Google Workspace or a real secret store.
12. **Dockerfile and Helm chart.** The images build and every entrypoint runs in its image (arm64, local Docker; the two worker images after the parse split, the other five before it); `helm lint` and `helm template` are clean for the three values files, KEDA on and off. Not verified: amd64, image scanning, the chart installed on any cluster (never installed), anything on a cluster (KEDA, External Secrets, NetworkPolicy, probes), a request served end to end. The parse image (`aiplane-worker-parse`, models baked in) parsed a text PDF and a one-page image-only PDF with no network and a read-only root; larger and real-world PDFs were not run.
13. **Connector search in generation (T17, T25, T43).** Runs only in personal jobs (no `session_id`), on connections marked `shared_in_artifacts`; no shipped manifest offers such a search. Session artifacts and live insights run no connector or web search. Verified offline with a fake Graph server only; not run against Temporal or a real tenant. The Helm change was never applied to a cluster, and no real connector or vault was exercised.
14. **Audience access for shared artifacts (T40).** Live insights and batch artifacts of a session are built only from what the whole audience may read; chat answers go to the asker's own channel. Verified offline, on PostgreSQL with pgvector and on the Temporal time-skipping test server; not run against a real host, identity provider or Centrifugo. Session artifacts and live insights run no connector or web search (see the last entry of `docs/DECISIONS.md`). The host must keep `LiveContext.title` and `recent_text` readable by the whole session; aiplane does not check them. A translation job sent by a caller cannot store a session artifact.
15. **Reranker failure (T48, known limit).** A failing reranker falls back to fused scores, which are about 0.03 and so below the 0.2 evidence threshold. Every document-based chat answer then says the documents do not cover the question. Covered only at the retrieval level (`test_reranker_failure_degrades_to_fused_order`).
16. **Parse sandbox (T56) and Docling check (T54).** Each parse child applies a seccomp deny filter to itself (no new processes, sockets, ptrace, signals to other pids, and similar). It is tested in a Linux container (arm64, uid 10001, read-only root, no capabilities, no-new-privileges, the moby default seccomp profile passed explicitly) and fails closed. CI (GitHub `ubuntu-latest`, kernel 7.0.0-1024-azure, Landlock ABI 8) sets `AIPLANE_REQUIRE_LANDLOCK=1`, so its Landlock tests cannot skip; their result on the final commit is recorded in `docs/RELEASE-0.1.md` section 2. On 2026-12-23 the seccomp-only path also passed in a `python:3.11-slim` container as user `runner` (kernel 6.10.14-linuxkit, aarch64; `test_ret_isolation.py` 61 passed, with `test_ret_sandbox.py` 86 passed and 5 skipped). The first Linux CI run (x86_64, with Landlock) failed Docling parses because `/etc/mime.types` was not readable under Landlock; fixed (`sandbox._read_roots`); the CI rerun result is not recorded here. Not verified: the Landlock layer on a kernel we control (the dev kernel has none; open T63, which also needs the x86_64 filter and Docling OCR run locally); the x86_64 filter (arm64 only); whether containerd's RuntimeDefault profile allows the `landlock_*` syscalls; Docling OCR that starts tesseract (the filter forbids new processes); behaviour on libseccomp older than 2.5 (an unknown syscall name refuses the sandbox); any node image (AKS, EKS) and any cluster. Landlock is required, so a pod without it refuses to start, only for a pod that parses and sees a cloud token file or `/var/run/secrets`, or runs `parseSlots` above 1; the chart's `worker-parse` sets neither. The T54 check is tested with `find_spec` patched, not on a real slim image.
17. **Typed and hashed names (T42, T64, T65).** Every name has a fixed type segment after the tenant: `{ns}:{tenant}.session.{sid}[.{suffix}]`, `durable:{tenant}.user.{uid}`, `ai.{t}.job|session|audit.…` (`docs/DECISIONS.md` 2026-12-23). An id part is kept if it is 1 to 78 printable ASCII characters without `. : * > #` and not starting with `~`, otherwise hashed to `~` + 32 base32 characters; all names are at most 255 characters. Verified offline: 10,000 random and hostile ids give clean, distinct parts; user and session channels cannot collide; a source scan test finds no hand-built names in string constants (T68: names assembled from variables are not scanned); the token `channel` claim equals the publisher's notify target; the bridge ignores non-job subjects and drops events whose payload tenant differs from the subject tenant. Not verified: hashed `~` ids and typed names against a real Centrifugo and NATS (the gated tests in `tests/deploy/test_compose_stack.py` have never run on a stack). Session channel names changed in this release: deploy the token issuer, publisher and clients together.
18. **Orphan sweep schedule (T66).** Hourly Temporal Schedule `source-sweep` on the ingest queue; verified on a Temporal dev server (`tests/genflow/test_source_sweep.py`) and by PostgreSQL grants tests. Not verified: the PostgreSQL chunk store together with Temporal end to end; the schedule on a cluster; a crash orphan removed after a killed worker. The migrate step backfills `ai_source_tenants` for tenants from before T66 (T67, `tests/services/test_svc_migrate_backfill.py`); offboarded tenants keep their row.

Release notes and rollout runbook: `docs/RELEASE-0.1.md`.

Module docs: `docs/CONNECTORS.md`, `docs/SOURCES.md`, `docs/RETRIEVAL.md`, `docs/GENFLOW.md`, `docs/AGENTS.md`, `docs/REALTIME.md`, `docs/SPEECH.md`, `docs/FOUNDATION-API.md`. Integration: `docs/HOST-INTEGRATION.md`, `docs/PACKS.md`.
